package jobserver

import _ "embed"

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreOpensInPathWithSpecialChars(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dir#1?a=b%20c")
	require.NoError(t, os.MkdirAll(dir, 0o755))

	st, err := OpenStore(dir)
	require.NoError(t, err)
	j, err := st.Create(&Spec{Command: []string{"echo", "ok"}})
	require.NoError(t, err)
	require.NoError(t, st.Close())

	st2, err := OpenStore(dir)
	require.NoError(t, err)
	defer st2.Close()
	got, ok := st2.Job(j.ID)
	require.True(t, ok)
	assert.Equal(t, []string{"echo", "ok"}, got.Command)
}

func TestClipPreservesUTF8Boundaries(t *testing.T) {
	// Each rune is multi-byte, so byte slicing in the middle would produce invalid UTF-8.
	raw := strings.Repeat("é", maxTaskTitleLen)
	got := clip(raw)
	assert.True(t, utf8.ValidString(got))
	assert.LessOrEqual(t, len(got), maxTaskTitleLen)
	assert.NotEmpty(t, got)
}

func TestLogWriterConcurrentWriteAndSync(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	require.NoError(t, err)
	defer st.Close()
	j, err := st.Create(&Spec{Command: []string{"echo"}})
	require.NoError(t, err)
	w, err := st.LogWriter(j.ID)
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				_, _ = w.Write([]byte("line\n"))
				_ = w.N()
			}
		}()
	}
	errs := st.SyncOpenLogs()
	assert.Empty(t, errs)
	wg.Wait()
	assert.Equal(t, int64(4*25*5), w.N())
}

func TestInboxRejectsNilTriggerAndNilBuild(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	in := srv.DefaultInbox()
	_, err := OnSuccess(nil, in, &CommandSpec{Command: []string{"true"}})
	assert.ErrorIs(t, err, ErrBadState)
	_, err = OnFail(nil, in, &CommandSpec{Command: []string{"true"}})
	assert.ErrorIs(t, err, ErrBadState)
	_, err = OnEnded(nil, in, &CommandSpec{Command: []string{"true"}})
	assert.ErrorIs(t, err, ErrBadState)

	err = in.Every("nil-builder", time.Minute, nil)
	assert.ErrorIs(t, err, ErrBadState)
}

func TestTryAcquireDoesNotPerturbWaiters(t *testing.T) {
	sched := NewScheduler(SchedulerConfig{MaxConcurrent: 1, DisableCPU: true})
	defer sched.Close()

	first, err := sched.Acquire(context.Background(), LeaseRequest{ID: "first"}, nil)
	require.NoError(t, err)
	defer first.Release()

	var mu sync.Mutex
	var events []QueueState
	waiterDone := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		defer close(waiterDone)
		_, _ = sched.Acquire(ctx, LeaseRequest{ID: "waiter"}, func(q QueueState) {
			mu.Lock()
			events = append(events, q)
			mu.Unlock()
		})
	}()

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) > 0
	}, time.Second, 5*time.Millisecond)

	mu.Lock()
	before := len(events)
	mu.Unlock()

	l, ok, err := sched.TryAcquire(LeaseRequest{ID: "probe"})
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, l)

	mu.Lock()
	after := len(events)
	mu.Unlock()
	assert.Equal(t, before, after, "failed TryAcquire must not churn existing waiters")

	cancel()
	<-waiterDone
}

func TestSetPolicyRevertsDisabledMechanismAndUpdatesCost(t *testing.T) {
	sched := NewScheduler(SchedulerConfig{
		MaxConcurrent: 2,
		CPUBudget:     2,
		DisableCPU:    true,
	})
	defer sched.Close()

	l, ok, err := sched.TryAcquire(LeaseRequest{
		ID:     "job-a",
		Policy: JobPolicy{Cost: 2, Priority: PrioritySettings{Enabled: true, Nice: 10}},
	})
	require.NoError(t, err)
	require.True(t, ok)
	defer l.Release()
	assert.InDelta(t, 2.0, l.Cost(), 1e-9)

	// Record an active control and then disable Priority via SetPolicy.
	g := sched.gov
	g.mu.Lock()
	g.active[l] = []Control{{Job: "job-a", Mechanism: MechPriority, PID: 123, Outcome: OutcomeApplied}}
	g.mu.Unlock()

	require.True(t, sched.SetPolicy("job-a", JobPolicy{Cost: 0.5}))
	assert.InDelta(t, 0.5, l.Cost(), 1e-9)

	g.mu.Lock()
	req, pid, a := l.snapshot()
	plan := g.planDisabledLocked([]target{{l: l, req: req, pid: pid, a: a}}, time.Now())
	g.mu.Unlock()
	require.Len(t, plan, 1)
	assert.Equal(t, doRevert, plan[0].kind)
	assert.Equal(t, MechPriority, plan[0].m)
}

func TestHostLoadZeroCPUsResetsSamples(t *testing.T) {
	var h hostLoad
	h.add(4, 10)
	h.add(4, 12)
	assert.Equal(t, 10, h.runnable())

	h.add(0, 0)
	assert.Equal(t, 0, h.runnable())
	assert.Empty(t, h.samples)
}

func TestNtHelpers(t *testing.T) {
	assert.Equal(t, []int{0, 2, 63}, cpusFromMask(cpuMask([]int{0, 2, 63})))
	assert.Empty(t, cpusFromMask(0))
	// High bit formats as signed int64 for PowerShell [IntPtr].
	stmt := ntAffinityWrite(99, cpuMask([]int{63}))
	assert.Contains(t, stmt, "[IntPtr]-9223372036854775808")
	assert.True(t, ntProcessGone("Cannot find a process with the process identifier 42."))
	assert.True(t, ntProcessGone("Process has exited, so the requested information is not available."))
	assert.False(t, ntProcessGone("Access is denied."))
}

func TestParseMonitorDefsRejectsDuplicatesAndBadTimeout(t *testing.T) {
	cases := map[string]string{
		"duplicate describe": `<monitors><monitor name="x"><poll><argv>true</argv></poll><describe>a</describe><describe>b</describe></monitor></monitors>`,
		"duplicate url":      `<monitors><monitor name="x"><poll><request><url>http://a</url><url>http://b</url></request></poll><until>true</until></monitor></monitors>`,
		"duplicate body":     `<monitors><monitor name="x"><poll><request><url>http://a</url><body>x</body><body>y</body></request></poll><until>true</until></monitor></monitors>`,
		"zero timeout":       `<monitors><monitor name="x"><poll timeout="0s"><argv>true</argv></poll></monitor></monitors>`,
		"negative timeout":   `<monitors><monitor name="x"><poll timeout="-1s"><argv>true</argv></poll></monitor></monitors>`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseMonitorDefs([]byte(doc))
			assert.Error(t, err)
		})
	}
}

func TestMonitorStreamHonorsDeadlineAndClearsError(t *testing.T) {
	doc := testMonitorStreamHonorsDeadlineAndClearsErrorXml
	env := testEnv(t, doc)
	var out bytes.Buffer
	spec := MonitorSpec{Kind: "slow", Deadline: time.Now().Add(200 * time.Millisecond)}
	err := env.Watch(context.Background(), spec, &out, nil, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrMonitorDeadline)

	// Verify a clean stream line after a restart clears the prior stream error.
	path := filepath.Join(t.TempDir(), "stream.log")
	require.NoError(t, os.WriteFile(path, []byte("first\n"), 0o644))
	env2 := testEnv(t, testMonitorStreamHonorsDeadlineAndClearsErrorXml2)
	var seen []MonitorStatus
	sawErr := false
	err = env2.Watch(context.Background(), MonitorSpec{Kind: "recover", Args: map[string]string{"path": path}}, &bytes.Buffer{}, nil, func(s MonitorStatus) {
		seen = append(seen, s)
		if s.LastError != "" && !sawErr {
			sawErr = true
			_ = os.WriteFile(path, []byte("ok\ndone\n"), 0o644)
		}
	})
	require.NoError(t, err)
	assert.True(t, sawErr, "initial stream exit should record an error")
	require.NotEmpty(t, seen)
	last := seen[len(seen)-1]
	assert.Empty(t, last.LastError)
	assert.Zero(t, last.ErrorsInARow)
	assert.Equal(t, "done", last.LastDetail)
}

func TestDashboardHidesExitUntilTerminalAndShowsMonitorKey(t *testing.T) {
	env := testEnv(t, `<monitors><monitor name="ping"><arg name="host"/><poll every="1s"><argv>true</argv></poll></monitor></monitors>`)
	srv := newTestServer(t, func(c *Config) {
		c.Runner = &fakeRunner{}
		c.Monitors = env
	})
	draft, _, err := srv.Enqueue(Spec{Command: []string{"echo", "draft"}, Draft: true})
	require.NoError(t, err)
	mon, _, err := srv.Watch(MonitorSpec{Kind: "ping", Args: map[string]string{"host": "db"}}, "")
	require.NoError(t, err)
	waitState(t, srv, mon.ID, StateCompleted)

	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	res, err := http.Get(front.URL + "/job/" + draft.ID)
	require.NoError(t, err)
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.NotContains(t, string(body), "<dt>exit</dt>", "non-terminal tasks do not have an exit code")

	res, err = http.Get(front.URL + "/")
	require.NoError(t, err)
	dash, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Contains(t, string(dash), "monitor:ping host=db")
	// Check json.RawMessage round-trip on /api/occupancy too.
	res, err = http.Get(front.URL + "/api/occupancy")
	require.NoError(t, err)
	var occ Response
	require.NoError(t, json.NewDecoder(res.Body).Decode(&occ))
	res.Body.Close()
	assert.True(t, occ.OK)
}

func TestPruneDeadPIDsDropsExitedProcesses(t *testing.T) {
	sched := NewScheduler(SchedulerConfig{MaxConcurrent: 1, DisableCPU: true})
	defer sched.Close()
	l, ok, err := sched.TryAcquire(LeaseRequest{ID: "p1"})
	require.NoError(t, err)
	require.True(t, ok)
	defer l.Release()

	g := sched.gov
	g.mu.Lock()
	g.active[l] = []Control{
		{Job: "p1", Mechanism: MechPriority, PID: 100, Outcome: OutcomeApplied},
		{Job: "p1", Mechanism: MechPriority, PID: 200, Outcome: OutcomeApplied},
		{Job: "p1", Mechanism: MechFreeze, PID: 0, Outcome: OutcomeApplied},
	}
	g.failed[l] = map[controlKey]time.Time{
		{m: MechPriority, pid: 100}: time.Now(),
		{m: MechPriority, pid: 200}: time.Now(),
	}
	g.pruneDeadPIDsLocked(Reading{OK: true, Table: []Proc{{PID: 100}}})
	kept := append([]Control(nil), g.active[l]...)
	_, keptFail := g.failed[l][controlKey{m: MechPriority, pid: 100}]
	_, droppedFail := g.failed[l][controlKey{m: MechPriority, pid: 200}]
	g.mu.Unlock()

	require.Len(t, kept, 2)
	assert.Equal(t, 100, kept[0].PID)
	assert.Equal(t, 0, kept[1].PID)
	assert.True(t, keptFail)
	assert.False(t, droppedFail)
}

func TestHandleInboxReadOnlyAndWaitCancel(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })

	counts := srv.Handle(Request{Op: OpInboxCounts, TaskRequest: TaskRequest{Inbox: "ghost-inbox"}})
	require.True(t, counts.OK, counts.Error)
	require.NotNil(t, counts.Counts)
	assert.Zero(t, counts.Counts.Queued)

	tasks := srv.Handle(Request{Op: OpInboxTasks, TaskRequest: TaskRequest{Inbox: "ghost-inbox"}})
	require.True(t, tasks.OK, tasks.Error)
	require.NotNil(t, tasks.Page)
	assert.Empty(t, tasks.Page.Tasks)

	missing := srv.Handle(Request{Op: OpInboxTask, TaskRequest: TaskRequest{Inbox: "ghost-inbox"}, ID: "j-missing"})
	assert.False(t, missing.OK)
	assert.Equal(t, CodeNotFound, missing.Code)

	assert.Nil(t, srv.inbox("ghost-inbox"), "read-only inbox ops must not auto-create an inbox")

	// HandleContext cancels a blocking OpInboxWait promptly.
	draft, _, err := srv.Enqueue(Spec{Command: []string{"true"}, Draft: true})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	wresp := srv.HandleContext(ctx, Request{Op: OpInboxWait, TaskRequest: TaskRequest{Inbox: DefaultInboxName}, ID: draft.ID})
	assert.False(t, wresp.OK)
}

func TestScheduleDeclinedTickClearsLastError(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	calls := 0
	require.NoError(t, srv.SetSchedule("flaky", Schedule{
		Every: time.Hour,
		Add: func() (*Task, error) {
			calls++
			if calls == 1 {
				return nil, io.EOF
			}
			return nil, nil
		},
	}))
	now := time.Now().Add(2 * time.Hour)
	srv.every.now = func() time.Time { return now }
	srv.every.fireDue()
	list := srv.Schedules()
	require.Len(t, list, 1)
	assert.Contains(t, list[0].LastError, "EOF")

	now = now.Add(2 * time.Hour)
	srv.every.fireDue()
	list = srv.Schedules()
	require.Len(t, list, 1)
	assert.Empty(t, list[0].LastError, "a declined tick without error clears LastError")
}

func TestExplainAndRunningIn(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	first, err := srv.DefaultInbox().AddTask(&CommandSpec{Command: []string{"true"}})
	require.NoError(t, err)
	waitState(t, srv, first.ID, StateCompleted)

	// Store.RunningIn reports only running tasks of the named inbox.
	assert.Empty(t, srv.store.RunningIn(DefaultInboxName))
	draft, _, err := srv.Enqueue(Spec{Command: []string{"true"}, Draft: true})
	require.NoError(t, err)
	require.NoError(t, srv.store.Start(draft.ID))
	running := srv.store.RunningIn(DefaultInboxName)
	require.Len(t, running, 1)
	assert.Equal(t, draft.ID, running[0])

	// Explain reports an unfired OnFail trigger on a succeeded dep instead of ready.
	require.NoError(t, srv.Pause())
	onFail, err := srv.store.create(&Spec{Command: []string{"true"}, Deps: []string{first.ID}}, &taskMeta{Trigger: triggerFail})
	require.NoError(t, err)
	waits := srv.Explain()
	var sawDep bool
	for _, w := range waits[onFail.ID] {
		if w.Kind == WaitDep && w.ID == first.ID {
			sawDep = true
		}
	}
	assert.True(t, sawDep, "Explain should report unfired trigger dependency wait")
}

//go:embed testdata/test-monitor-stream-honors-deadline-and-clears-error.xml
var testMonitorStreamHonorsDeadlineAndClearsErrorXml string

//go:embed testdata/test-monitor-stream-honors-deadline-and-clears-error-2.xml
var testMonitorStreamHonorsDeadlineAndClearsErrorXml2 string
