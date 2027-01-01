package jobserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRouterRoutesCSRFAndErrorCodes(t *testing.T) {
	srv, err := New(Config{Dir: t.TempDir(), DisableCPU: true, MaxConcurrent: 2, CPUBudget: 2})
	require.NoError(t, err)
	defer srv.Close()

	mux := srv.Mux()
	require.NotEmpty(t, mux.Routes())

	for _, method := range []string{http.MethodPost, http.MethodPatch, http.MethodPut} {
		req := httptest.NewRequest(method, "/api/limits", strings.NewReader(`{"max_concurrent":4}`))
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		req.Header.Set("Origin", "https://evil.example")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code, "cross-origin %s /api/limits must be rejected", method)
	}

	req := httptest.NewRequest(http.MethodDelete, "/api/limits", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)

	// Malformed JSON returns CodeBadRequest, not CodeInternal.
	req = httptest.NewRequest(http.MethodPost, "/api/limits", strings.NewReader("{bad"))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	var resp Response
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, CodeBadRequest, resp.Code)

	big := bytes.Repeat([]byte("a"), maxRequestBody+64)
	req = httptest.NewRequest(http.MethodPost, "/api/limits", bytes.NewReader(big))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, CodeBadRequest, resp.Code)

	req = httptest.NewRequest(http.MethodGet, "/api/jobs/nonexistent", nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, CodeNotFound, resp.Code)
}

func TestListenUnixRejectsRegularFileAndCleansStaleSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "goj-unix")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	// Regular file must not be removed.
	reg := filepath.Join(dir, "regular")
	require.NoError(t, os.WriteFile(reg, []byte("keep"), 0o600))
	_, err = listenUnix(reg)
	require.Error(t, err)
	data, rerr := os.ReadFile(reg)
	require.NoError(t, rerr)
	assert.Equal(t, "keep", string(data))

	// Stale socket (ECONNREFUSED) is cleaned up and rebound with multiple permissions.
	sock := filepath.Join(dir, "stale.sock")
	raw, err := net.Listen("unix", sock)
	require.NoError(t, err)
	if uln, ok := raw.(*net.UnixListener); ok {
		uln.SetUnlinkOnClose(false)
	}
	require.NoError(t, raw.Close())

	ln, err := listenUnix(sock)
	require.NoError(t, err)
	defer ln.Close()
	info, err := os.Stat(sock)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestSchedulerSetPolicyByDefaultEmptyIDAndRepriceRace(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{
		MaxConcurrent: 1,
		CPUBudget:     4,
		DefaultCost:   2,
		Groups:        map[string]int{"g": 1},
	})
	// Empty group override is rejected.
	assert.ErrorIs(t, s.OverrideGroup("", 2), ErrInvalidLimit)

	// Monitor requests ignore unknown groups in both TryAcquire and Admits.
	adm, err := s.Admits(LeaseRequest{Monitor: true, Group: "no-such-group", Policy: JobPolicy{Cost: math.NaN()}})
	require.NoError(t, err)
	assert.True(t, adm.Starts)
	ml, ok, err := s.TryAcquire(LeaseRequest{Monitor: true, Group: "no-such-group"})
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, ml)
	ml.Release()

	// Empty-ID SetPolicy must never match an anonymous lease.
	anon, err := s.Acquire(context.Background(), LeaseRequest{}, nil)
	require.NoError(t, err)
	defer anon.Release()
	assert.False(t, s.SetPolicy("", JobPolicy{Cost: 3}))
	assert.InDelta(t, 2, anon.Cost(), 1e-9)

	// A queued lease starts default-priced, transitions to declared via SetPolicy, and must NOT be repriced by OverrideDefaultCost.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := acquireAsync(s, ctx, LeaseRequest{ID: "q1"}, nil)
	waitQueued(t, s, 1)

	assert.True(t, s.SetPolicy("q1", JobPolicy{Cost: 3}))
	require.NoError(t, s.OverrideDefaultCost(1.5))
	st := s.Status()
	require.Len(t, st.Waiting, 1)
	assert.InDelta(t, 3, st.Waiting[0].Cost, 1e-9)

	assert.True(t, s.SetPolicy("q1", JobPolicy{Cost: 0}))
	require.NoError(t, s.OverrideDefaultCost(0.75))
	st = s.Status()
	require.Len(t, st.Waiting, 1)
	assert.InDelta(t, 0.75, st.Waiting[0].Cost, 1e-9)

	// Concurrent OverrideDefaultCost and Lease.Cost() must be race-free.
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(v float64) {
			defer wg.Done()
			_ = s.OverrideDefaultCost(v)
			_ = anon.Cost()
		}(0.5 + float64(i)*0.1)
	}
	wg.Wait()

	// Double Revoke("") must not panic.
	anon.Revoke("")
	anon.Revoke("")

	cancel()
	assert.Nil(t, <-done)
}

func TestPolicyFloatAndCPUsStrictValidation(t *testing.T) {
	for _, bad := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		p := (JobPolicy{Cost: bad}).normalize()
		assert.Equal(t, 0.0, p.Cost)
	}
	cpus, err := ParseCPUsStrict("0, 2, 0")
	require.NoError(t, err)
	assert.Equal(t, []int{0, 2}, cpus)
	cpus, err = ParseCPUsStrict("last")
	require.NoError(t, err)
	assert.Nil(t, cpus)
	cpus, err = ParseCPUsStrict("all")
	require.NoError(t, err)
	assert.Len(t, cpus, runtime.NumCPU())

	for _, bad := range []string{"0-3", "foo", "-1", "0,,1"} {
		_, err := ParseCPUsStrict(bad)
		assert.Error(t, err, "expected error for %q", bad)
	}
}

func TestGovernorRejectsInvalidUsageAndRevertsDisabledMonitorControls(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{
		CPUBudget:     4,
		MonitorBudget: 0.5,
		MonitorPolicy: JobPolicy{
			Priority: PrioritySettings{Enabled: true, Nice: 10},
			Freeze:   FreezeSettings{Enabled: false},
		},
	})
	clock := &testClock{at: time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)}
	s.now = clock.now

	// NaN / Inf / negative Actuator usage is ignored and does not poison lease or classBook.
	bad := newFakeActuator(math.NaN())
	l, err := s.Acquire(context.Background(), LeaseRequest{ID: "job1", Class: "cls"}, nil)
	require.NoError(t, err)
	l.AttachActuator(bad)
	s.gov.tick()
	assert.False(t, l.Measured())
	bad.mu.Lock()
	bad.cpus = math.Inf(1)
	bad.mu.Unlock()
	s.gov.tick()
	assert.False(t, l.Measured())
	bad.mu.Lock()
	bad.cpus = -2
	bad.mu.Unlock()
	s.gov.tick()
	assert.False(t, l.Measured())
	l.Release()

	// classBook ignores NaN, Inf, and negative observations.
	s.classes.observe("cls", math.NaN(), time.Second, false)
	s.classes.observe("cls", math.Inf(1), time.Second, false)
	s.classes.observe("cls", -1, time.Second, false)
	_, ok := s.classes.cost("cls")
	assert.False(t, ok)

	// Monitor with Freeze disabled must not prevent another monitor with Freeze enabled from freezing.
	m1Act := newFakeActuator(2.0)
	m1, err := s.Acquire(context.Background(), LeaseRequest{ID: "m1", Monitor: true}, nil)
	require.NoError(t, err)
	defer m1.Release()
	m1.AttachActuator(m1Act)

	m2Act := newFakeActuator(1.0)
	m2, err := s.Acquire(context.Background(), LeaseRequest{ID: "m2", Monitor: true}, nil)
	require.NoError(t, err)
	defer m2.Release()
	m2.AttachActuator(m2Act)
	require.True(t, s.SetPolicy("m2", JobPolicy{
		Priority: PrioritySettings{Enabled: true, Nice: 10},
		Freeze:   FreezeSettings{Enabled: true},
	}))

	clock.add(time.Second)
	s.gov.tick()
	m1Act.mu.Lock()
	assert.True(t, m1Act.applied[MechPriority])
	assert.False(t, m1Act.applied[MechFreeze], "m1 has Freeze disabled")
	m1Act.mu.Unlock()
	m2Act.mu.Lock()
	assert.True(t, m2Act.applied[MechFreeze], "m2 is heaviest freeze-enabled monitor")
	m2Act.mu.Unlock()

	// Disabling Priority on m1 via SetPolicy reverts it on the next tick.
	require.True(t, s.SetPolicy("m1", JobPolicy{}))
	clock.add(time.Second)
	s.gov.tick()
	m1Act.mu.Lock()
	assert.False(t, m1Act.applied[MechPriority], "disabled monitor priority must revert")
	m1Act.mu.Unlock()
}

func TestOccupancyHandlesBackwardClockStep(t *testing.T) {
	var b occupancyBook
	t0 := time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)
	b.add(t0, occupancySample{running: 1})
	b.add(t0.Add(time.Minute), occupancySample{running: 2})
	// Clock steps back into t0 (existing bucket) and then earlier than t0 (ignored).
	b.add(t0.Add(15*time.Second), occupancySample{running: 3})
	b.add(t0.Add(-2*time.Minute), occupancySample{running: 9})

	got := b.list()
	require.Len(t, got, 2)
	assert.Equal(t, t0, got[0].Start)
	assert.Equal(t, 2, got[0].Samples)
	assert.Equal(t, t0.Add(time.Minute), got[1].Start)
	assert.Equal(t, 1, got[1].Samples)
}

func TestStoreGuardsDependenciesClosedStoreAndQueueWaitClip(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	require.NoError(t, err)

	dep, err := st.Create(&Spec{Command: []string{"true"}})
	require.NoError(t, err)
	j, err := st.Create(&Spec{Command: []string{"true"}})
	require.NoError(t, err)

	// Cannot add/set deps on a running job.
	require.NoError(t, st.Start(j.ID))
	assert.ErrorIs(t, st.AddDep(j.ID, dep.ID), ErrBadState)
	assert.ErrorIs(t, st.SetDeps(j.ID, []string{dep.ID}), ErrBadState)

	// FinishCPU rejects invalid floats.
	assert.ErrorIs(t, st.FinishCPU(j.ID, math.NaN()), ErrBadState)
	assert.ErrorIs(t, st.FinishCPU(j.ID, -0.5), ErrBadState)

	// Activate rejects StateBlocked.
	blk, err := st.Create(&Spec{Command: []string{"true"}})
	require.NoError(t, err)
	require.NoError(t, st.Finish(blk.ID, StateBlocked, 0, "dep failed", nil, 0))
	assert.ErrorIs(t, st.Activate(blk.ID), ErrBadState)

	// QueueWait coalesces when Key exceeds maxTaskTitleLen.
	longKey := strings.Repeat("k", maxTaskTitleLen+50)
	q, err := st.Create(&Spec{Command: []string{"true"}})
	require.NoError(t, err)
	require.NoError(t, st.QueueWait(q.ID, QueueState{Kind: WaitGroup, Key: longKey, Reason: "first"}))
	require.NoError(t, st.QueueWait(q.ID, QueueState{Kind: WaitGroup, Key: longKey, Reason: "second"}))
	st.Read(func() {
		assert.Len(t, q.Waits, 1, "clipped key must coalesce into one open queue wait")
	})

	// startIfActive refuses a task whose dependency is unsatisfied.
	waiter, err := st.Create(&Spec{Command: []string{"true"}, Deps: []string{dep.ID}})
	require.NoError(t, err)
	started, err := st.startIfActive(waiter.ID)
	require.NoError(t, err)
	assert.False(t, started)

	// Closed store rejects all writes without mutating in-memory state.
	require.NoError(t, st.Close())
	assert.Error(t, st.SetPaused(true))
	assert.False(t, st.Paused())
	assert.Error(t, st.AddDep(waiter.ID, j.ID))
	assert.Error(t, st.SetTitle(waiter.ID, "changed"))
	assert.Error(t, st.SetResult(waiter.ID, json.RawMessage(`{}`)))
	_, err = st.LogWriter(waiter.ID)
	assert.Error(t, err)
	assert.Error(t, st.AppendLog(waiter.ID, "late"))
}

func TestServerConcurrentEnqueueDedupAndOpInboxTakeOverflow(t *testing.T) {
	srv, err := New(Config{Dir: t.TempDir(), DisableCPU: true, MaxConcurrent: 2})
	require.NoError(t, err)
	require.NoError(t, srv.Store().SetPaused(true))
	defer srv.Close()

	// Concurrent Enqueue calls with the same key must create exactly one task.
	const n = 16
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			j, _, err := srv.Enqueue(Spec{Command: []string{"true"}, Key: "same-key"})
			require.NoError(t, err)
			ids[idx] = j.ID
		}(i)
	}
	wg.Wait()
	for i := 1; i < n; i++ {
		assert.Equal(t, ids[0], ids[i], "concurrent keyed Enqueue must dedup atomically")
	}

	// OpInboxTake with math.MaxInt64 WaitMS must not overflow negative and must wait until ctx cancels.
	bindResp := srv.Handle(Request{Op: OpInboxBind, TaskRequest: TaskRequest{Inbox: "work"}})
	require.True(t, bindResp.OK)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	resp := srv.HandleContext(ctx, Request{
		Op:          OpInboxTake,
		TaskRequest: TaskRequest{Inbox: "work", Consumer: bindResp.Consumer, WaitMS: math.MaxInt64},
	})
	assert.False(t, resp.OK)
	assert.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond, "WaitMS=MaxInt64 must block rather than overflowing to negative")
}

func TestMonitorStreamOversizedLineDoesNotHang(t *testing.T) {
	env := &MonitorEnv{}
	k := &MonitorKind{
		Name:  "big",
		Shape: "stream",
		argv:  []string{"sh", "-c", "head -c 524288 /dev/zero | tr '\\0' 'a'; printf '\\n'; sleep 30"},
		Every: time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := env.stream(ctx, k, map[string]any{}, io.Discard, nil, &MonitorStatus{}, nil)
	require.Error(t, res.err)
	assert.NoError(t, ctx.Err(), "oversized stream line must fail quickly without hanging until deadline")
	assert.Contains(t, res.err.Error(), "read sh")
}

func TestDecodeRecordRejectsCorruptArtifactCount(t *testing.T) {
	var e encoder
	e.u8(recFinish)
	e.str("j1")
	e.str(string(StateCompleted))
	e.i64(0)
	e.i64(1)
	e.str("")
	e.i64(0)
	e.uvarint(1 << 40) // bogus huge artifact count
	_, err := decodeRecord(e.b)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "artifact count")
}

func TestOpLogsReportsExactRawOutputBytes(t *testing.T) {
	srv, err := New(Config{Dir: t.TempDir(), DisableCPU: true})
	require.NoError(t, err)
	defer srv.Close()

	j, err := srv.Store().Create(&Spec{Command: []string{"true"}})
	require.NoError(t, err)
	w, err := srv.Store().LogWriter(j.ID)
	require.NoError(t, err)
	raw := []byte{0xff, 0xfe, 'a', 'b', '\n'}
	_, err = w.Write(raw)
	require.NoError(t, err)

	resp := srv.Handle(Request{Op: OpLogs, ID: j.ID, Offset: 0, Max: 64})
	require.True(t, resp.OK)
	wire, err := json.Marshal(resp)
	require.NoError(t, err)
	var decoded Response
	require.NoError(t, json.Unmarshal(wire, &decoded))
	assert.Equal(t, len(raw), decoded.OutputBytes)
	assert.Greater(t, len(decoded.Output), len(raw), "non-UTF-8 bytes expand when serialized as JSON string")
}
