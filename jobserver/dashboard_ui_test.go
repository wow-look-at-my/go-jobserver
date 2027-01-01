package jobserver

import (
	"context"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLogStreamsCaptureInterleavedStdoutAndStderr(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.DisableCPU = true
	})

	// Run a real shell command that writes interleaved lines to stdout and stderr.
	j, _, err := srv.Enqueue(Spec{
		Name: "split-streams",
		Command: []string{"sh", "-c",
			"printf 'out-1\\n'; printf 'err-1\\n' >&2; printf 'out-2\\n'; printf 'err-2\\n' >&2"},
	})
	require.NoError(t, err)
	waitState(t, srv, j.ID, StateCompleted)

	// Combined raw log remains intact for legacy callers.
	raw, err := srv.Logs(j.ID, 0, 64<<10)
	require.NoError(t, err)
	nextOff := int64(len(raw))
	assert.Contains(t, string(raw), "out-1\n")
	assert.Contains(t, string(raw), "err-1\n")
	assert.Contains(t, string(raw), "out-2\n")
	assert.Contains(t, string(raw), "err-2\n")

	// Structured chunks separate stdout and stderr.
	res, err := srv.LogChunks(j.ID, 0, 64<<10, "all")
	require.NoError(t, err)
	assert.True(t, res.HasStderr)
	assert.Equal(t, nextOff, res.NextOffset)
	assert.Equal(t, nextOff, res.TotalBytes)

	var gotOut, gotErr strings.Builder
	for _, c := range res.Chunks {
		switch c.Stream {
		case StreamStdout:
			gotOut.WriteString(c.Text)
		case StreamStderr:
			gotErr.WriteString(c.Text)
		default:
			t.Fatalf("unexpected stream %q", c.Stream)
		}
	}
	assert.Equal(t, "out-1\nout-2\n", gotOut.String())
	assert.Equal(t, "err-1\nerr-2\n", gotErr.String())

	// Filtering by stream returns only that stream while still advancing NextOffset.
	onlyErr, err := srv.LogChunks(j.ID, 0, 64<<10, StreamStderr)
	require.NoError(t, err)
	assert.Equal(t, nextOff, onlyErr.NextOffset)
	require.NotEmpty(t, onlyErr.Chunks)
	var errText strings.Builder
	for _, c := range onlyErr.Chunks {
		assert.Equal(t, StreamStderr, c.Stream)
		errText.WriteString(c.Text)
	}
	assert.Equal(t, "err-1\nerr-2\n", errText.String())

	// Incremental byte-offset tailing works across chunk boundaries.
	first, err := srv.LogChunks(j.ID, 0, 8, "all")
	require.NoError(t, err)
	assert.Equal(t, int64(8), first.NextOffset)
	second, err := srv.LogChunks(j.ID, first.NextOffset, 64<<10, "all")
	require.NoError(t, err)
	assert.Equal(t, nextOff, second.NextOffset)
	var stitched strings.Builder
	for _, c := range first.Chunks {
		stitched.WriteString(c.Text)
	}
	for _, c := range second.Chunks {
		stitched.WriteString(c.Text)
	}
	assert.Equal(t, string(raw), stitched.String())

	// Removing or pruning cleans up the sibling .streams file too.
	_, err = os.Stat(srv.store.StreamPath(j.ID))
	require.NoError(t, err)
	require.NoError(t, srv.store.RemoveLog(j.ID))
	_, err = os.Stat(srv.store.StreamPath(j.ID))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestLogStreamsLegacyFallbackAndBackfill(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	require.NoError(t, err)
	defer store.Close()

	// Legacy log written via plain Write() has no .streams sidecar and reads back as stdout.
	w, err := store.LogWriter("aabbccdd")
	require.NoError(t, err)
	_, err = w.Write([]byte("legacy line\n"))
	require.NoError(t, err)
	store.mu.Lock()
	require.NoError(t, store.closeLog("aabbccdd"))
	store.mu.Unlock()

	_, err = os.Stat(store.StreamPath("aabbccdd"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	res, err := store.ReadLogChunks("aabbccdd", 0, 64<<10, "all")
	require.NoError(t, err)
	assert.False(t, res.HasStderr)
	require.Len(t, res.Chunks, 1)
	assert.Equal(t, StreamStdout, res.Chunks[0].Stream)
	assert.Equal(t, "legacy line\n", res.Chunks[0].Text)

	// Reopening and writing to Stderr backfills the prior plain bytes as stdout.
	w2, err := store.LogWriter("aabbccdd")
	require.NoError(t, err)
	_, err = w2.Stderr().Write([]byte("boom\n"))
	require.NoError(t, err)
	require.NoError(t, w2.Sync())
	store.mu.Lock()
	require.NoError(t, store.closeLog("aabbccdd"))
	store.mu.Unlock()

	res2, err := store.ReadLogChunks("aabbccdd", 0, 64<<10, "all")
	require.NoError(t, err)
	assert.True(t, res2.HasStderr)
	require.Len(t, res2.Chunks, 2)
	assert.Equal(t, LogChunk{Stream: StreamStdout, Text: "legacy line\n"}, res2.Chunks[0])
	assert.Equal(t, LogChunk{Stream: StreamStderr, Text: "boom\n"}, res2.Chunks[1])

	// Empty tail at EOF still reports HasStderr accurately.
	eof, err := store.ReadLogChunks("aabbccdd", res2.TotalBytes, 64<<10, "all")
	require.NoError(t, err)
	assert.Empty(t, eof.Chunks)
	assert.True(t, eof.HasStderr)

	// Missing log returns an empty result rather than an error.
	missing, err := store.ReadLogChunks("11223344", 0, 64<<10, "all")
	require.NoError(t, err)
	assert.Empty(t, missing.Chunks)
	assert.Zero(t, missing.TotalBytes)

	// Invalid ID is rejected.
	_, err = store.ReadLogChunks("../bad", 0, 64<<10, "all")
	assert.ErrorIs(t, err, ErrBadState)
}

func TestDashboardAPIsAssetsAndJobPageInit(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.DisableCPU = true
		c.MaxConcurrent = 4
		c.CPUBudget = 8
	})

	j, _, err := srv.Enqueue(Spec{
		Name:    "emit-both",
		Command: []string{"sh", "-c", "echo hello-out; echo hello-err >&2"},
	})
	require.NoError(t, err)
	waitState(t, srv, j.ID, StateCompleted)

	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	// /api/dashboard returns unified snapshot (and includes occupancy).
	res, err := http.Get(front.URL + "/api/dashboard?occupancy=1")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	var snap dashboardSnapshot
	require.NoError(t, json.NewDecoder(res.Body).Decode(&snap))
	res.Body.Close()
	assert.True(t, snap.OK)
	assert.Equal(t, 4, snap.Scheduler.MaxConcurrent)
	assert.Equal(t, 4, snap.SchedulerView.Cap.Limit)
	assert.InDelta(t, 8.0, snap.SchedulerView.CPU.Budget, 1e-9)
	require.Len(t, snap.Jobs, 1)
	assert.Equal(t, j.ID, snap.Jobs[0].ID)
	assert.Equal(t, StateCompleted, snap.Jobs[0].State)
	assert.True(t, snap.Jobs[0].Terminal)
	assert.Len(t, snap.Graph.Nodes, 1)

	// 2. /api/scheduler-load returns SchedulerLoadView JSON.
	res, err = http.Get(front.URL + "/api/scheduler-load")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	var sv SchedulerLoadView
	require.NoError(t, json.NewDecoder(res.Body).Decode(&sv))
	res.Body.Close()
	assert.Equal(t, 4, sv.Cap.Limit)
	assert.InDelta(t, 8.0, sv.CPU.Budget, 1e-9)

	// 3. /api/jobs/{id}/logs?format=chunks returns structured stdout/stderr chunks.
	res, err = http.Get(front.URL + "/api/jobs/" + j.ID + "/logs?format=chunks")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	var lc logChunksResponse
	require.NoError(t, json.NewDecoder(res.Body).Decode(&lc))
	res.Body.Close()
	assert.True(t, lc.OK)
	assert.True(t, lc.HasStderr)
	assert.True(t, lc.Terminal)
	assert.Equal(t, StateCompleted, lc.State)
	assert.NotEmpty(t, lc.Chunks)

	res, err = http.Get(front.URL + "/api/jobs/" + j.ID + "/logs?format=chunks&stream=bogus")
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)

	// Default raw logs endpoint remains text/plain.
	res, err = http.Get(front.URL + "/api/jobs/" + j.ID + "/logs")
	require.NoError(t, err)
	rawBody, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.Contains(t, res.Header.Get("Content-Type"), "text/plain")
	assert.Contains(t, string(rawBody), "hello-out")
	assert.Contains(t, string(rawBody), "hello-err")

	for name, wantCT := range assetTypes {
		res, err = http.Get(front.URL + "/assets/" + name)
		require.NoError(t, err)
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		assert.Equal(t, http.StatusOK, res.StatusCode, "asset %s", name)
		assert.Equal(t, wantCT, res.Header.Get("Content-Type"), "asset %s", name)
		assert.NotEmpty(t, body, "asset %s", name)
	}
	chunkRE := regexp.MustCompile(`['"]\.\./(chunk-[A-Za-z0-9_-]+\.js)['"]`)
	for _, mod := range []string{"snippets/ui/perf-graph.js", "snippets/ui/dag-view.js", "snippets/ui/fit-label.js"} {
		res, err = http.Get(front.URL + "/assets/" + mod)
		require.NoError(t, err)
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode, "snippet %s", mod)
		assert.Equal(t, "text/javascript; charset=utf-8", res.Header.Get("Content-Type"), "snippet %s", mod)
		assert.NotEmpty(t, body, "snippet %s", mod)
		for _, m := range chunkRE.FindAllSubmatch(body, -1) {
			chunkPath := "/assets/snippets/" + string(m[1])
			cres, cerr := http.Get(front.URL + chunkPath)
			require.NoError(t, cerr)
			cbody, _ := io.ReadAll(cres.Body)
			cres.Body.Close()
			assert.Equal(t, http.StatusOK, cres.StatusCode, "chunk %s", chunkPath)
			assert.NotEmpty(t, cbody, "chunk %s", chunkPath)
		}
	}
	for _, bad := range []string{"/assets/nonexistent.js", "/assets/../dashboard.html", "/assets/", "/assets/snippets/missing.js", "/assets/snippets/../app.js", "/assets/snippets/ui/readme.txt"} {
		res, err = http.Get(front.URL + bad)
		require.NoError(t, err)
		res.Body.Close()
		assert.Equal(t, http.StatusNotFound, res.StatusCode, "path %s", bad)
	}

	// 5. Standalone /job/{id} embeds valid JSON in data-init with stdout/stderr chunks.
	res, err = http.Get(front.URL + "/job/" + j.ID)
	require.NoError(t, err)
	pageBytes, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
	re := regexp.MustCompile(`data-init="([^"]*)"`)
	m := re.FindSubmatch(pageBytes)
	require.Len(t, m, 2, "expected data-init JSON attribute on /job/{id}")
	var initPayload jobInitPayload
	require.NoError(t, json.Unmarshal([]byte(html.UnescapeString(string(m[1]))), &initPayload))
	assert.True(t, initPayload.Terminal)
	assert.Equal(t, StateCompleted, initPayload.State)
	assert.NotEmpty(t, initPayload.Chunks)
}

func TestSchedulerLoadViewTracksHoldersWaitersAndGroups(t *testing.T) {
	sched := NewScheduler(SchedulerConfig{
		MaxConcurrent: 1,
		CPUBudget:     4,
		DefaultCost:   1,
		DisableCPU:    true,
		Groups:        map[string]int{"gpu": 1, "idle": 2},
	})
	defer sched.Close()

	l1, ok, err := sched.TryAcquire(LeaseRequest{ID: "holder-1", Class: "build", Group: "gpu", Policy: JobPolicy{Cost: 1}})
	require.NoError(t, err)
	require.True(t, ok)
	defer l1.Release()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		l2, err := sched.Acquire(ctx, LeaseRequest{ID: "waiter-1", Class: "build", Group: "gpu", Policy: JobPolicy{Cost: 1}}, nil)
		if err == nil && l2 != nil {
			l2.Release()
		}
	}()

	require.Eventually(t, func() bool {
		return len(sched.LoadView().Leases) == 2
	}, 2*time.Second, 10*time.Millisecond)

	lv := sched.LoadView()
	assert.Equal(t, 1, lv.Cap.Limit)
	assert.Equal(t, 1, lv.Cap.Active)
	assert.Equal(t, []string{"holder-1"}, lv.Cap.Holders)
	assert.Len(t, lv.Groups, 2)
	assert.Equal(t, "gpu", lv.Groups[0].Name)
	assert.Equal(t, []string{"holder-1"}, lv.Groups[0].Holders)
	assert.Equal(t, []string{"waiter-1"}, lv.Groups[0].WaitingIDs)
	assert.Equal(t, "idle", lv.Groups[1].Name)

	var sawHolder, sawWaiter bool
	for _, lease := range lv.Leases {
		if lease.ID == "holder-1" {
			sawHolder = true
			assert.True(t, lease.Holding)
			assert.Equal(t, "build", lease.Class)
		}
		if lease.ID == "waiter-1" {
			sawWaiter = true
			assert.False(t, lease.Holding)
			assert.NotNil(t, lease.Wait)
		}
	}
	assert.True(t, sawHolder)
	assert.True(t, sawWaiter)

	cancel()
	<-waitDone
}
