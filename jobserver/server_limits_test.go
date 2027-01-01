package jobserver

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerUpdateLimitsAdmitsQueuedJobsImmediately(t *testing.T) {
	t.Run("cap raise", func(t *testing.T) {
		hold := make(chan struct{})
		entered := make(chan string, 4)
		runner := &fakeRunner{hold: hold, entered: entered}
		srv := newTestServer(t, func(c *Config) {
			c.DisableCPU = true
			c.MaxConcurrent = 1
			c.CPUBudget = 8
			c.DefaultCost = 1
			c.Runner = runner
		})
		defer close(hold)

		j1, _, err := srv.Enqueue(Spec{Command: []string{"a"}})
		require.NoError(t, err)
		j2, _, err := srv.Enqueue(Spec{Command: []string{"b"}})
		require.NoError(t, err)

		require.Equal(t, j1.ID, <-entered)
		require.Eventually(t, func() bool {
			return len(srv.SchedulerStatus().Waiting) == 1
		}, 5*time.Second, 5*time.Millisecond)

		st, err := srv.UpdateLimits(LimitsUpdate{MaxConcurrent: new(2)})
		require.NoError(t, err)
		assert.Equal(t, 2, st.MaxConcurrent)
		assert.Equal(t, 1, st.MaxConcurrentDeclared)
		require.NotNil(t, st.MaxConcurrentOverride)
		assert.Equal(t, 2, *st.MaxConcurrentOverride)

		select {
		case id := <-entered:
			assert.Equal(t, j2.ID, id)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "queued job did not start after raising max_concurrent")
		}
	})

	t.Run("budget raise", func(t *testing.T) {
		hold := make(chan struct{})
		entered := make(chan string, 4)
		runner := &fakeRunner{hold: hold, entered: entered}
		srv := newTestServer(t, func(c *Config) {
			c.DisableCPU = true
			c.MaxConcurrent = 4
			c.CPUBudget = 1
			c.DefaultCost = 1
			c.Runner = runner
		})
		defer close(hold)

		for _, cmd := range []string{"a", "b", "c"} {
			_, _, err := srv.Enqueue(Spec{Command: []string{cmd}})
			require.NoError(t, err)
		}
		<-entered
		<-entered
		require.Eventually(t, func() bool {
			st := srv.SchedulerStatus()
			return len(st.Waiting) == 1 && st.Waiting[0].Wait != nil && st.Waiting[0].Wait.Kind == WaitCPU
		}, 5*time.Second, 5*time.Millisecond)

		st, err := srv.UpdateLimits(LimitsUpdate{Budget: new(4.0)})
		require.NoError(t, err)
		assert.InDelta(t, 4, st.Budget, 1e-9)
		assert.InDelta(t, 1, st.BudgetDeclared, 1e-9)
		require.NotNil(t, st.BudgetOverride)
		assert.InDelta(t, 4, *st.BudgetOverride, 1e-9)

		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "queued job did not start after raising budget")
		}
	})
}

func TestServerUpdateLimitsIsAtomicOnError(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.DisableCPU = true
		c.MaxConcurrent = 2
		c.CPUBudget = 4
		c.DefaultCost = 1
	})
	srv.Scheduler().SetGroups(map[string]int{"g": 1})

	_, err := srv.UpdateLimits(LimitsUpdate{MaxConcurrent: new(3), Budget: new(6.0)})
	require.NoError(t, err)

	cases := []LimitsUpdate{
		{MaxConcurrent: new(8), Budget: new(-1.0)},
		{Budget: new(10.0), DefaultCost: new(-0.5)},
		{Reset: true, Groups: map[string]*int{"g": new(0)}},
		{MaxConcurrent: new(8), Groups: map[string]*int{"": new(2)}},
		{MaxConcurrent: new(5), ClearMaxConcurrent: true},
		{Budget: new(5.0), ClearBudget: true},
		{DefaultCost: new(2.0), ClearDefaultCost: true},
	}
	for _, u := range cases {
		_, err := srv.UpdateLimits(u)
		require.ErrorIs(t, err, ErrInvalidLimit)
		st := srv.SchedulerStatus()
		assert.Equal(t, 3, st.MaxConcurrent, "failed update must leave max_concurrent unchanged")
		assert.InDelta(t, 6, st.Budget, 1e-9, "failed update must leave budget unchanged")
	}
}

func TestServerLimitsPersistAcrossRestartAndDeleteWhenCleared(t *testing.T) {
	dir := t.TempDir()
	open := func(maxJobs int, budget, cost float64) *Server {
		cfg := DefaultConfig(dir)
		cfg.HTTPAddr = ""
		cfg.UnixSocket = ""
		cfg.IPC = false
		cfg.DisableCPU = true
		cfg.MaxConcurrent = maxJobs
		cfg.CPUBudget = budget
		cfg.DefaultCost = cost
		srv, err := New(cfg)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		return srv
	}

	srv := open(2, 4, 1)
	srv.Scheduler().SetGroups(map[string]int{"deploy": 1})
	st, err := srv.UpdateLimits(LimitsUpdate{
		MaxConcurrent: new(6),
		Budget:        new(12.0),
		DefaultCost:   new(0.5),
		Groups:        map[string]*int{"deploy": new(3)},
	})
	require.NoError(t, err)
	assert.Equal(t, 6, st.MaxConcurrent)
	assert.InDelta(t, 12, st.Budget, 1e-9)
	assert.InDelta(t, 0.5, st.DefaultCost, 1e-9)
	require.NoError(t, srv.Close())

	// Restart with different declared startup defaults: persisted overrides win over them.
	srv2 := open(3, 8, 2)
	srv2.Scheduler().SetGroups(map[string]int{"deploy": 1})
	st2 := srv2.SchedulerStatus()
	assert.Equal(t, 6, st2.MaxConcurrent)
	assert.Equal(t, 3, st2.MaxConcurrentDeclared)
	require.NotNil(t, st2.MaxConcurrentOverride)
	assert.Equal(t, 6, *st2.MaxConcurrentOverride)
	assert.InDelta(t, 12, st2.Budget, 1e-9)
	assert.InDelta(t, 8, st2.BudgetDeclared, 1e-9)
	require.NotNil(t, st2.BudgetOverride)
	assert.InDelta(t, 12, *st2.BudgetOverride, 1e-9)
	assert.InDelta(t, 0.5, st2.DefaultCost, 1e-9)
	assert.InDelta(t, 2, st2.DefaultCostDeclared, 1e-9)
	require.NotNil(t, st2.DefaultCostOverride)
	assert.InDelta(t, 0.5, *st2.DefaultCostOverride, 1e-9)
	require.Equal(t, []GroupInfo{{Name: "deploy", Limit: 3, Declared: 1, Override: new(3)}}, st2.Groups)

	// Reset deletes the meta row and restores declared startup defaults.
	st3, err := srv2.UpdateLimits(LimitsUpdate{Reset: true})
	require.NoError(t, err)
	assert.Equal(t, 3, st3.MaxConcurrent)
	assert.Nil(t, st3.MaxConcurrentOverride)
	assert.InDelta(t, 8, st3.Budget, 1e-9)
	assert.Nil(t, st3.BudgetOverride)
	assert.InDelta(t, 2, st3.DefaultCost, 1e-9)
	assert.Nil(t, st3.DefaultCostOverride)
	require.Equal(t, []GroupInfo{{Name: "deploy", Limit: 1, Declared: 1}}, st3.Groups)

	// Confirm the meta row itself was deleted from SQLite.
	var val string
	err = srv2.Store().db.QueryRow(`SELECT value FROM meta WHERE key = ?`, metaSchedulerLimits).Scan(&val)
	assert.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, srv2.Close())

	// Reopening after reset keeps declared defaults with no overrides.
	srv3 := open(3, 8, 2)
	defer func() { require.NoError(t, srv3.Close()) }()
	st4 := srv3.SchedulerStatus()
	assert.Equal(t, 3, st4.MaxConcurrent)
	assert.Nil(t, st4.MaxConcurrentOverride)
	assert.Nil(t, st4.BudgetOverride)
	assert.Nil(t, st4.DefaultCostOverride)
}

func TestSharedSchedulerDoesNotReplayPersistedLimits(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.HTTPAddr = ""
	cfg.UnixSocket = ""
	cfg.IPC = false
	cfg.DisableCPU = true
	cfg.MaxConcurrent = 2
	srv, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	_, err = srv.UpdateLimits(LimitsUpdate{MaxConcurrent: new(9)})
	require.NoError(t, err)
	require.NoError(t, srv.Close())

	shared := NewScheduler(SchedulerConfig{DisableCPU: true, MaxConcurrent: 2})
	defer shared.Close()
	cfg.Scheduler = shared
	srv2, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, srv2.Start())
	defer func() { require.NoError(t, srv2.Close()) }()

	assert.Equal(t, 2, shared.MaxConcurrent(), "a shared scheduler keeps its host's limits")
	assert.Nil(t, shared.Status().MaxConcurrentOverride)
}

func TestHTTPLimitsEndpoints(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.DisableCPU = true
		c.MaxConcurrent = 2
		c.CPUBudget = 4
		c.DefaultCost = 1
	})
	srv.Scheduler().SetGroups(map[string]int{"deploy": 1})
	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	send := func(method, body string, wantStatus int) Response {
		t.Helper()
		req, err := http.NewRequest(method, front.URL+"/api/limits", bytes.NewBufferString(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		require.Equal(t, wantStatus, res.StatusCode, "%s %s", method, body)
		var resp Response
		require.NoError(t, json.NewDecoder(res.Body).Decode(&resp))
		return resp
	}

	// GET returns declared defaults with no overrides.
	got := send(http.MethodGet, "", http.StatusOK)
	require.True(t, got.OK)
	require.NotNil(t, got.Scheduler)
	assert.Equal(t, 2, got.Scheduler.MaxConcurrent)
	assert.Equal(t, 2, got.Scheduler.MaxConcurrentDeclared)
	assert.Nil(t, got.Scheduler.MaxConcurrentOverride)
	assert.InDelta(t, 4, got.Scheduler.Budget, 1e-9)
	assert.InDelta(t, 4, got.Scheduler.BudgetDeclared, 1e-9)
	assert.Nil(t, got.Scheduler.BudgetOverride)

	// POST with flat JSON body.
	got = send(http.MethodPost, `{"max_concurrent":6,"budget":44,"default_cost":0.5}`, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, 6, got.Scheduler.MaxConcurrent)
	assert.InDelta(t, 44, got.Scheduler.Budget, 1e-9)
	assert.InDelta(t, 0.5, got.Scheduler.DefaultCost, 1e-9)

	// PATCH with flat group override.
	got = send(http.MethodPatch, `{"groups":{"deploy":3}}`, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, []GroupInfo{{Name: "deploy", Limit: 3, Declared: 1, Override: new(3)}}, got.Scheduler.Groups)

	// PUT with standard wire envelope clearing one group and budget.
	got = send(http.MethodPut, `{"op":"limits","limits":{"groups":{"deploy":null},"clear_budget":true}}`, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, 6, got.Scheduler.MaxConcurrent)
	assert.InDelta(t, 4, got.Scheduler.Budget, 1e-9)
	assert.Nil(t, got.Scheduler.BudgetOverride)
	assert.Equal(t, []GroupInfo{{Name: "deploy", Limit: 1, Declared: 1}}, got.Scheduler.Groups)

	// Wire envelope without limits reads current state.
	got = send(http.MethodPost, `{"op":"limits"}`, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, 6, got.Scheduler.MaxConcurrent)

	// Empty body reads current state.
	got = send(http.MethodPost, ``, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, 6, got.Scheduler.MaxConcurrent)

	// Reset via flat body clears every override.
	got = send(http.MethodPost, `{"reset":true}`, http.StatusOK)
	require.True(t, got.OK)
	assert.Equal(t, 2, got.Scheduler.MaxConcurrent)
	assert.Nil(t, got.Scheduler.MaxConcurrentOverride)
	assert.Nil(t, got.Scheduler.DefaultCostOverride)

	// Invalid bodies and invalid limits return HTTP 400.
	badBodies := []string{
		`{not-json`,
		`null`,
		`[]`,
		`{"max_jobs":6}`,
		`{"op":"pause"}`,
		`{"op":"limits","limits":{"unknown":1}}`,
		`{"max_concurrent":-1}`,
		`{"budget":-2}`,
		`{"default_cost":-0.1}`,
		`{"groups":{"deploy":0}}`,
		`{"max_concurrent":4,"clear_max_concurrent":true}`,
	}
	for _, body := range badBodies {
		bad := send(http.MethodPost, body, http.StatusBadRequest)
		assert.False(t, bad.OK, body)
		assert.Equal(t, CodeBadRequest, bad.Code, body)
	}
}

func TestClientLimitsOverUnixSocket(t *testing.T) {
	dir := shortDir(t)
	srv := newTestServer(t, func(c *Config) {
		c.Dir = dir
		c.UnixSocket = filepath.Join(dir, "go-jobserver.sock")
		c.DisableCPU = true
		c.MaxConcurrent = 2
		c.CPUBudget = 4
		c.DefaultCost = 1
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, srv.Config())
	require.NoError(t, err)
	defer c.Close()

	resp, err := c.Limits(ctx)
	require.NoError(t, err)
	require.True(t, resp.OK, resp.Error)
	require.NotNil(t, resp.Scheduler)
	assert.Equal(t, 2, resp.Scheduler.MaxConcurrent)

	resp, err = c.UpdateLimits(ctx, LimitsUpdate{MaxConcurrent: new(5), Budget: new(16.0)})
	require.NoError(t, err)
	require.True(t, resp.OK, resp.Error)
	assert.Equal(t, 5, resp.Scheduler.MaxConcurrent)
	assert.InDelta(t, 16, resp.Scheduler.Budget, 1e-9)

	// Stats also reflects the effective MaxConcurrent.
	stats := srv.Stats()
	assert.Equal(t, 5, stats.MaxConcurrent)
}

func TestDashboardRendersRuntimeLimitsControlAndFocusSafeRefresh(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.DisableCPU = true
		c.MaxConcurrent = 3
		c.CPUBudget = 6
	})
	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	fetchPath := func(path string) string {
		t.Helper()
		res, err := http.Get(front.URL + path)
		require.NoError(t, err)
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
		b, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return string(b)
	}

	page := fetchPath("/")
	assert.NotContains(t, page, `http-equiv="refresh"`, "meta refresh must be replaced with focus-safe incremental polling")
	assert.Contains(t, page, "max_jobs 3")
	assert.Contains(t, page, `id="lim-jobs"`)
	assert.Contains(t, page, `id="lim-budget"`)
	assert.Contains(t, page, `id="lim-cost"`)
	assert.Contains(t, page, "Apply")
	assert.Contains(t, page, "Reset")
	assert.Contains(t, page, `autocomplete="off"`, "a restored field value would read as an edit")
	assert.Contains(t, page, `/assets/app.js`)

	script := fetchPath("/assets/app.js")
	assert.Contains(t, script, "/api/limits")
	assert.Contains(t, script, "/api/dashboard")
	assert.Contains(t, script, "setInterval")
	assert.Contains(t, script, "document.activeElement")
	assert.Contains(t, script, "document.hasFocus")
	assert.Contains(t, script, "visibilitychange")
	assert.Contains(t, script, "defaultValue", "only an edited field becomes an override")
	assert.NotContains(t, script, "location.reload", "dashboard must update incrementally without full-page reload")

	_, err := srv.UpdateLimits(LimitsUpdate{MaxConcurrent: new(0), Budget: new(12.0)})
	require.NoError(t, err)
	page = fetchPath("/")
	assert.Contains(t, page, "max_jobs unlimited")
	assert.Contains(t, page, `value="0"`)
	assert.Contains(t, page, `value="12"`)
}
