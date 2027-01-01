package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

func TestCLILimitsReadSetClearResetAndJSON(t *testing.T) {
	dir := shortDir(t)
	srv := startDaemon(t, dir)
	srv.Scheduler().SetGroups(map[string]int{"deploy": 1})

	// Read-only shows declared defaults with no override.
	out, err := capture(t, func() error { return run([]string{"--dir", dir, "limits"}) })
	require.NoError(t, err)
	assert.Contains(t, out, "max_jobs")
	assert.Contains(t, out, "budget")
	assert.Contains(t, out, "default_cost")
	assert.Contains(t, out, "group deploy")
	assert.NotContains(t, out, "override")

	// Set overrides with --dir before limits and flags after limits.
	out, err = capture(t, func() error {
		return run([]string{"--dir", dir, "limits", "-j", "6", "--budget", "44", "--cost", "0.5", "--group", "deploy=3"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "max_jobs     6")
	assert.Contains(t, out, "override 6")
	assert.Contains(t, out, "budget       44")
	assert.Contains(t, out, "override 44")
	assert.Contains(t, out, "default_cost 0.5")
	assert.Contains(t, out, "override 0.5")
	assert.Contains(t, out, "group deploy 3 (default 1, override 3)")

	// --json returns raw SchedulerStatus.
	raw, err := capture(t, func() error { return run([]string{"--dir", dir, "limits", "--json"}) })
	require.NoError(t, err)
	var st jobserver.SchedulerStatus
	require.NoError(t, json.Unmarshal([]byte(raw), &st))
	assert.Equal(t, 6, st.MaxConcurrent)
	require.NotNil(t, st.MaxConcurrentOverride)
	assert.Equal(t, 6, *st.MaxConcurrentOverride)
	assert.InDelta(t, 44, st.Budget, 1e-9)
	require.NotNil(t, st.BudgetOverride)
	assert.InDelta(t, 44, *st.BudgetOverride, 1e-9)
	assert.InDelta(t, 0.5, st.DefaultCost, 1e-9)
	require.NotNil(t, st.DefaultCostOverride)
	assert.InDelta(t, 0.5, *st.DefaultCostOverride, 1e-9)

	// Flags work when --dir comes after limits too.
	out, err = capture(t, func() error {
		return run([]string{"limits", "--dir", dir, "-j", "8", "--budget", "32"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "max_jobs     8")
	assert.Contains(t, out, "budget       32")

	// Global -j before limits also works cleanly.
	out, err = capture(t, func() error {
		return run([]string{"--dir", dir, "-j", "5", "limits"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "max_jobs     5")

	out, err = capture(t, func() error {
		return run([]string{"--dir", dir, "config", "-j", "0", "--budget", "0"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "max_jobs     unlimited")
	assert.Contains(t, out, "override unlimited")
	assert.Contains(t, out, "override auto")

	// stats shows effective max_jobs.
	statsOut, err := capture(t, func() error { return run([]string{"--dir", dir, "stats"}) })
	require.NoError(t, err)
	assert.Contains(t, statsOut, "max_jobs unlimited")

	// Individual clear flags.
	out, err = capture(t, func() error {
		return run([]string{"--dir", dir, "limits", "--clear-jobs", "--clear-budget", "--clear-cost", "--clear-group", "deploy"})
	})
	require.NoError(t, err)
	assert.NotContains(t, out, "override")

	// An override for a group that is not declared is kept, and the command says so.
	_, errOut, err := captureBoth(t, func() error { return run([]string{"--dir", dir, "limits", "--group", "typo=2"}) })
	require.NoError(t, err)
	assert.Contains(t, errOut, "group typo is not declared")
	_, errOut, err = captureBoth(t, func() error { return run([]string{"--dir", dir, "limits", "--group", "deploy=2"}) })
	require.NoError(t, err)
	assert.Empty(t, errOut)

	// Set and reset all overrides at once.
	_, err = capture(t, func() error {
		return run([]string{"--dir", dir, "limits", "-j", "9", "--budget", "24", "--group", "deploy=4"})
	})
	require.NoError(t, err)
	out, err = capture(t, func() error { return run([]string{"--dir", dir, "limits", "--reset"}) })
	require.NoError(t, err)
	assert.NotContains(t, out, "override")
	assert.Contains(t, out, "group deploy 1 (default 1)")

	// Invalid CLI invocations fail cleanly.
	for _, args := range [][]string{
		{"--dir", dir, "limits", "-j", "-1"},
		{"--dir", dir, "limits", "--budget", "-2"},
		{"--dir", dir, "limits", "--group", "bad"},
		{"--dir", dir, "limits", "--group", "deploy=0"},
		{"--dir", dir, "limits", "--group", "deploy=2", "--clear-group", "deploy"},
	} {
		_, err := capture(t, func() error { return run(args) })
		assert.Error(t, err, "args: %v", args)
	}
}
