package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

func TestStatsPrintsAnUnreadableHostLoadAsAnError(t *testing.T) {
	out, err := capture(t, func() error {
		printCPU(jobserver.CPUReport{CPUs: 4, HostBusy: 1.5, HostError: "this host has no /proc/stat"})
		return nil
	})
	require.NoError(t, err)
	assert.Contains(t, out, "host     unknown")
	assert.Contains(t, out, "configuration error: the host's CPU load is unknown (this host has no /proc/stat)")
	assert.Contains(t, out, "destabilize the system under load")
	assert.NotContains(t, out, "1.50", "an estimate is not shown as the host's load")
}

func TestStatsPrintsAReadableHostLoadAsANumber(t *testing.T) {
	out, err := capture(t, func() error {
		printCPU(jobserver.CPUReport{CPUs: 4, HostBusy: 1.5, HostRunnable: 6})
		return nil
	})
	require.NoError(t, err)
	assert.Contains(t, out, "host     1.50")
	assert.Contains(t, out, "runnable 6")
	assert.NotContains(t, out, "error")
}

func TestPrintStatsShowsSchedules(t *testing.T) {
	out, err := capture(t, func() error {
		printStats(&jobserver.Stats{
			Dir:     "/tmp/x",
			ByState: map[string]int{"completed": 2},
			Schedules: []jobserver.ScheduleInfo{
				{Name: "nightly", Every: time.Hour, Added: 3, Skipped: 1, LastTask: "j-1", LastError: "boom"},
			},
		})
		return nil
	})
	require.NoError(t, err)
	assert.Contains(t, out, "schedule nightly every 1h0m0s added 3 skipped 1 last j-1 error boom")
}

func TestPrintMonitorsShowsTerminalResult(t *testing.T) {
	now := time.Now()
	raw, err := json.Marshal(jobserver.MonitorStatus{
		Checks:     4,
		LastCheck:  now.Add(-5 * time.Second),
		LastDetail: "ready",
	})
	require.NoError(t, err)
	out, err := capture(t, func() error {
		return printMonitors([]jobserver.MonitorView{{
			Job: &jobserver.Job{
				ID:      "j-m1",
				State:   jobserver.StateCompleted,
				Monitor: &jobserver.MonitorSpec{Kind: "ping"},
				Result:  raw,
			},
		}}, now)
	})
	require.NoError(t, err)
	assert.Contains(t, out, "j-m1")
	assert.Contains(t, out, "ready")
	assert.Contains(t, out, "4")
}

func TestReadCommandLineBoundsSize(t *testing.T) {
	dir := t.TempDir()
	okPath := filepath.Join(dir, "ok.txt")
	require.NoError(t, os.WriteFile(okPath, []byte("echo 'hello world'\n"), 0o644))
	f, err := os.Open(okPath)
	require.NoError(t, err)
	defer f.Close()
	line, err := readCommandLine(f)
	require.NoError(t, err)
	assert.Equal(t, "echo 'hello world'", line)

	bigPath := filepath.Join(dir, "big.txt")
	require.NoError(t, os.WriteFile(bigPath, []byte(strings.Repeat("a", maxCommandLine+1)), 0o644))
	f2, err := os.Open(bigPath)
	require.NoError(t, err)
	defer f2.Close()
	_, err = readCommandLine(f2)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds")
}

func TestCLIQueueRejectsNegativeDeadline(t *testing.T) {
	dir := shortDir(t)
	_, err := capture(t, func() error {
		return run([]string{"--dir", dir, "queue", "--monitor", "ping", "--deadline", "-1s"})
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "deadline")
}

func TestCLILogsDrainsPastSingleChunk(t *testing.T) {
	dir := shortDir(t)
	startDaemon(t, dir)
	out, err := capture(t, func() error {
		return run([]string{"--dir", dir, "queue", "--wait", "--", "sh", "-c", "dd if=/dev/zero bs=1024 count=300 2>/dev/null | tr '\\0' 'x'"})
	})
	require.NoError(t, err)
	id := strings.Split(strings.TrimSpace(out), "\n")[0]

	logs, err := capture(t, func() error {
		return run([]string{"--dir", dir, "logs", id})
	})
	require.NoError(t, err)
	assert.Len(t, logs, 300*1024)
}
