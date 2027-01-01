package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

func TestCLIGlobalFlagValidationAndZeroJobs(t *testing.T) {
	root := newRootCmd()
	require.NoError(t, root.PersistentFlags().Parse([]string{"--jobs", "0"}))
	// Verify via subcommand execution that --jobs no parses cleanly while invalid values fail.
	assert.Error(t, run([]string{"--jobs", "-1", "list"}))
	assert.Error(t, run([]string{"--budget", "-2", "list"}))
	assert.Error(t, run([]string{"--cost", "-1", "list"}))
	assert.Error(t, run([]string{"--sample", "0s", "list"}))

	var got jobserver.Config
	g := &globals{}
	cmd := newRootCmd()
	g.flags = cmd.PersistentFlags()
	require.NoError(t, g.flags.Set("jobs", "0"))
	g.jobs = 0
	got = g.config()
	assert.Equal(t, 0, got.MaxConcurrent, "explicit --jobs 0 must set unlimited concurrency")
}

func TestCLIPolicyValidationRejectsBadAffinityAndCPU(t *testing.T) {
	dir := shortDir(t)
	srv := startDaemon(t, dir)
	j, _, err := srv.Enqueue(jobserver.Spec{Command: []string{"true"}, Draft: true})
	require.NoError(t, err)

	assert.Error(t, run([]string{"--dir", dir, "queue", "--affinity", "0-3", "--", "true"}))
	assert.Error(t, run([]string{"--dir", dir, "queue", "--cpu", "-1", "--", "true"}))
	assert.Error(t, run([]string{"--dir", dir, "policy", "--affinity", "bogus", j.ID}))
}

func TestCLILogsTracksRawBytesAcrossChunksWithNonUTF8(t *testing.T) {
	dir := shortDir(t)
	srv := startDaemon(t, dir)
	j, err := srv.Store().Create(&jobserver.Spec{Command: []string{"true"}, Draft: true})
	require.NoError(t, err)

	// Write >256 KiB containing invalid UTF-8 bytes followed by a clear ASCII sentinel.
	w, err := srv.Store().LogWriter(j.ID)
	require.NoError(t, err)
	chunk := bytes.Repeat([]byte{0xff, 'x'}, 140<<10)
	_, err = w.Write(chunk)
	require.NoError(t, err)
	_, err = w.Write([]byte("END_MARKER\n"))
	require.NoError(t, err)
	require.NoError(t, srv.Store().Finish(j.ID, jobserver.StateCompleted, 0, "", nil, -1))

	out, err := capture(t, func() error { return run([]string{"--dir", dir, "logs", j.ID}) })
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(out, "END_MARKER\n"), "logs must reach exact end of binary log across chunks")
}
