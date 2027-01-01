package spool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadEntryEnforcesConfiguredSmallByteBound(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, &stoppedInbox{}, WithBounds(10, 64))

	big := filepath.Join(dir, "oversized.json")
	require.NoError(t, os.WriteFile(big, []byte(strings.Repeat("a", 128)), 0o644))

	_, err := s.readEntry(big)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds 64 bytes")
}

func TestResumeDropsOversizedSidecar(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, &stoppedInbox{})

	specPath := filepath.Join(dir, "item.json")
	require.NoError(t, os.WriteFile(specPath, []byte(`{"command":["true"]}`), 0o644))
	info, err := os.Stat(specPath)
	require.NoError(t, err)

	sidecar := s.sidecar("item.json")
	require.NoError(t, os.WriteFile(sidecar, []byte(strings.Repeat("x", maxSidecarBytes+64)), 0o644))

	task, known, err := s.resume(entry{name: "item.json", mtime: info.ModTime(), size: info.Size()})
	require.NoError(t, err)
	assert.Nil(t, task)
	assert.False(t, known)
	_, statErr := os.Stat(sidecar)
	assert.True(t, os.IsNotExist(statErr), "oversized sidecar must be dropped")
}
