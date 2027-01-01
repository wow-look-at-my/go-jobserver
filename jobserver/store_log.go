// A LogWriter appends one job's output.

package jobserver

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

// maxReadLog bounds one ReadLog allocation.
const maxReadLog = 16 << 20

// SyncLog flushes a job's log if the store holds it open. Unlike LogWriter, it
// never opens one, so a flush after the job ends leaves no file open.
func (s *Store) SyncLog(id string) error {
	id = CanonicalID(id)
	if !validID(id) {
		return nil
	}
	s.mu.Lock()
	w, ok := s.logs[id]
	s.mu.Unlock()
	if !ok {
		return nil
	}
	// Finish can close the file between the lookup and the flush. Close flushed it.
	if err := w.Sync(); !errors.Is(err, os.ErrClosed) {
		return err
	}
	return nil
}

// SyncOpenLogs flushes every open log file to stable storage.
func (s *Store) SyncOpenLogs() map[string]error {
	s.mu.Lock()
	open := make(map[string]*LogWriter, len(s.logs))
	for id, w := range s.logs {
		open[id] = w
	}
	s.mu.Unlock()
	var errs map[string]error
	for id, w := range open {
		if err := w.Sync(); err != nil && !errors.Is(err, os.ErrClosed) {
			if errs == nil {
				errs = map[string]error{}
			}
			errs[id] = err
		}
	}
	return errs
}

func (s *Store) LogBytes(id string) int64 {
	id = CanonicalID(id)
	if !validID(id) {
		return 0
	}
	info, err := os.Stat(s.LogPath(id))
	if err != nil {
		return 0
	}
	return info.Size()
}

// logBytesLocked returns a job's current log size. Caller holds s.mu.
func (s *Store) logBytesLocked(id string) int64 {
	if w, ok := s.logs[id]; ok {
		return w.N()
	}
	return s.LogBytes(id)
}

// ReadLog returns up to max bytes of a job's output starting at offset.
func (s *Store) ReadLog(id string, offset int64, max int) ([]byte, error) {
	id = CanonicalID(id)
	if !validID(id) {
		return nil, fmt.Errorf("%w: invalid job id %q", ErrBadState, id)
	}
	f, err := os.Open(s.LogPath(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return nil, err
		}
	}
	if max <= 0 {
		max = 64 << 10
	}
	if max > maxReadLog {
		max = maxReadLog
	}
	return io.ReadAll(io.LimitReader(f, int64(max)))
}

// RemoveLog drops a job's output file and stream index. It is used when a job is removed.
func (s *Store) RemoveLog(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id = CanonicalID(id)
	if !validID(id) {
		return fmt.Errorf("%w: invalid job id %q", ErrBadState, id)
	}
	// The file goes next, so a failed flush loses nothing.
	_ = s.closeLog(id)
	err := os.Remove(s.LogPath(id))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	if serr := os.Remove(s.StreamPath(id)); serr != nil && !errors.Is(serr, os.ErrNotExist) && err == nil {
		err = serr
	}
	return err
}

// A LogWriter appends one job's output.
type LogWriter struct {
	mu          sync.Mutex
	f           *os.File
	streams     *os.File
	streamsPath string
	n           atomic.Int64
}

// Write appends output.
func (w *LogWriter) Write(p []byte) (int, error) {
	return w.writeStream(streamTagStdout, p, false)
}

// N is how many bytes the file holds: those it held when opened, and those appended since.
func (w *LogWriter) N() int64 { return w.n.Load() }

// Sync flushes the file to stable storage.
func (w *LogWriter) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.f.Sync()
	if w.streams != nil {
		_ = w.streams.Sync()
	}
	return err
}

// Close syncs and closes the file.
func (w *LogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var err error
	if serr := w.f.Sync(); serr != nil {
		err = serr
	}
	if cerr := w.f.Close(); cerr != nil && err == nil {
		err = cerr
	}
	if w.streams != nil {
		_ = w.streams.Sync()
		_ = w.streams.Close()
		w.streams = nil
	}
	return err
}

// closeLog closes a job's cached log file and forgets it. The caller holds the lock.
func (s *Store) closeLog(id string) error {
	w, ok := s.logs[id]
	if !ok {
		return nil
	}
	delete(s.logs, id)
	return w.Close()
}

// LogWriter returns the append handle for a job's output file, creating it on
// first use.
func (s *Store) LogWriter(id string) (*LogWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logWriterLocked(id)
}

// logWriterLocked returns or opens a job's append handle. Caller holds s.mu for writing.
func (s *Store) logWriterLocked(id string) (*LogWriter, error) {
	if s.closed {
		return nil, errStoreClosed
	}
	id = CanonicalID(id)
	if !validID(id) {
		return nil, fmt.Errorf("%w: invalid job id %q", ErrBadState, id)
	}
	if w, ok := s.logs[id]; ok {
		return w, nil
	}
	f, err := os.OpenFile(s.LogPath(id), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	// A reopened file already holds output, and N counts it.
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	w := &LogWriter{f: f, streamsPath: s.StreamPath(id)}
	w.n.Store(info.Size())
	s.logs[id] = w
	return w, nil
}
