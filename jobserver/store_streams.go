// Per-stream (stdout/stderr) span index alongside logs/<id>.log.

package jobserver

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
)

// Stream names used in structured log responses.
const (
	StreamStdout = "stdout"
	StreamStderr = "stderr"
)

const (
	streamTagStdout byte = 'o'
	streamTagStderr byte = 'e'
	streamRecSize        = 5
)

// LogChunk is one contiguous run of bytes from either stdout or stderr.
type LogChunk struct {
	Stream string `json:"stream"`
	Text   string `json:"text"`
}

// LogChunksResult is a structured log slice with byte-offset cursors for incremental tailing.
type LogChunksResult struct {
	Chunks     []LogChunk `json:"chunks"`
	Offset     int64      `json:"offset"`
	NextOffset int64      `json:"next_offset"`
	TotalBytes int64      `json:"total_bytes"`
	HasStderr  bool       `json:"has_stderr"`
}

// StreamPath is the sidecar file that records stdout/stderr byte spans for one job's log.
func (s *Store) StreamPath(id string) string {
	return filepath.Join(s.dir, logsDirName, id+".streams")
}

// Stdout returns a writer that appends to the job's log and tags bytes as stdout.
func (w *LogWriter) Stdout() io.Writer { return streamTagWriter{w: w, tag: streamTagStdout} }

// Stderr returns a writer that appends to the job's log and tags bytes as stderr.
func (w *LogWriter) Stderr() io.Writer { return streamTagWriter{w: w, tag: streamTagStderr} }

type streamTagWriter struct {
	w   *LogWriter
	tag byte
}

func (s streamTagWriter) Write(p []byte) (int, error) {
	return s.w.writeStream(s.tag, p, true)
}

// writeStream appends p to the combined log file and, when stream tracking is active,
// records. A matching span in the sibling .streams file under w.mu so offsets stay
// aligned.
func (w *LogWriter) writeStream(tag byte, p []byte, ensureIndex bool) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	prior := w.n.Load()
	n, err := w.f.Write(p)
	if n > 0 {
		w.n.Add(int64(n))
		if ensureIndex && w.streams == nil && w.streamsPath != "" {
			if sf, serr := os.OpenFile(w.streamsPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); serr == nil {
				if info, ierr := sf.Stat(); ierr == nil && info.Size() == 0 && prior > 0 {
					writeStreamSpan(sf, streamTagStdout, prior)
				}
				w.streams = sf
			}
		}
		if w.streams != nil {
			writeStreamSpan(w.streams, tag, int64(n))
		}
	}
	return n, err
}

func writeStreamSpan(f *os.File, tag byte, length int64) {
	var rec [streamRecSize]byte
	rec[0] = tag
	for length > 0 {
		chunk := min(length, math.MaxUint32)
		binary.BigEndian.PutUint32(rec[1:], uint32(chunk))
		_, _ = f.Write(rec[:])
		length -= chunk
	}
}

// ReadLogChunks returns up to max raw bytes starting at offset split into stdout/stderr chunks.
// If stream is StreamStdout or StreamStderr, only matching chunks are returned while NextOffset
// still advances across the underlying raw log bytes.
func (s *Store) ReadLogChunks(id string, offset int64, maxBytes int, stream string) (LogChunksResult, error) {
	id = CanonicalID(id)
	if !validID(id) {
		return LogChunksResult{}, fmt.Errorf("%w: invalid job id %q", ErrBadState, id)
	}
	if offset < 0 {
		offset = 0
	}
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	if maxBytes > maxReadLog {
		maxBytes = maxReadLog
	}
	res := LogChunksResult{Chunks: []LogChunk{}, Offset: offset, NextOffset: offset}
	f, err := os.Open(s.LogPath(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return res, nil
		}
		return LogChunksResult{}, err
	}
	defer f.Close()
	if info, serr := f.Stat(); serr == nil {
		res.TotalBytes = info.Size()
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return LogChunksResult{}, err
		}
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)))
	if err != nil {
		return LogChunksResult{}, err
	}
	res.NextOffset = offset + int64(len(raw))
	if len(raw) == 0 {
		res.HasStderr = hasStderrStream(s.StreamPath(id))
		return res, nil
	}

	sf, serr := os.Open(s.StreamPath(id))
	if serr != nil {
		if errors.Is(serr, os.ErrNotExist) {
			if stream == "" || stream == "all" || stream == StreamStdout {
				res.Chunks = append(res.Chunks, LogChunk{Stream: StreamStdout, Text: string(raw)})
			}
			return res, nil
		}
		return LogChunksResult{}, serr
	}
	defer sf.Close()

	appendChunk := func(name string, b []byte) {
		if len(b) == 0 {
			return
		}
		if stream != "" && stream != "all" && stream != name {
			return
		}
		if n := len(res.Chunks); n > 0 && res.Chunks[n-1].Stream == name {
			res.Chunks[n-1].Text += string(b)
			return
		}
		res.Chunks = append(res.Chunks, LogChunk{Stream: name, Text: string(b)})
	}

	br := bufio.NewReader(sf)
	var rec [streamRecSize]byte
	var pos int64
	covered := offset
	end := res.NextOffset
	for {
		if _, err := io.ReadFull(br, rec[:]); err != nil {
			break
		}
		name := StreamStdout
		if rec[0] == streamTagStderr {
			name = StreamStderr
			res.HasStderr = true
		}
		span := int64(binary.BigEndian.Uint32(rec[1:]))
		spanStart, spanEnd := pos, pos+span
		pos = spanEnd
		if spanEnd <= offset || spanStart >= end {
			continue
		}
		lo := max(spanStart, offset)
		hi := min(spanEnd, end)
		appendChunk(name, raw[lo-offset:hi-offset])
		if hi > covered {
			covered = hi
		}
	}
	if covered < end {
		appendChunk(StreamStdout, raw[covered-offset:end-offset])
	}
	return res, nil
}

func hasStderrStream(path string) bool {
	sf, err := os.Open(path)
	if err != nil {
		return false
	}
	defer sf.Close()
	br := bufio.NewReader(sf)
	var rec [streamRecSize]byte
	for {
		if _, err := io.ReadFull(br, rec[:]); err != nil {
			return false
		}
		if rec[0] == streamTagStderr {
			return true
		}
	}
}

// LogChunks returns structured stdout/stderr chunks for a job's output starting at offset.
func (s *Server) LogChunks(id string, offset int64, maxBytes int, stream string) (LogChunksResult, error) {
	if _, err := mustJob(s.store, id); err != nil {
		return LogChunksResult{}, err
	}
	return s.store.ReadLogChunks(id, offset, maxBytes, stream)
}
