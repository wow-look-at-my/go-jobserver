// The store holds the tasks: the open ones in memory, every one in the database.

package jobserver

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/wow-look-at-my/go-containers/set"
)

// logsDirName is the directory of the task logs under a server directory.
const logsDirName = "logs"

// Store is the durable half of the server: the task table and the log files. The database holds every task. Memory
// holds each task that has not ended, and each ended task that an open task depends on or that a caller waits on.
// There is one record per task in this process. Every accessor returns that record, and the store changes it in place
// under s.mu. Read its fields inside Read, except the fields Job names as fixed.
type Store struct {
	dir string
	db  *sql.DB

	mu sync.RWMutex
	// jobs holds the records memory keeps: see keep.
	jobs map[string]*Job
	// refs is the dependency list each open task counts in depRefs. depRefs counts the open tasks that depend on a task.
	refs    map[string][]string
	depRefs map[string]int
	// weak holds each record that memory let go, while a caller still holds it. weakMu guards it.
	weakMu sync.Mutex
	weak   map[string]weak.Pointer[Job]
	paused bool
	limits SchedulerOverrides
	logs   map[string]*LogWriter
	closed bool
	// watch is closed and replaced on every change.
	watch chan struct{}
	// idx holds the open tasks of each inbox.
	idx inboxIndex
	// waiters counts the callers that block on each task, so a prune keeps it.
	waiters map[string]int
	// seq counts the changes. It goes on from the highest seq in the database. epoch names this open.
	seq   uint64
	epoch string
	// prunes counts the prunes that dropped a task.
	prunes uint64
	// visits counts the tasks an index read looked at.
	visits atomic.Int64
	// stepCap and waitCap bound the steps and the waits of one task.
	stepCap, waitCap int
	// reasonAt is when QueueWait last wrote the reason of each task's open queue wait.
	reasonAt map[string]time.Time
	// now is the store's clock. A test replaces it.
	now func() time.Time
	// logf receives the errors of reads that have no error result.
	logf func(format string, args ...any)
}

// OpenStore opens (or creates) the server directory and its database. A journal file of an older release moves into
// the database once.
func OpenStore(dir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dir, logsDirName), 0o755); err != nil {
		return nil, err
	}
	db, err := openDB(dir)
	if err != nil {
		return nil, err
	}
	s := &Store{
		dir:      dir,
		db:       db,
		jobs:     map[string]*Job{},
		refs:     map[string][]string{},
		depRefs:  map[string]int{},
		weak:     map[string]weak.Pointer[Job]{},
		logs:     map[string]*LogWriter{},
		watch:    make(chan struct{}),
		idx:      newInboxIndex(),
		waiters:  map[string]int{},
		stepCap:  maxTaskSteps,
		waitCap:  maxTaskWaits,
		epoch:    NewID(func(string) bool { return false }),
		reasonAt: map[string]time.Time{},
		now:      time.Now,
		logf:     log.Printf,
	}
	// A compaction of an older release that did not reach its rename leaves this file. The journal holds everything.
	if err := os.Remove(filepath.Join(dir, journalName+".compact")); err != nil && !errors.Is(err, os.ErrNotExist) {
		db.Close()
		return nil, err
	}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("jobserver: move the journal into the database: %w", err)
	}
	if err := s.load(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// SetLogf sets where the store reports the errors of reads that have no error result. The default is the log package.
func (s *Store) SetLogf(logf func(format string, args ...any)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logf = logf
}

// load reads the open tasks and the paused flag, and settles each open task's log.
func (s *Store) load() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var paused string
	err := s.db.QueryRow(`SELECT value FROM meta WHERE key = 'paused'`).Scan(&paused)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	s.paused = paused == "true"
	if err := s.loadLimitsLocked(); err != nil {
		return err
	}
	var seq sql.NullInt64
	if err := s.db.QueryRow(`SELECT MAX(seq) FROM tasks`).Scan(&seq); err != nil {
		return err
	}
	s.seq = uint64(seq.Int64)
	open, err := s.loadWhere("t.ended IS NULL", "t.n")
	if err != nil {
		return err
	}
	for _, j := range open {
		s.jobs[j.ID] = j
		s.idx.put(j)
	}
	for _, j := range open {
		if err := s.retain(j); err != nil {
			return err
		}
	}
	if err := s.recoverLogs(open); err != nil {
		return err
	}
	return s.cutEndedLogs()
}

// cutEndedLogs cuts the log of each ended task back to the size the database recorded. A crash, or a write after the
// end, can leave more bytes in the file.
func (s *Store) cutEndedLogs() error {
	rows, err := s.db.Query(`SELECT id, json_extract(data, '$.log_bytes') FROM tasks WHERE ended IS NOT NULL`)
	if err != nil {
		return err
	}
	sizes := map[string]int64{}
	for rows.Next() {
		var id string
		var n sql.NullInt64
		if err := rows.Scan(&id, &n); err != nil {
			rows.Close()
			return err
		}
		if n.Int64 > 0 {
			sizes[id] = n.Int64
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for id, n := range sizes {
		info, err := os.Stat(s.LogPath(id))
		switch {
		case err == nil && info.Size() > n:
			if err := os.Truncate(s.LogPath(id), n); err != nil {
				return err
			}
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return err
		}
	}
	return nil
}

// Dir is the server directory.
func (s *Store) Dir() string { return s.dir }

// LogPath is the file holding one job's output.
func (s *Store) LogPath(id string) string { return filepath.Join(s.dir, logsDirName, id+".log") }

// recoverLogs settles each open task's log against what the database recorded. It fails a task of the default inbox
// that was running when the process died. Caller holds s.mu for writing.
func (s *Store) recoverLogs(open []*Job) error {
	for _, j := range open {
		info, err := os.Stat(s.LogPath(j.ID))
		switch {
		case err == nil && j.LogBytes > 0 && info.Size() > j.LogBytes:
			// A crash left bytes the database never recorded.
			if err := os.Truncate(s.LogPath(j.ID), j.LogBytes); err != nil {
				return err
			}
		case err == nil:
			j.LogBytes = info.Size()
		case errors.Is(err, os.ErrNotExist):
		default:
			return err
		}
		// A named inbox decides about its running tasks when it opens again.
		if j.State == StateRunning && j.Inbox == "" {
			j.State = StateFailed
			j.Error = "interrupted by daemon restart"
			j.Finished = time.Now()
			d := closeOpen(j, j.Finished)
			if err := s.save(j, &d); err != nil {
				return err
			}
		}
	}
	return nil
}

var errStoreClosed = errors.New("jobserver: store is closed")

// save records a change of j: the change count, the index, the database row, the cache and what memory keeps.
// d is the detail change the row does not hold, or nil. Caller holds s.mu for writing.
func (s *Store) save(j *Job, d *detailRec) error {
	if s.closed || s.db == nil {
		return errStoreClosed
	}
	prevSeq := j.Seq
	nextSeq := s.seq + 1
	j.Seq = nextSeq
	err := s.inTx(func(tx *sql.Tx) error {
		if err := updateTask(tx, j); err != nil {
			return err
		}
		if err := writeDetail(tx, j.ID, d); err != nil {
			return err
		}
		return remember(tx, j)
	})
	if err != nil {
		j.Seq = prevSeq
		return err
	}
	s.seq = nextSeq
	s.idx.put(j)
	err = s.retain(j)
	s.bump()
	return err
}

// rec returns the record of a task for mutation, or ErrNotFound. Caller holds s.mu.
func (s *Store) rec(id string) (*Job, error) {
	if s.closed || s.db == nil {
		return nil, errStoreClosed
	}
	id = CanonicalID(id)
	j, err := s.lookup(id)
	if err != nil {
		return nil, err
	}
	if j == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return j, nil
}

// Close stops the store and closes every open log file and the database.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	for id, w := range s.logs {
		if werr := w.Close(); err == nil {
			err = werr
		}
		delete(s.logs, id)
	}
	if s.db != nil {
		if derr := s.db.Close(); err == nil {
			err = derr
		}
		s.db = nil
	}
	return err
}

// Paused reports whether scheduling is paused.
func (s *Store) Paused() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.paused
}

// SetPaused records the paused flag.
func (s *Store) SetPaused(paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errStoreClosed
	}
	if s.paused == paused {
		return nil
	}
	err := s.inTx(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT OR REPLACE INTO meta (key, value) VALUES ('paused', ?)`, strconv.FormatBool(paused))
		return err
	})
	if err != nil {
		return err
	}
	s.paused = paused
	s.bump()
	return nil
}

// Create adds a job. An empty Spec.ID gets a generated one, and the returned job is the stored record.
func (s *Store) Create(spec *Spec) (*Job, error) { return s.create(spec, nil) }

// create adds a job, with the task fields meta carries. A task in a named inbox needs no command.
func (s *Store) create(spec *Spec, meta *taskMeta) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createLocked(spec, meta)
}

// createLocked adds a job while s.mu is held for writing.
func (s *Store) createLocked(spec *Spec, meta *taskMeta) (*Job, error) {
	if s.closed || s.db == nil {
		return nil, errStoreClosed
	}
	if len(spec.Command) == 0 && (meta == nil || meta.Inbox == "") {
		return nil, ErrNoCommand
	}
	id := CanonicalID(spec.ID)
	if id == "" {
		id = NewID(func(candidate string) bool {
			j, _ := s.lookup(candidate)
			return j != nil
		})
	} else {
		if !validID(id) {
			return nil, fmt.Errorf("%w: invalid job id %q", ErrBadState, spec.ID)
		}
		if j, err := s.lookup(id); err != nil {
			return nil, err
		} else if j != nil {
			return nil, fmt.Errorf("%w: %s", ErrDuplicate, id)
		}
	}
	deps := ValidDeps(spec.Deps)
	for _, d := range deps {
		if dep, err := s.lookup(d); err != nil {
			return nil, err
		} else if dep == nil {
			return nil, fmt.Errorf("%w: %s", ErrMissingDep, d)
		}
	}
	if err := s.checkCycle(id, deps); err != nil {
		return nil, err
	}
	state := StateActive
	if spec.Draft {
		state = StateDraft
	}
	j := &Job{
		ID:      id,
		Name:    spec.Name,
		Command: append([]string(nil), spec.Command...),
		Deps:    deps,
		Inputs:  append([]string(nil), spec.Inputs...),
		Outputs: append([]string(nil), spec.Outputs...),
		Env:     append([]string(nil), spec.Env...),
		Dir:     spec.Dir,
		Key:     spec.Key,
		Force:   spec.Force,
		State:   state,
		Created: time.Now(),
		Policy:  spec.Policy.normalize(),
	}
	if meta != nil {
		if len(meta.Spec) > 0 && !json.Valid(meta.Spec) {
			return nil, fmt.Errorf("jobserver: task %s: the spec is not valid JSON", id)
		}
		meta.applyTo(j)
	}
	j.Monitor = monitorOf(j)
	nextSeq := s.seq + 1
	j.Seq = nextSeq
	if err := s.inTx(func(tx *sql.Tx) error { return insertTask(tx, j) }); err != nil {
		return nil, err
	}
	s.seq = nextSeq
	s.idx.put(j)
	err := s.retain(j)
	s.bump()
	if err != nil {
		return nil, err
	}
	return j, nil
}

// checkCycle rejects a dependency set that would close a loop through deps. Caller holds s.mu.
func (s *Store) checkCycle(id string, deps []string) error {
	// Walk from each new dependency; reaching id means a loop.
	seen := set.New[string]()
	var walk func(cur string) (bool, error)
	walk = func(cur string) (bool, error) {
		if cur == id {
			return true, nil
		}
		if seen.Contains(cur) {
			return false, nil
		}
		seen.Add(cur)
		j, err := s.lookup(cur)
		if err != nil || j == nil {
			return false, err
		}
		for _, d := range j.Deps {
			if loop, err := walk(d); loop || err != nil {
				return loop, err
			}
		}
		return false, nil
	}
	for _, d := range deps {
		loop, err := walk(d)
		if err != nil {
			return err
		}
		if loop {
			return fmt.Errorf("%w: %s -> ... -> %s", ErrCycle, id, d)
		}
	}
	return nil
}

// An IdentityIndex maps a dedup identity to a job that finished with it.
type IdentityIndex map[string]string

// IdentityIndex builds the lookup of cache hits: identity to the most recent job that produced it and succeeded.
// It reads the whole cache. The scheduler reads one entry at a time instead.
func (s *Store) IdentityIndex() IdentityIndex {
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx := IdentityIndex{}
	if s.db == nil {
		return idx
	}
	rows, err := s.db.Query(`SELECT identity, id FROM cache`)
	if err != nil {
		s.readErr("the dedup cache", err)
		return idx
	}
	defer rows.Close()
	for rows.Next() {
		var identity, id string
		if err := rows.Scan(&identity, &id); err != nil {
			s.readErr("the dedup cache", err)
			return idx
		}
		idx[identity] = id
	}
	return idx
}

// SortedJobs orders jobs by creation time, breaking ties on ID.
func SortedJobs(jobs []*Job) []*Job {
	out := append([]*Job(nil), jobs...)
	sort.SliceStable(out, func(i, k int) bool {
		if out[i].Created.Equal(out[k].Created) {
			return out[i].ID < out[k].ID
		}
		return out[i].Created.Before(out[k].Created)
	})
	return out
}
