// taskMeta is the part of a task the job record has no field for. The journal keeps it as JSON.

package jobserver

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"
)

// taskMeta is the part of a task the job record has no field for. The journal keeps it as JSON.
type taskMeta struct {
	Inbox       string          `json:"inbox,omitempty"`
	Trigger     string          `json:"trigger,omitempty"`
	Description string          `json:"description,omitempty"`
	Timeout     time.Duration   `json:"timeout,omitempty"`
	Priority    map[string]int  `json:"priority,omitempty"`
	Spec        json.RawMessage `json:"spec,omitempty"`
}

func (m taskMeta) applyTo(j *Job) {
	j.Inbox, j.Trigger, j.Description, j.Timeout = m.Inbox, m.Trigger, m.Description, m.Timeout
	j.Priority = maps.Clone(m.Priority)
	j.Spec = slices.Clone(m.Spec)
}

// createOrReuse atomically reuses an unfinished task matching spec.Key (when set and !Force) or creates a new one.
func (s *Store) createOrReuse(spec *Spec, meta *taskMeta) (*Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil, false, errStoreClosed
	}
	if spec.Key != "" && !spec.Force {
		inbox := inboxKey(DefaultInboxName)
		if meta != nil && meta.Inbox != "" {
			inbox = inboxKey(meta.Inbox)
		}
		var match *Job
		for id := range each(s.idx.live[inbox]) {
			j := s.jobs[id]
			if j == nil || j.Key != spec.Key {
				continue
			}
			if match == nil || j.Created.Before(match.Created) || (j.Created.Equal(match.Created) && j.ID < match.ID) {
				match = j
			}
		}
		if match != nil {
			return match, true, nil
		}
	}
	j, err := s.createLocked(spec, meta)
	return j, false, err
}

// liveRecord returns the record of a task, or nil. Read its fields only inside Read, because the store changes it under s.mu.
func (s *Store) liveRecord(id string) *Job {
	j, _ := s.Job(id)
	return j
}

// readRecord runs fn on a record under the read lock. A pruned record still reads.
func (s *Store) readRecord(rec *Job, fn func(j *Job)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fn(rec)
}

// setErr keeps the error a task failed with on its record.
func (s *Store) setErr(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.held(CanonicalID(id)); j != nil {
		j.err = err
	}
}

// setMonitorStatus records what a running monitor's checks found. Nil clears it. The database does not keep it.
func (s *Store) setMonitorStatus(id string, st *MonitorStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.held(CanonicalID(id)); j != nil {
		j.MonitorStatus = st
	}
}

// bump wakes everything that waits on a change. Caller holds s.mu.
func (s *Store) bump() {
	close(s.watch)
	s.watch = make(chan struct{})
}

// Changed returns a channel that closes at the next change.
func (s *Store) Changed() <-chan struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.watch
}

// SetResult records a task's result.
func (s *Store) SetResult(id string, result json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if len(result) > 0 && !json.Valid(result) {
		return fmt.Errorf("jobserver: task %s: the result is not valid JSON", j.ID)
	}
	prevResult, prevSeq := j.Result, j.Seq
	j.Result = append(json.RawMessage(nil), result...)
	nextSeq := s.seq + 1
	j.Seq = nextSeq
	err = s.inTx(func(tx *sql.Tx) error {
		if err := writeResult(tx, j.ID, j.Result); err != nil {
			return err
		}
		if err := updateTask(tx, j); err != nil {
			return err
		}
		return remember(tx, j)
	})
	if err != nil {
		j.Result, j.Seq = prevResult, prevSeq
		return err
	}
	s.seq = nextSeq
	s.idx.put(j)
	err = s.retain(j)
	s.bump()
	return err
}

func writeResult(tx execer, id string, result json.RawMessage) error {
	if len(result) == 0 {
		_, err := tx.Exec(`DELETE FROM task_results WHERE id = ?`, id)
		return err
	}
	_, err := tx.Exec(`INSERT OR REPLACE INTO task_results (id, result) VALUES (?, ?)`, id, []byte(result))
	return err
}

// finishTask records a task's result and terminal state in one transaction if the task has not ended.
func (s *Store) finishTask(id string, result json.RawMessage, st State, exitCode int, msg string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil || j.State.Terminal() {
		return false, err
	}
	if len(result) > 0 && !json.Valid(result) {
		return false, fmt.Errorf("jobserver: task %s: the result is not valid JSON", j.ID)
	}
	if len(result) > 0 {
		j.Result = append(json.RawMessage(nil), result...)
	}
	j.State = st
	j.ExitCode = exitCode
	j.Finished = s.now()
	j.Error = msg
	j.LogBytes = s.logBytesLocked(j.ID)
	j.MonitorStatus = nil
	delete(s.reasonAt, j.ID)
	d := closeOpen(j, j.Finished)
	prevSeq := j.Seq
	nextSeq := s.seq + 1
	j.Seq = nextSeq
	err = s.inTx(func(tx *sql.Tx) error {
		if len(result) > 0 {
			if err := writeResult(tx, j.ID, j.Result); err != nil {
				return err
			}
		}
		if err := updateTask(tx, j); err != nil {
			return err
		}
		if err := writeDetail(tx, j.ID, &d); err != nil {
			return err
		}
		return remember(tx, j)
	})
	if err != nil {
		j.Seq = prevSeq
		return false, err
	}
	s.seq = nextSeq
	s.idx.put(j)
	err = s.retain(j)
	s.bump()
	if cerr := s.closeLog(j.ID); err == nil {
		err = cerr
	}
	return true, err
}

// startTaken starts a task that a consumer took. Only memory holds the handle, because a restart ends every consumer.
// The journal holds the consumer's name.
func (s *Store) startTaken(id, consumer, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if j.State != StateActive || !s.depsSatisfiedLocked(j) {
		return fmt.Errorf("%w: %s is %s", ErrBadState, j.ID, j.State)
	}
	j.ConsumerName = name
	j.Consumer = consumer
	return s.startLocked(j)
}

// requeue puts a running or blocked task back to active. It ends the open steps and waits of the run that stopped.
func (s *Store) requeue(id, msg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	var d *detailRec
	if j.openWaits > 0 || hasOpenStep(j) {
		ended := closeOpen(j, s.now())
		d = &ended
	}
	j.State = StateActive
	j.Error = msg
	return s.save(j, d)
}
