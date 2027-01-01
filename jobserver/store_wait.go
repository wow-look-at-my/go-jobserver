// Task wait spans, scheduler queue waits and task log appends.

package jobserver

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// OpenWait opens a wait in a task with only a reason, and returns its ID.
func (s *Store) OpenWait(id, reason string) (int, error) {
	return s.OpenWaitInfo(id, WaitInfo{Reason: reason})
}

// OpenWaitInfo opens a wait in a task and returns its ID.
func (s *Store) OpenWaitInfo(id string, info WaitInfo) (int, error) {
	w := TaskWait{Start: time.Now()}
	if err := info.apply(&w); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.liveJob(id)
	if err != nil {
		return 0, err
	}
	return s.openWaitLocked(j, w, nil)
}

// openWaitLocked adds w as a new wait of j, along with the changed waits. Caller holds s.mu.
func (s *Store) openWaitLocked(j *Job, w TaskWait, changed []TaskWait) (int, error) {
	// Each ID the task gave out is a held wait or a dropped one, so this ID is new.
	w.ID = len(j.Waits) + j.WaitsDropped + 1
	d := detailRec{Waits: append(changed, w)}
	if len(j.Waits) >= s.waitCap {
		old := oldestClosed(j.Waits, func(w TaskWait) int { return w.ID }, func(w TaskWait) bool { return w.End.IsZero() })
		if old == 0 {
			return 0, fmt.Errorf("%w: %s", ErrAllOpen, j.ID)
		}
		d.DropWaits = []int{old}
	}
	return w.ID, s.noteDetail(j, d)
}

// openWait returns the index of an open wait of j. Caller holds s.mu.
func openWait(j *Job, wait int) (int, error) {
	i := waitAt(j, wait)
	if i < 0 || !j.Waits[i].End.IsZero() {
		return -1, fmt.Errorf("%w: wait %d", ErrNoStep, wait)
	}
	return i, nil
}

// UpdateWait replaces what an open wait says. Its ID and its start stay.
func (s *Store) UpdateWait(id string, wait int, info WaitInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.liveJob(id)
	if err != nil {
		return err
	}
	i, err := openWait(j, wait)
	if err != nil {
		return err
	}
	w := j.Waits[i]
	if err := info.apply(&w); err != nil {
		return err
	}
	return s.noteDetail(j, detailRec{Waits: []TaskWait{w}})
}

// CloseWait ends an open wait.
func (s *Store) CloseWait(id string, wait int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.liveJob(id)
	if err != nil {
		return err
	}
	i, err := openWait(j, wait)
	if err != nil {
		return err
	}
	w := j.Waits[i]
	w.End = time.Now()
	return s.noteDetail(j, detailRec{Waits: []TaskWait{w}})
}

// queueReasonRefresh is the least time between writes of one open queue wait's reason.
const queueReasonRefresh = 30 * time.Second

// QueueWait records where a task waits for admission. The open queue wait goes on while the kind and the key stay.
// A new kind or key ends it and opens the next. A zero q ends it. A reason-only change is written at most once per
// queueReasonRefresh, so a long queue does not journal every waiter on each plan pass.
func (s *Store) QueueWait(id string, q QueueState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.liveJob(id)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(j.Waits, func(w TaskWait) bool { return w.Queue && w.End.IsZero() })
	now := s.now()
	var changed []TaskWait
	if i >= 0 {
		w := j.Waits[i]
		if q.Kind != "" && w.Kind == clip(q.Kind) && w.Key == clip(q.Key) {
			if w.Reason == clip(q.Reason) {
				return nil
			}
			if at, ok := s.reasonAt[j.ID]; ok && now.Sub(at) < queueReasonRefresh {
				return nil
			}
			s.reasonAt[j.ID] = now
			w.Reason = clip(q.Reason)
			return s.noteDetail(j, detailRec{Waits: []TaskWait{w}})
		}
		w.End = now
		changed = []TaskWait{w}
	}
	delete(s.reasonAt, j.ID)
	if q.Kind == "" {
		if changed == nil {
			return nil
		}
		return s.noteDetail(j, detailRec{Waits: changed})
	}
	w := TaskWait{Queue: true, Start: now}
	if err := (WaitInfo{Reason: q.Reason, Kind: q.Kind, Key: q.Key}).apply(&w); err != nil {
		return err
	}
	_, err = s.openWaitLocked(j, w, changed)
	if err == nil {
		s.reasonAt[j.ID] = now
	}
	return err
}

// AppendLog writes one line to a task's log.
func (s *Store) AppendLog(id, line string) error {
	s.mu.Lock()
	j, err := s.liveJob(id)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	w, err := s.logWriterLocked(j.ID)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if !strings.HasSuffix(line, "\n") {
		line += "\n"
	}
	_, err = w.Write([]byte(line))
	return err
}
