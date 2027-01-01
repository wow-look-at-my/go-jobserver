// Pause, Resume and Interrupt: the server controls that stop work.

package jobserver

import (
	"fmt"
	"sort"
	"time"
)

// Pause stops scheduling new jobs. Running jobs finish.
func (s *Server) Pause() error {
	if err := s.store.SetPaused(true); err != nil {
		return err
	}
	s.withdrawLeases()
	return nil
}

// Resume allows scheduling again.
func (s *Server) Resume() error {
	if err := s.store.SetPaused(false); err != nil {
		return err
	}
	s.Wake()
	return nil
}

// Paused reports whether scheduling is paused.
func (s *Server) Paused() bool { return s.store.Paused() }

// Interrupt stops one running job and returns once it has stopped, so the
// job's state is settled by the time the caller looks at it.
func (s *Server) Interrupt(id string) error {
	id = CanonicalID(id)
	s.mu.Lock()
	h, ok := s.running[id]
	s.mu.Unlock()
	if !ok {
		var inbox string
		var st State
		if !s.store.view(id, func(j *Job) { inbox, st = j.Inbox, j.State }) {
			return fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		if inbox != "" && !st.Terminal() {
			return s.cancel(id)
		}
		if st.Terminal() {
			return fmt.Errorf("%w: %s is %s", ErrBadState, id, st)
		}
		// Drop any pending admission request first, then re-check s.running in case dispatch won the race.
		s.defCore.forget(id)
		s.mu.Lock()
		h, ok = s.running[id]
		s.mu.Unlock()
		if !ok {
			done, err := s.store.finishIfState(id, func(cur State) bool {
				return !cur.Terminal() && cur != StateRunning
			}, StateCancelled, -1, "interrupted", nil, -1)
			if err != nil {
				return err
			}
			if done {
				s.Wake()
				return nil
			}
			s.mu.Lock()
			h, ok = s.running[id]
			s.mu.Unlock()
			if !ok {
				return nil
			}
		}
	}
	h.cancel()
	select {
	case <-h.done:
		return nil
	case <-time.After(interruptTimeout):
		return fmt.Errorf("go-jobserver: %s did not stop within %s", id, interruptTimeout)
	}
}

// InterruptAll cancels every running job.
func (s *Server) InterruptAll() int {
	s.mu.Lock()
	ids := make([]string, 0, len(s.running))
	for id := range s.running {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	handles := make([]*runHandle, 0, len(ids))
	for _, id := range ids {
		handles = append(handles, s.running[id])
	}
	s.mu.Unlock()
	for _, h := range handles {
		h.cancel()
	}
	deadline := time.NewTimer(interruptTimeout)
	defer deadline.Stop()
	for i, h := range handles {
		select {
		case <-h.done:
		case <-deadline.C:
			s.cfg.Logf("go-jobserver: interrupt %s: did not stop within %s", ids[i], interruptTimeout)
			return len(handles)
		}
	}
	return len(handles)
}
