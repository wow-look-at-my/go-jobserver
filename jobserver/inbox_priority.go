// Changing the priority of a task before it is admitted.

package jobserver

import (
	"fmt"

	"github.com/wow-look-at-my/go-jobserver/priority"
)

// SetPriority replaces the priority of a task that is not admitted yet. A
// task that waits for admission goes back in line at its new place.
func (ib *Inbox[T, R]) SetPriority(t *Task, p priority.MultiPriority) error {
	return ib.b.setPriority(t.ID, ib.keys.Values(p))
}

// setPriority writes the new values and moves the task's waiting lease to its new place.
func (c *inboxCore) setPriority(id string, values map[string]int) error {
	prio, err := c.keys.FromValues(values)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var inbox string
	var st State
	if !c.s.store.view(id, func(j *Job) { id, inbox, st = j.ID, j.Inbox, j.State }) {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if inbox != c.name && !(c.isDefault && inbox == "") {
		return fmt.Errorf("%w: task %s is not in inbox %s", ErrNotFound, id, c.name)
	}
	if st.Terminal() || st == StateRunning || c.admitted[id] != nil || c.out[id] != nil {
		return fmt.Errorf("%w: task %s is %s and was admitted already", ErrBadState, id, st)
	}
	if err := c.s.store.SetPriority(id, values); err != nil {
		return err
	}
	wasHeld := c.held[id]
	delete(c.held, id)
	if c.run == nil && !c.isDefault {
		c.signal()
	}
	e, ok := c.leasing[id]
	if !ok {
		if wasHeld {
			c.s.Wake()
		}
		return nil
	}
	e.g.prio = prio
	if c.s.sched.reorder(id, prio) {
		return nil
	}
	// The lease is not in the queue yet, so its order is still the one. Offer the task again.
	delete(c.leasing, id)
	e.cancel()
	c.s.Wake()
	return nil
}

// reorder gives a waiting lease a new priority and plans again. It is false when no lease with the ID waits.
func (s *Scheduler) reorder(id string, p priority.MultiPriority) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.waiting {
		if l.req.ID == id {
			l.order.prio = p
			s.planLocked()
			return true
		}
	}
	return false
}

// SetPriority replaces the priority values of a task that has not ended.
func (s *Store) SetPriority(id string, values map[string]int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.liveJob(id)
	if err != nil {
		return err
	}
	if values == nil {
		values = map[string]int{}
	}
	return s.noteDetail(j, detailRec{Priority: &values})
}

func (b localNamed) setPriority(id string, values map[string]int) error {
	return b.c.setPriority(id, values)
}

func (b localDefault) setPriority(id string, values map[string]int) error {
	return b.defCore.setPriority(id, values)
}

func (b clientInbox) setPriority(id string, values map[string]int) error {
	_, err := b.call(Request{Op: OpInboxPriority, ID: id, TaskRequest: TaskRequest{Priority: values}})
	return err
}
