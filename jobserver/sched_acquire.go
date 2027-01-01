// Lease acquisition, release and live policy updates on a Scheduler.

package jobserver

import (
	"context"
	"fmt"
	"slices"
)

// Acquire queues a lease and blocks until the scheduler grants it, ctx ends,
// or the lease cannot be granted at all.
func (s *Scheduler) Acquire(ctx context.Context, req LeaseRequest, onQueue func(QueueState)) (*Lease, error) {
	return s.acquire(ctx, req, nil, onQueue)
}

// acquire is Acquire with the lease's place in the order. A nil order reads it from req.Priority.
func (s *Scheduler) acquire(ctx context.Context, req LeaseRequest, order *leaseOrder, onQueue func(QueueState)) (*Lease, error) {
	l, err := s.enqueue(req, order, onQueue)
	if err != nil {
		return nil, err
	}
	return s.wait(ctx, l)
}

// wait blocks until the scheduler grants an enqueued lease, or ctx ends. A lease that ctx ends leaves the queue.
func (s *Scheduler) wait(ctx context.Context, l *Lease) (*Lease, error) {
	// A lease the first plan granted is kept even when ctx is already done.
	select {
	case <-l.ready:
		if l.err != nil {
			return nil, l.err
		}
		return l, nil
	default:
	}
	select {
	case <-l.ready:
		if l.err != nil {
			return nil, l.err
		}
		return l, nil
	case <-ctx.Done():
		s.mu.Lock()
		select {
		case <-l.ready:
			s.mu.Unlock()
			if l.err == nil {
				// Granted in the same instant the wait ended: give the slot straight back.
				l.Release()
			}
		default:
			s.waiting = slices.DeleteFunc(s.waiting, func(c *Lease) bool { return c == l })
			s.planLocked()
			s.mu.Unlock()
		}
		return nil, ctx.Err()
	}
}

// TryAcquire grants a lease only if the plan grants it now. It never queues or
// shifts existing waiters.
func (s *Scheduler) TryAcquire(req LeaseRequest) (*Lease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, ErrSchedulerClosed
	}
	if req.Monitor {
		req.Policy, req.Group, req.Limits = s.monitorPolicy(), "", Limits{}
	}
	if req.Group != "" {
		if _, ok := s.groups[req.Group]; !ok {
			return nil, false, fmt.Errorf("%w: %q", ErrUnknownGroup, req.Group)
		}
	}
	if err := s.checkDuplicateLocked(req.ID); err != nil {
		return nil, false, err
	}
	p, err := s.priority.priorityOf(req.Priority)
	if err != nil {
		return nil, false, err
	}
	req.Policy = req.Policy.normalize().clone()
	cost, byDefault := s.priceLocked(req)
	if _, ok := s.fitLocked(s.planStateLocked(), req, cost); !ok {
		return nil, false, nil
	}
	now := s.now()
	s.seq++
	l := newLease(s, req, s.seq, now.UTC(), nil)
	l.order = leaseOrder{keys: s.priority.keys, prio: p}
	l.cost, l.byDefault = cost, byDefault
	l.started = now
	s.holding = append(s.holding, l)
	s.admitBatch(l.req.Batch, now)
	close(l.ready)
	s.planLocked()
	return l, true, nil
}

func (s *Scheduler) checkDuplicateLocked(id string) error {
	if id == "" {
		return nil
	}
	for _, l := range s.holding {
		if l.req.ID == id {
			return fmt.Errorf("%w: %s", ErrDuplicateLease, id)
		}
	}
	for _, l := range s.waiting {
		if l.req.ID == id {
			return fmt.Errorf("%w: %s", ErrDuplicateLease, id)
		}
	}
	return nil
}

// enqueue adds a lease to the queue and plans once.
func (s *Scheduler) enqueue(req LeaseRequest, order *leaseOrder, onQueue func(QueueState)) (*Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrSchedulerClosed
	}
	if req.Monitor {
		// A monitor runs under the monitor policy and counts against nothing, whatever it asked for.
		req.Policy, req.Group, req.Limits = s.monitorPolicy(), "", Limits{}
	}
	if req.Group != "" {
		if _, ok := s.groups[req.Group]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownGroup, req.Group)
		}
	}
	if err := s.checkDuplicateLocked(req.ID); err != nil {
		return nil, err
	}
	if order == nil {
		p, err := s.priority.priorityOf(req.Priority)
		if err != nil {
			return nil, err
		}
		order = &leaseOrder{keys: s.priority.keys, prio: p}
	}
	s.seq++
	l := newLease(s, req, s.seq, s.now().UTC(), onQueue)
	l.order = *order
	l.cost, l.byDefault = s.priceLocked(l.req)
	s.waiting = append(s.waiting, l)
	s.planLocked()
	return l, nil
}

// costOf is what a lease is expected to use, acquiring s.mu.
func (s *Scheduler) costOf(req LeaseRequest) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	cost, _ := s.priceLocked(req)
	return cost
}

// priceLocked is what a lease is expected to use. What it declared, then what its
// class measured, then what each fallback class measured, then the default.
// byDefault is true when the default priced it. Caller holds s.mu.
func (s *Scheduler) priceLocked(req LeaseRequest) (cost float64, byDefault bool) {
	if req.Policy.Cost > 0 {
		return req.Policy.Cost, false
	}
	for _, class := range req.classes() {
		if c, ok := s.classes.cost(class); ok {
			return c, false
		}
	}
	return s.defaultCostLocked(), true
}

// classes is the lease's class, then its fallbacks.
func (r LeaseRequest) classes() []string {
	return append([]string{r.Class}, r.Fallback...)
}

// release removes a holder and plans again.
func (s *Scheduler) release(l *Lease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := slices.Index(s.holding, l); i >= 0 {
		s.holding = slices.Delete(s.holding, i, i+1)
		s.endBatch(l.req.Batch, s.now())
	}
	s.planLocked()
}

// holders returns the leases holding a slot now.
func (s *Scheduler) holders() []*Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*Lease(nil), s.holding...)
}

// SetPolicy replaces the policy of a live lease, so the governor applies the
// new one from its next sample. It reports whether the lease was found.
func (s *Scheduler) SetPolicy(id string, policy JobPolicy) bool {
	if id == "" {
		return false
	}
	policy = policy.normalize()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, group := range [][]*Lease{s.holding, s.waiting} {
		for _, l := range group {
			if l.req.ID != id {
				continue
			}
			l.mu.Lock()
			l.req.Policy = policy.clone()
			next, byDefault := s.priceLocked(l.req)
			changed := next != l.cost
			l.cost = next
			l.byDefault = byDefault
			l.mu.Unlock()
			if changed {
				s.planLocked()
			}
			return true
		}
	}
	return false
}
