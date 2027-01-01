// Server dispatch: scheduling passes, cache reuse and running default command tasks.

package jobserver

import (
	"context"
	"fmt"
)

// tick is one scheduling decision.
func (s *Server) tick() {
	if s.store.Paused() {
		return
	}
	blocked, ready, byID := s.store.schedule()
	changed := false
	for _, id := range blocked {
		var (
			st      State
			trigger string
		)
		if !s.store.view(id, func(j *Job) { st, trigger = j.State, j.Trigger }) || st != StateActive {
			continue
		}
		target, code, msg := StateBlocked, 0, "a dependency failed"
		if trigger != "" {
			target, code, msg = StateCancelled, -1, msgNeverFires
		}
		done, err := s.store.finishIfState(id, func(cur State) bool { return cur == StateActive }, target, code, msg, nil, -1)
		if err != nil {
			s.cfg.Logf("go-jobserver: block %s: %v", id, err)
			continue
		}
		if done {
			changed = true
		}
	}
	// A blocked task ends, and that can fire a dependant's "ended" trigger.
	if changed {
		_, ready, byID = s.store.schedule()
	}
	for _, id := range ready {
		j, ok := s.store.Job(id)
		if !ok {
			continue
		}
		if j.Inbox != "" {
			s.offerInbox(j)
			continue
		}
		if s.defCore.pending(j.ID) {
			continue
		}
		identity := s.identityOf(j, byID)
		if identity != "" {
			if err := s.store.SetIdentity(id, identity, ""); err != nil {
				s.cfg.Logf("go-jobserver: identity %s: %v", id, err)
			}
			if !j.Force && s.reuse(j, identity) {
				continue
			}
		}
		s.defCore.offer(j)
	}
	s.signalTakers()
}

// leaseFor is what the scheduler admits a job as. The job's own cost comes
// first: what it declared, then what its last attempt measured. Caller holds the store's read lock.
func (s *Server) leaseFor(j *Job) LeaseRequest {
	policy := j.Policy.clone()
	policy.Cost = j.ExpectedCost(0)
	return LeaseRequest{ID: j.ID, Class: j.Name, Policy: policy}
}

// identityOf computes a job's dedup identity, hashing its declared inputs. The inputs and the directory are fixed, so
// it hashes them outside the store lock.
func (s *Server) identityOf(j *Job, byID map[string]*Job) string {
	inputs := hashInputs(j.Dir, j.Inputs)
	var identity string
	s.store.Read(func() {
		identity = JobIdentity(&Job{Key: j.Key, Command: j.Command, Dir: j.Dir, Env: j.Env, Outputs: j.Outputs,
			Inputs: inputs, Deps: j.Deps}, byID)
	})
	return identity
}

// reuse records that a job's work was already done by another, from the dedup cache. The source task can be pruned.
// It reports false when the cache names no other task, so the job runs.
func (s *Server) reuse(j *Job, identity string) bool {
	src, ok, err := s.store.cacheEntry(identity)
	if err != nil {
		s.cfg.Logf("go-jobserver: ERROR: cache %s: read the cache entry: %v. The task runs.", j.ID, err)
		return false
	}
	if !ok || src.ID == j.ID {
		return false
	}
	done, err := s.store.finishCached(j.ID, identity, src.ID, src.Artifacts)
	if err != nil {
		s.cfg.Logf("go-jobserver: cache %s: %v", j.ID, err)
		return false
	}
	if !done {
		return true
	}
	s.Wake()
	return true
}

// dispatch starts one job's run in the background under the lease the
// scheduler granted it.
func (s *Server) dispatch(id string, l *Lease) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		l.Release()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &runHandle{cancel: cancel, done: make(chan struct{}), lease: l}
	s.running[id] = h
	s.mu.Unlock()

	j, ok := s.store.Job(id)
	if !ok {
		s.finishRun(id)
		l.Release()
		cancel()
		close(h.done)
		return
	}
	started, err := s.store.startIfActive(id)
	if err != nil || !started {
		if err != nil {
			s.cfg.Logf("go-jobserver: start %s: %v", id, err)
		}
		s.finishRun(id)
		l.Release()
		cancel()
		close(h.done)
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(h.done)
		defer func() {
			// runOnce settles the lease before it records the outcome. This covers a run that never got that far.
			l.Release()
			s.finishRun(id)
			cancel()
			s.Wake()
		}()
		// A revoked lease ends the run, and the job records why.
		go func() {
			select {
			case <-l.Revoked():
				s.mu.Lock()
				h.revoked = l.RevokeReason()
				s.mu.Unlock()
				cancel()
			case <-ctx.Done():
			}
		}()
		s.runOnce(ctx, j, h, func(pid int) {
			s.mu.Lock()
			h.pid = pid
			s.mu.Unlock()
			l.AttachProcess(pid)
		})
	}()
}

// settle records what a job's process tree used and gives its slot back.
// Release also gives the job's processes their normal scheduling back.
func (s *Server) settle(id string, l *Lease) {
	measured, used := l.Measured(), l.CPUSeconds()
	l.Release()
	if !measured {
		return
	}
	if err := s.store.FinishCPU(id, used); err != nil {
		s.cfg.Logf("go-jobserver: cpu %s: %v", id, err)
	}
}

// finishRun forgets a job's cancellation handle.
func (s *Server) finishRun(id string) {
	s.mu.Lock()
	delete(s.running, id)
	s.mu.Unlock()
}

// runOnce runs a job and records everything that happened.
func (s *Server) runOnce(ctx context.Context, j *Job, h *runHandle, started func(pid int)) {
	w, err := s.store.LogWriter(j.ID)
	if err != nil {
		s.finish(j.ID, StateFailed, -1, err.Error(), nil, 0)
		return
	}
	parent := ctx
	var stop context.CancelFunc
	if j.Timeout > 0 {
		ctx, stop = context.WithTimeout(ctx, j.Timeout)
	}
	code, runErr := s.runner.Run(ctx, j, w, started)
	timedOut := parent.Err() == nil && ctx.Err() != nil
	canceled := ctx.Err() != nil
	if stop != nil {
		stop()
	}
	if err := w.Sync(); err != nil {
		s.cfg.Logf("go-jobserver: sync log %s: %v", j.ID, err)
	}
	n := w.N()
	// Record what the job's tree consumed, and give its processes their normal scheduling back, before the outcome is recorded.
	s.settle(j.ID, h.lease)
	s.mu.Lock()
	revoked := h.revoked
	s.mu.Unlock()
	if revoked == "" {
		revoked = h.lease.RevokeReason()
	}
	switch {
	case revoked != "":
		s.finish(j.ID, StateFailed, -1, "revoked by the scheduler: "+revoked, nil, n)
	case timedOut:
		s.finish(j.ID, StateFailed, -1, msgTimedOut, nil, n)
	case canceled:
		s.finish(j.ID, StateCancelled, -1, "interrupted", nil, n)
	case runErr != nil:
		s.finish(j.ID, StateFailed, -1, runErr.Error(), nil, n)
	case code != 0:
		s.finish(j.ID, StateFailed, code, fmt.Sprintf("exit status %d", code), nil, n)
	default:
		artifacts, aerr := hashArtifacts(j)
		if aerr != nil {
			s.finish(j.ID, StateFailed, -1, aerr.Error(), nil, n)
			return
		}
		s.finish(j.ID, StateCompleted, 0, "", artifacts, n)
	}
}

// finish records a run's outcome if the task has not already ended.
func (s *Server) finish(id string, st State, code int, msg string, artifacts []Artifact, logBytes int64) {
	if _, err := s.store.finishIfState(id, func(cur State) bool { return !cur.Terminal() }, st, code, msg, artifacts, logBytes); err != nil {
		s.cfg.Logf("go-jobserver: finish %s: %v", id, err)
	}
}
