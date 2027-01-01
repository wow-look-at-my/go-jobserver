// Store mutations: dependencies, lifecycle transitions, identity, policy and completion.

package jobserver

import (
	"fmt"
	"time"
)

// AddDep adds one dependency to a job that has not started or finished.
func (s *Store) AddDep(id, dep string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if j.State.Terminal() || j.State == StateRunning {
		return fmt.Errorf("%w: %s is %s", ErrBadState, j.ID, j.State)
	}
	dep = CanonicalID(dep)
	if dep == j.ID {
		return fmt.Errorf("%w: %s cannot depend on itself", ErrCycle, j.ID)
	}
	if d, err := s.lookup(dep); err != nil {
		return err
	} else if d == nil {
		return fmt.Errorf("%w: %s", ErrMissingDep, dep)
	}
	for _, d := range j.Deps {
		if d == dep {
			return nil
		}
	}
	deps := ValidDeps(append(append([]string(nil), j.Deps...), dep))
	if err := s.checkCycle(j.ID, deps); err != nil {
		return err
	}
	j.Deps = deps
	return s.save(j, nil)
}

// SetDeps replaces a job's dependency list, rejecting running/terminal tasks and cycles.
func (s *Store) SetDeps(id string, deps []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if j.State.Terminal() || j.State == StateRunning {
		return fmt.Errorf("%w: %s is %s", ErrBadState, j.ID, j.State)
	}
	next := ValidDeps(deps)
	for _, d := range next {
		if d == j.ID {
			return fmt.Errorf("%w: %s cannot depend on itself", ErrCycle, j.ID)
		}
		if dep, err := s.lookup(d); err != nil {
			return err
		} else if dep == nil {
			return fmt.Errorf("%w: %s", ErrMissingDep, d)
		}
	}
	if err := s.checkCycle(j.ID, next); err != nil {
		return err
	}
	j.Deps = next
	return s.save(j, nil)
}

// depsSatisfiedLocked reports whether every dependency of j exists and has fired j's trigger. Caller holds s.mu.
func (s *Store) depsSatisfiedLocked(j *Job) bool {
	for _, d := range j.Deps {
		dep, err := s.lookup(d)
		if err != nil || dep == nil || !fired(j.Trigger, dep) {
			return false
		}
	}
	return true
}

// setState records a new lifecycle state for a job. Caller holds s.mu for writing.
func (s *Store) setState(id string, st State, msg string) error {
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if j.State == st {
		return nil
	}
	j.State = st
	j.Error = msg
	return s.save(j, nil)
}

// SetState records a new lifecycle state for a job.
func (s *Store) SetState(id string, st State, msg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setState(id, st, msg)
}

// Activate moves a draft job to active.
func (s *Store) Activate(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	if j.State == StateActive {
		return nil
	}
	if j.State != StateDraft {
		return fmt.Errorf("%w: %s is %s", ErrBadState, j.ID, j.State)
	}
	return s.setState(j.ID, StateActive, "")
}

// Start records the beginning of an attempt.
func (s *Store) Start(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	return s.startLocked(j)
}

// startIfActive starts a job only if it is StateActive and its dependencies are satisfied.
func (s *Store) startIfActive(id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return false, err
	}
	if j.State != StateActive || !s.depsSatisfiedLocked(j) {
		return false, nil
	}
	return true, s.startLocked(j)
}

// startLocked marks a job as running and records the start. Caller holds s.mu for writing.
func (s *Store) startLocked(j *Job) error {
	j.State = StateRunning
	j.Started = s.now()
	j.Attempts++
	j.Finished = time.Time{}
	j.ExitCode = 0
	j.Error = ""
	return s.save(j, nil)
}

// SetIdentity records the dedup identity and the job whose work was reused.
func (s *Store) SetIdentity(id, identity, cacheOf string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	j.Identity = identity
	j.CacheOf = cacheOf
	return s.save(j, nil)
}

// SetPolicy replaces a job's CPU policy.
func (s *Store) SetPolicy(id string, policy JobPolicy) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	policy = policy.normalize()
	if policy.equal(j.Policy) {
		return nil
	}
	j.Policy = policy
	return s.save(j, nil)
}

// FinishCPU records how much CPU a job's process tree used across its run.
func (s *Store) FinishCPU(id string, seconds float64) error {
	if invalidFloatLimit(seconds) {
		return fmt.Errorf("%w: invalid CPU seconds %v", ErrBadState, seconds)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	j.CPUSeconds = seconds
	return s.save(j, nil)
}

// Finish records the end of an attempt and closes the job's log file.
func (s *Store) Finish(id string, st State, exitCode int, msg string, artifacts []Artifact, logBytes int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return err
	}
	return s.finishLocked(j, st, exitCode, msg, artifacts, logBytes)
}

// finishLocked ends a task and closes its log file. Caller holds s.mu for writing.
// A negative logBytes reads the current log size from the open writer or disk.
func (s *Store) finishLocked(j *Job, st State, exitCode int, msg string, artifacts []Artifact, logBytes int64) error {
	if logBytes < 0 {
		logBytes = s.logBytesLocked(j.ID)
	}
	j.State = st
	j.ExitCode = exitCode
	j.Finished = s.now()
	j.Error = msg
	j.Artifacts = artifacts
	j.LogBytes = logBytes
	j.MonitorStatus = nil
	delete(s.reasonAt, j.ID)
	d := closeOpen(j, j.Finished)
	err := s.save(j, &d)
	if cerr := s.closeLog(j.ID); err == nil {
		err = cerr
	}
	return err
}

// finishIfState ends a task only when allowed(j.State) is true. It reports whether it ended the task.
func (s *Store) finishIfState(id string, allowed func(State) bool, st State, exitCode int, msg string, artifacts []Artifact, logBytes int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil {
		return false, err
	}
	if !allowed(j.State) {
		return false, nil
	}
	return true, s.finishLocked(j, st, exitCode, msg, artifacts, logBytes)
}

// finishCached records a cache hit for an active job in a single transaction.
func (s *Store) finishCached(id, identity, cacheOf string, artifacts []Artifact) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil || j.State != StateActive || !s.depsSatisfiedLocked(j) {
		return false, err
	}
	j.Identity = identity
	j.CacheOf = cacheOf
	return true, s.finishLocked(j, StateCached, 0, "reused "+cacheOf, artifacts, 0)
}

// finishIfLive ends a task that has not ended, with its current log size. It reports whether it ended the task.
func (s *Store) finishIfLive(id string, st State, msg string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.rec(id)
	if err != nil || j.State.Terminal() {
		return false, err
	}
	return true, s.finishLocked(j, st, -1, msg, nil, max(j.LogBytes, s.logBytesLocked(j.ID)))
}
