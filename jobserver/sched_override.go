// The operator overrides of the scheduler limits: count cap, CPU budget, default cost and group limits.

package jobserver

import (
	"fmt"
	"maps"
	"math"
	"runtime"
)

// SchedulerOverrides holds the active runtime limit overrides of a Scheduler.
type SchedulerOverrides struct {
	MaxConcurrent *int           `json:"max_concurrent,omitempty"`
	Budget        *float64       `json:"budget,omitempty"`
	DefaultCost   *float64       `json:"default_cost,omitempty"`
	Groups        map[string]int `json:"groups,omitempty"`
}

// Empty reports whether no override is set.
func (o SchedulerOverrides) Empty() bool {
	return o.MaxConcurrent == nil && o.Budget == nil && o.DefaultCost == nil && len(o.Groups) == 0
}

// clone returns a deep copy of o.
func (o SchedulerOverrides) clone() SchedulerOverrides {
	out := SchedulerOverrides{}
	if o.MaxConcurrent != nil {
		out.MaxConcurrent = new(*o.MaxConcurrent)
	}
	if o.Budget != nil {
		out.Budget = new(*o.Budget)
	}
	if o.DefaultCost != nil {
		out.DefaultCost = new(*o.DefaultCost)
	}
	if len(o.Groups) > 0 {
		out.Groups = maps.Clone(o.Groups)
	}
	return out
}

// validate reports whether every override value in o is in range.
func (o SchedulerOverrides) validate() error {
	if o.MaxConcurrent != nil && *o.MaxConcurrent < 0 {
		return fmt.Errorf("%w: count cap %d", ErrInvalidLimit, *o.MaxConcurrent)
	}
	if o.Budget != nil && invalidFloatLimit(*o.Budget) {
		return fmt.Errorf("%w: cpu budget %v", ErrInvalidLimit, *o.Budget)
	}
	if o.DefaultCost != nil && invalidFloatLimit(*o.DefaultCost) {
		return fmt.Errorf("%w: default cost %v", ErrInvalidLimit, *o.DefaultCost)
	}
	for name, limit := range o.Groups {
		if name == "" {
			return fmt.Errorf("%w: empty group name", ErrInvalidLimit)
		}
		if limit < 1 {
			return fmt.Errorf("%w: group %q limit %d", ErrInvalidLimit, name, limit)
		}
	}
	return nil
}

// apply returns the overrides that result from applying u to o.
func (o SchedulerOverrides) apply(u LimitsUpdate) SchedulerOverrides {
	out := o.clone()
	if u.Reset {
		out = SchedulerOverrides{}
	}
	if u.ClearMaxConcurrent {
		out.MaxConcurrent = nil
	}
	if u.ClearBudget {
		out.Budget = nil
	}
	if u.ClearDefaultCost {
		out.DefaultCost = nil
	}
	if u.MaxConcurrent != nil {
		out.MaxConcurrent = new(*u.MaxConcurrent)
	}
	if u.Budget != nil {
		out.Budget = new(*u.Budget)
	}
	if u.DefaultCost != nil {
		out.DefaultCost = new(*u.DefaultCost)
	}
	for name, limit := range u.Groups {
		if limit == nil {
			delete(out.Groups, name)
			continue
		}
		if out.Groups == nil {
			out.Groups = map[string]int{}
		}
		out.Groups[name] = *limit
	}
	if len(out.Groups) == 0 {
		out.Groups = nil
	}
	return out
}

func invalidFloatLimit(v float64) bool {
	return v < 0 || math.IsNaN(v) || math.IsInf(v, 0)
}

// Budget is how many CPUs the running jobs may use together.
func (s *Scheduler) Budget() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.budgetLocked()
}

func (s *Scheduler) budgetLocked() float64 {
	b := s.budget
	if s.budgetOverridden {
		b = s.budgetOverride
	}
	if b > 0 {
		return b
	}
	return float64(runtime.NumCPU())
}

// SetCPUBudget moves the declared CPU budget. Zero means one per CPU. An override stays in effect over it.
// Queued leases are planned again at once.
func (s *Scheduler) SetCPUBudget(cpus float64) {
	if invalidFloatLimit(cpus) {
		cpus = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.budget = cpus
	s.planLocked()
}

// DefaultCost is the effective default CPU cost: the override when one is set, else the declared value.
func (s *Scheduler) DefaultCost() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.defaultCostLocked()
}

// defaultCostLocked is the effective default CPU cost. Caller holds s.mu.
func (s *Scheduler) defaultCostLocked() float64 {
	if s.costOverridden {
		return s.costOverride
	}
	return s.defaultCost
}

// SetDefaultCost moves the declared default CPU cost. An override stays in effect over it.
// A queued lease that the default priced takes the new cost.
func (s *Scheduler) SetDefaultCost(cost float64) {
	if invalidFloatLimit(cost) {
		cost = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultCost = cost
	s.repriceLocked()
	s.planLocked()
}

// repriceLocked gives the effective default cost to each queued lease that the default priced. Caller holds s.mu.
func (s *Scheduler) repriceLocked() {
	cost := s.defaultCostLocked()
	for _, l := range s.waiting {
		if l.byDefault {
			l.mu.Lock()
			l.cost = cost
			l.mu.Unlock()
		}
	}
}

// MaxConcurrent is the effective count cap: the override when one is set, else the declared value. Zero means no cap.
func (s *Scheduler) MaxConcurrent() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.capLocked()
}

// capLocked is the effective count cap. Caller holds s.mu.
func (s *Scheduler) capLocked() int {
	if s.capOverridden {
		return s.capOverride
	}
	return s.maxRuns
}

// SetMaxConcurrent moves the declared count cap. Zero means no cap. An override stays in effect over it.
func (s *Scheduler) SetMaxConcurrent(n int) {
	if n < 0 {
		n = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxRuns = n
	s.planLocked()
}

// OverrideMaxConcurrent sets the count cap over the declared value. Zero means no cap. A negative value is ErrInvalidLimit.
func (s *Scheduler) OverrideMaxConcurrent(n int) error {
	if n < 0 {
		return fmt.Errorf("%w: count cap %d", ErrInvalidLimit, n)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.capOverride, s.capOverridden = n, true
	s.planLocked()
	return nil
}

// ClearMaxConcurrentOverride removes the cap override, so the declared value applies again.
func (s *Scheduler) ClearMaxConcurrentOverride() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.capOverride, s.capOverridden = 0, false
	s.planLocked()
}

// OverrideCPUBudget sets the CPU budget over the declared value. Zero means one per CPU. A negative value is ErrInvalidLimit.
func (s *Scheduler) OverrideCPUBudget(cpus float64) error {
	if invalidFloatLimit(cpus) {
		return fmt.Errorf("%w: cpu budget %v", ErrInvalidLimit, cpus)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.budgetOverride, s.budgetOverridden = cpus, true
	s.planLocked()
	return nil
}

// ClearCPUBudgetOverride removes the CPU budget override, so the declared value applies again.
func (s *Scheduler) ClearCPUBudgetOverride() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.budgetOverride, s.budgetOverridden = 0, false
	s.planLocked()
}

// OverrideDefaultCost sets the default CPU cost over the declared value. A negative value is ErrInvalidLimit.
// A queued lease that the default priced takes the new cost.
func (s *Scheduler) OverrideDefaultCost(cost float64) error {
	if invalidFloatLimit(cost) {
		return fmt.Errorf("%w: default cost %v", ErrInvalidLimit, cost)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.costOverride, s.costOverridden = cost, true
	s.repriceLocked()
	s.planLocked()
	return nil
}

// ClearDefaultCostOverride removes the default CPU cost override, so the declared value applies again.
func (s *Scheduler) ClearDefaultCostOverride() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.costOverride, s.costOverridden = 0, false
	s.repriceLocked()
	s.planLocked()
}

// OverrideGroup sets a group's limit over its declared limit. The scheduler keeps
// an override for a group that is not declared, and applies it when SetGroups
// declares the group. An empty name or a limit below one is ErrInvalidLimit.
func (s *Scheduler) OverrideGroup(name string, limit int) error {
	if name == "" {
		return fmt.Errorf("%w: empty group name", ErrInvalidLimit)
	}
	if limit < 1 {
		return fmt.Errorf("%w: group %q limit %d", ErrInvalidLimit, name, limit)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groupOverrides[name] = limit
	s.planLocked()
	return nil
}

// ClearGroupOverride removes a group's override, so its declared limit applies again.
func (s *Scheduler) ClearGroupOverride(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.groupOverrides, name)
	s.planLocked()
}

// Overrides returns a snapshot of the scheduler's active runtime limit overrides.
func (s *Scheduler) Overrides() SchedulerOverrides {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.overridesLocked()
}

func (s *Scheduler) overridesLocked() SchedulerOverrides {
	var ov SchedulerOverrides
	if s.capOverridden {
		ov.MaxConcurrent = new(s.capOverride)
	}
	if s.budgetOverridden {
		ov.Budget = new(s.budgetOverride)
	}
	if s.costOverridden {
		ov.DefaultCost = new(s.costOverride)
	}
	if len(s.groupOverrides) > 0 {
		ov.Groups = maps.Clone(s.groupOverrides)
	}
	return ov
}

// ApplyOverrides replaces the scheduler's runtime overrides atomically and plans queued leases once.
func (s *Scheduler) ApplyOverrides(ov SchedulerOverrides) error {
	_, err := s.applyOverridesStatus(ov)
	return err
}

// applyOverridesStatus replaces the scheduler's runtime overrides atomically and returns the updated status.
func (s *Scheduler) applyOverridesStatus(ov SchedulerOverrides) (SchedulerStatus, error) {
	if err := ov.validate(); err != nil {
		return SchedulerStatus{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setOverridesLocked(ov)
	s.planLocked()
	return s.statusLocked(), nil
}

func (s *Scheduler) setOverridesLocked(ov SchedulerOverrides) {
	if ov.MaxConcurrent != nil {
		s.capOverride, s.capOverridden = *ov.MaxConcurrent, true
	} else {
		s.capOverride, s.capOverridden = 0, false
	}
	if ov.Budget != nil {
		s.budgetOverride, s.budgetOverridden = *ov.Budget, true
	} else {
		s.budgetOverride, s.budgetOverridden = 0, false
	}
	if ov.DefaultCost != nil {
		s.costOverride, s.costOverridden = *ov.DefaultCost, true
	} else {
		s.costOverride, s.costOverridden = 0, false
	}
	clear(s.groupOverrides)
	maps.Copy(s.groupOverrides, ov.Groups)
	s.repriceLocked()
}

// applyLimits validates and applies a LimitsUpdate atomically, planning queued leases once.
func (s *Scheduler) applyLimits(u LimitsUpdate) (SchedulerStatus, error) {
	if err := u.validate(); err != nil {
		return SchedulerStatus{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.overridesLocked().apply(u)
	s.setOverridesLocked(next)
	s.planLocked()
	return s.statusLocked(), nil
}

// groupLimitLocked is a declared group's effective limit. Caller holds s.mu.
func (s *Scheduler) groupLimitLocked(name string) (int, bool) {
	limit, ok := s.groups[name]
	if !ok {
		return 0, false
	}
	if ov, set := s.groupOverrides[name]; set {
		limit = ov
	}
	return limit, true
}
