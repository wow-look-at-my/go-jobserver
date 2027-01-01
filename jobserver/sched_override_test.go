package jobserver

import (
	"context"
	"math"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCapOverrideReplacesTheDeclaredCapUntilCleared(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{MaxConcurrent: 1})
	_, err := s.Acquire(context.Background(), LeaseRequest{ID: "a"}, nil)
	require.NoError(t, err)
	b := acquireAsync(s, context.Background(), LeaseRequest{ID: "b"}, nil)
	waitQueued(t, s, 1)

	require.NoError(t, s.OverrideMaxConcurrent(2))
	require.NotNil(t, <-b, "a raised override admits the queued lease")
	assert.Equal(t, 2, s.MaxConcurrent())
	st := s.Status()
	assert.Equal(t, 2, st.MaxConcurrent)
	assert.Equal(t, 1, st.MaxConcurrentDeclared)
	require.NotNil(t, st.MaxConcurrentOverride)
	assert.Equal(t, 2, *st.MaxConcurrentOverride)

	s.SetMaxConcurrent(5)
	assert.Equal(t, 2, s.MaxConcurrent(), "the override stays over a new declared cap")

	s.ClearMaxConcurrentOverride()
	st = s.Status()
	assert.Equal(t, 5, st.MaxConcurrent)
	assert.Equal(t, 5, st.MaxConcurrentDeclared)
	assert.Nil(t, st.MaxConcurrentOverride)
}

func TestCapOverrideOfZeroLiftsTheCap(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{MaxConcurrent: 1})
	require.NoError(t, s.OverrideMaxConcurrent(0))
	for _, id := range []string{"a", "b", "c"} {
		_, ok, err := s.TryAcquire(LeaseRequest{ID: id})
		require.NoError(t, err)
		assert.True(t, ok, "lease %s must start with no cap", id)
	}
	st := s.Status()
	require.NotNil(t, st.MaxConcurrentOverride, "an override of zero is still an override")
	assert.Equal(t, 0, *st.MaxConcurrentOverride)
}

func TestCapOverrideRefusesANegativeCap(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{MaxConcurrent: 3})
	require.ErrorIs(t, s.OverrideMaxConcurrent(-1), ErrInvalidLimit)
	assert.Nil(t, s.Status().MaxConcurrentOverride)
}

func TestGroupOverrideReplacesTheDeclaredLimitUntilCleared(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{Groups: map[string]int{"g": 1}})
	_, err := s.Acquire(context.Background(), LeaseRequest{ID: "a", Group: "g"}, nil)
	require.NoError(t, err)
	b := acquireAsync(s, context.Background(), LeaseRequest{ID: "b", Group: "g"}, nil)
	waitQueued(t, s, 1)

	require.NoError(t, s.OverrideGroup("g", 2))
	require.NotNil(t, <-b, "a raised group override admits the queued lease")
	limit, ok := s.HasGroup("g")
	require.True(t, ok)
	assert.Equal(t, 2, limit)
	assert.Equal(t, []GroupInfo{{Name: "g", Limit: 2, Declared: 1, Override: new(2), Active: 2}}, s.Status().Groups)

	s.SetGroups(map[string]int{"g": 4})
	limit, _ = s.HasGroup("g")
	assert.Equal(t, 2, limit, "the override stays over a new declared limit")

	s.ClearGroupOverride("g")
	assert.Equal(t, []GroupInfo{{Name: "g", Limit: 4, Declared: 4, Active: 2}}, s.Status().Groups)
}

func TestGroupOverrideForAnUndeclaredGroupWaitsForItsDeclaration(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{})
	require.NoError(t, s.OverrideGroup("later", 3))
	_, ok := s.HasGroup("later")
	assert.False(t, ok, "an override does not declare a group")
	assert.Empty(t, s.Status().Groups)

	s.SetGroups(map[string]int{"later": 1})
	limit, ok := s.HasGroup("later")
	require.True(t, ok)
	assert.Equal(t, 3, limit)
}

func TestGroupOverrideRefusesALimitBelowOne(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{Groups: map[string]int{"g": 2}})
	require.ErrorIs(t, s.OverrideGroup("g", 0), ErrInvalidLimit)
	limit, _ := s.HasGroup("g")
	assert.Equal(t, 2, limit)
}

func TestConfigGroupsAreDeclaredAndClamped(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{Groups: map[string]int{"g": 0}})
	limit, ok := s.HasGroup("g")
	require.True(t, ok)
	assert.Equal(t, 1, limit)
}

func TestStatusReportsOpenBatchesWithTheirMembers(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{MaxConcurrent: 1})
	clock := time.Now()
	s.now = func() time.Time { return clock }

	first, err := s.Acquire(context.Background(), LeaseRequest{ID: "w1", Batch: "run"}, nil)
	require.NoError(t, err)
	acquireAsync(s, context.Background(), LeaseRequest{ID: "w2", Batch: "run"}, nil)
	acquireAsync(s, context.Background(), LeaseRequest{ID: "lone", Batch: "other"}, nil)
	waitQueued(t, s, 2)

	assert.Equal(t, []BatchInfo{{Key: "run", Holding: []string{"w1"}, Waiting: []string{"w2"}}}, s.Status().Batches,
		"a batch with no member that holds a slot is not open")

	require.NoError(t, s.OverrideMaxConcurrent(0))
	waitQueued(t, s, 0)
	first.Release()
	for _, l := range s.holders() {
		l.Release()
	}

	ended := clock
	clock = clock.Add(time.Minute)
	closes := ended.Add(BatchGrace)
	assert.Equal(t, []BatchInfo{
		{Key: "other", Holding: []string{}, Waiting: []string{}, Closes: &closes},
		{Key: "run", Holding: []string{}, Waiting: []string{}, Closes: &closes},
	}, s.Status().Batches, "a batch with no members says when it closes")

	clock = ended.Add(BatchGrace)
	assert.Empty(t, s.Status().Batches, "a batch past its grace is gone")
}

func TestBudgetOverrideReplacesTheDeclaredBudgetUntilCleared(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 1, DefaultCost: 1})
	// One budget has a later bookable, so cost-1 leases fit and the third queues on CPU.
	_, err := s.Acquire(context.Background(), LeaseRequest{ID: "a"}, nil)
	require.NoError(t, err)
	_, err = s.Acquire(context.Background(), LeaseRequest{ID: "b"}, nil)
	require.NoError(t, err)
	c := acquireAsync(s, context.Background(), LeaseRequest{ID: "c"}, nil)
	waitQueued(t, s, 1)
	assert.Equal(t, WaitCPU, s.Status().Waiting[0].Wait.Kind)

	require.NoError(t, s.OverrideCPUBudget(4))
	require.NotNil(t, <-c, "a raised budget override admits the queued lease")
	assert.InDelta(t, 4, s.Budget(), 1e-9)
	st := s.Status()
	assert.InDelta(t, 4, st.Budget, 1e-9)
	assert.InDelta(t, 1, st.BudgetDeclared, 1e-9)
	require.NotNil(t, st.BudgetOverride)
	assert.InDelta(t, 4, *st.BudgetOverride, 1e-9)

	s.SetCPUBudget(6)
	assert.InDelta(t, 4, s.Budget(), 1e-9, "the override stays over a new declared budget")
	assert.InDelta(t, 6, s.Status().BudgetDeclared, 1e-9)

	s.ClearCPUBudgetOverride()
	st = s.Status()
	assert.InDelta(t, 6, st.Budget, 1e-9)
	assert.InDelta(t, 6, st.BudgetDeclared, 1e-9)
	assert.Nil(t, st.BudgetOverride)
}

func TestBudgetOverrideOfZeroUsesHostCPUs(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 1})
	require.NoError(t, s.OverrideCPUBudget(0))
	assert.InDelta(t, float64(runtime.NumCPU()), s.Budget(), 1e-9)
	st := s.Status()
	assert.InDelta(t, float64(runtime.NumCPU()), st.Budget, 1e-9)
	assert.InDelta(t, 1, st.BudgetDeclared, 1e-9)
	require.NotNil(t, st.BudgetOverride, "an override of zero is still an override")
	assert.InDelta(t, 0, *st.BudgetOverride, 1e-9)
}

func TestBudgetOverrideRefusesInvalidValues(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 3})
	for _, bad := range []float64{-1, -0.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		require.ErrorIs(t, s.OverrideCPUBudget(bad), ErrInvalidLimit)
	}
	assert.Nil(t, s.Status().BudgetOverride)
	assert.InDelta(t, 3, s.Budget(), 1e-9)
}

func TestDefaultCostOverrideReplacesTheDeclaredCostUntilCleared(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 16, DefaultCost: 1})
	assert.InDelta(t, 1, s.DefaultCost(), 1e-9)
	a, err := s.Admits(LeaseRequest{ID: "probe"})
	require.NoError(t, err)
	assert.InDelta(t, 1, a.Cost, 1e-9)

	require.NoError(t, s.OverrideDefaultCost(2.5))
	assert.InDelta(t, 2.5, s.DefaultCost(), 1e-9)
	st := s.Status()
	assert.InDelta(t, 2.5, st.DefaultCost, 1e-9)
	assert.InDelta(t, 1, st.DefaultCostDeclared, 1e-9)
	require.NotNil(t, st.DefaultCostOverride)
	assert.InDelta(t, 2.5, *st.DefaultCostOverride, 1e-9)

	l, ok, err := s.TryAcquire(LeaseRequest{ID: "priced"})
	require.NoError(t, err)
	require.True(t, ok)
	defer l.Release()
	assert.InDelta(t, 2.5, s.Status().Reserved, 1e-9, "subsequent leases pick up the overridden default cost")

	s.SetDefaultCost(0.5)
	assert.InDelta(t, 2.5, s.DefaultCost(), 1e-9, "the override stays over a new declared default cost")
	assert.InDelta(t, 0.5, s.Status().DefaultCostDeclared, 1e-9)

	s.ClearDefaultCostOverride()
	st = s.Status()
	assert.InDelta(t, 0.5, st.DefaultCost, 1e-9)
	assert.InDelta(t, 0.5, st.DefaultCostDeclared, 1e-9)
	assert.Nil(t, st.DefaultCostOverride)

	a, err = s.Admits(LeaseRequest{ID: "after"})
	require.NoError(t, err)
	assert.InDelta(t, 0.5, a.Cost, 1e-9)
}

func TestDefaultCostOverrideOfZeroIsAnOverride(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{DefaultCost: 2})
	require.NoError(t, s.OverrideDefaultCost(0))
	st := s.Status()
	assert.InDelta(t, 0, st.DefaultCost, 1e-9)
	require.NotNil(t, st.DefaultCostOverride)
	assert.InDelta(t, 0, *st.DefaultCostOverride, 1e-9)
}

func TestDefaultCostOverrideRefusesInvalidValues(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{DefaultCost: 1})
	for _, bad := range []float64{-1, -0.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		require.ErrorIs(t, s.OverrideDefaultCost(bad), ErrInvalidLimit)
	}
	assert.Nil(t, s.Status().DefaultCostOverride)
	assert.InDelta(t, 1, s.DefaultCost(), 1e-9)
}

func TestANewDefaultCostPricesQueuedLeasesAgain(t *testing.T) {
	changes := map[string]func(*Scheduler) error{
		"override": func(s *Scheduler) error { return s.OverrideDefaultCost(1) },
		"declared": func(s *Scheduler) error { s.SetDefaultCost(1); return nil },
		"apply":    func(s *Scheduler) error { return s.ApplyOverrides(SchedulerOverrides{DefaultCost: new(1.0)}) },
		"limits": func(s *Scheduler) error {
			_, err := s.applyLimits(LimitsUpdate{DefaultCost: new(1.0)})
			return err
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			s := newTestScheduler(t, SchedulerConfig{CPUBudget: 4, DefaultCost: 4})
			_, err := s.Acquire(context.Background(), LeaseRequest{ID: "holder"}, nil)
			require.NoError(t, err)
			acquireAsync(s, context.Background(), LeaseRequest{ID: "declared", Policy: JobPolicy{Cost: 4}}, nil)
			defaulted := acquireAsync(s, context.Background(), LeaseRequest{ID: "defaulted"}, nil)
			waitQueued(t, s, 2)

			require.NoError(t, change(s))
			l := <-defaulted
			require.NotNil(t, l, "a lower default cost admits the queued lease that the default priced")
			assert.InDelta(t, 1, l.Cost(), 1e-9)
			st := s.Status()
			require.Len(t, st.Waiting, 1)
			assert.Equal(t, "declared", st.Waiting[0].ID)
			assert.InDelta(t, 4, st.Waiting[0].Cost, 1e-9, "a declared cost stays")
			assert.InDelta(t, 5, st.Reserved, 1e-9, "a holder keeps the cost it started at")
		})
	}
}

func TestClearingTheDefaultCostOverridePricesQueuedLeasesAgain(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 4, DefaultCost: 1})
	require.NoError(t, s.OverrideDefaultCost(4))
	_, err := s.Acquire(context.Background(), LeaseRequest{ID: "holder"}, nil)
	require.NoError(t, err)
	queued := acquireAsync(s, context.Background(), LeaseRequest{ID: "queued"}, nil)
	waitQueued(t, s, 1)

	s.ClearDefaultCostOverride()
	l := <-queued
	require.NotNil(t, l, "the declared default cost admits the queued lease")
	assert.InDelta(t, 1, l.Cost(), 1e-9)
}

func TestDefaultCostOverrideConcurrentAccess(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 16, DefaultCost: 1})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 50 {
			_ = s.OverrideDefaultCost(float64(i%3) + 0.5)
			s.ClearDefaultCostOverride()
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_, _ = s.Admits(LeaseRequest{ID: "probe"})
			_ = s.DefaultCost()
		}
	}()
	wg.Wait()
}
