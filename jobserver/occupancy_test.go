package jobserver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOccupancyAveragesTheSamplesOfOneMinute(t *testing.T) {
	var b occupancyBook
	at := time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)
	b.add(at, occupancySample{hostCPUs: 16, hostRunnable: 40, hostBusy: 16, measured: 6, budget: 16, reserved: 8, running: 4, waitingCPU: 2})
	b.add(at.Add(30*time.Second), occupancySample{hostCPUs: 16, hostRunnable: 4, hostBusy: 4, measured: 2, budget: 16, reserved: 4, running: 2, waitingCPU: 1, waitingOther: 3})

	got := b.list()
	require.Len(t, got, 1, "two samples of one minute share a bucket")
	k := got[0]
	assert.Equal(t, at, k.Start)
	assert.Equal(t, 2, k.Samples)
	assert.Equal(t, 2, k.HostSamples)
	assert.Equal(t, 16, k.CPUs)
	assert.InDelta(t, 10, k.HostBusyAvg, 1e-9)
	assert.InDelta(t, 16, k.HostBusyMax, 1e-9)
	assert.InDelta(t, 22, k.HostRunnableAvg, 1e-9)
	assert.Equal(t, 40, k.HostRunnableMax)
	assert.InDelta(t, 4, k.MeasuredAvg, 1e-9)
	assert.InDelta(t, 6, k.ReservedAvg, 1e-9)
	assert.InDelta(t, 8, k.ReservedMax, 1e-9)
	assert.InDelta(t, 3, k.RunningAvg, 1e-9)
	assert.Equal(t, 4, k.RunningMax)
	assert.InDelta(t, 1.5, k.WaitingCPUAvg, 1e-9)
	assert.Equal(t, 2, k.WaitingCPUMax)
	assert.Equal(t, 3, k.WaitingOtherMax)
	assert.Equal(t, 1, k.OverSamples, "only the first sample had more runnable tasks than CPUs")
	assert.Equal(t, 1, k.IdleWaitSamples, "only the second sample had a waiter and idle CPUs")
	assert.InDelta(t, 12, k.IdleWaitCPUSamples, 1e-9)
}

func TestOccupancyWithoutHostCountersLeavesTheHostFieldsEmpty(t *testing.T) {
	var b occupancyBook
	b.add(time.Unix(600, 0), occupancySample{reserved: 3, running: 2, waitingCPU: 1})

	k := b.list()[0]
	assert.Equal(t, 1, k.Samples)
	assert.Zero(t, k.HostSamples)
	assert.Zero(t, k.OverSamples)
	assert.Zero(t, k.IdleWaitSamples, "idle CPUs are unknown without the host's counters")
	assert.InDelta(t, 3, k.ReservedAvg, 1e-9)
}

func TestOccupancyDropsBucketsOlderThanTheWindow(t *testing.T) {
	var b occupancyBook
	at := time.Unix(0, 0).UTC()
	b.add(at, occupancySample{})
	b.add(at.Add(time.Minute), occupancySample{})
	b.add(at.Add(OccupancyWindow+time.Minute), occupancySample{})

	got := b.list()
	require.Len(t, got, 2)
	assert.Equal(t, at.Add(time.Minute), got[0].Start, "the bucket at the edge of the window stays")
	assert.Equal(t, at.Add(OccupancyWindow+time.Minute), got[1].Start)
}

func TestTheGovernorTickRecordsOccupancy(t *testing.T) {
	s := newTestScheduler(t, SchedulerConfig{CPUBudget: 4})
	clock := &testClock{at: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	s.now = clock.now
	host := &scriptedHost{cpus: 4, share: 0.25}
	s.gov.sampler.Host = hostOf(host)

	// The first read gives the counters a base. A busy share needs reads.
	s.gov.tick()
	holder, err := s.Acquire(context.Background(), LeaseRequest{ID: "a", Policy: JobPolicy{Cost: 5}}, nil)
	require.NoError(t, err)
	defer holder.Release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queued := acquireAsync(s, ctx, LeaseRequest{ID: "b", Policy: JobPolicy{Cost: 5}}, nil)
	waitQueued(t, s, 1)
	host.setRunning(9)
	s.gov.tick()

	got := s.Occupancy()
	require.Len(t, got, 1)
	k := got[0]
	assert.Equal(t, clock.at.Truncate(time.Minute), k.Start)
	assert.Equal(t, 2, k.Samples)
	assert.Equal(t, 4, k.CPUs)
	assert.InDelta(t, 4, k.Budget, 1e-9)
	assert.InDelta(t, 5, k.ReservedMax, 1e-9)
	assert.Equal(t, 1, k.RunningMax)
	assert.Equal(t, 1, k.WaitingCPUMax, "the second lease waits on the CPU budget")
	assert.Equal(t, 9, k.HostRunnableMax)
	assert.Equal(t, 1, k.OverSamples)
	assert.InDelta(t, 1, k.HostBusyMax, 1e-6, "a quarter of four CPUs is busy")
	assert.Equal(t, 1, k.IdleWaitSamples, "a lease waited on CPU while three CPUs were idle")
	assert.InDelta(t, 3, k.IdleWaitCPUSamples, 1e-6)

	cancel()
	assert.Nil(t, <-queued)
}
