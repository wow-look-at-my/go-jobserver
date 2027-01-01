// OccupancyBucket is one minute of how full the host and the scheduler were.

package jobserver

import (
	"slices"
	"time"
)

// OccupancyBucketSpan is the time one bucket covers.
const OccupancyBucketSpan = time.Minute

// OccupancyWindow is how far back the scheduler keeps buckets.
const OccupancyWindow = 48 * time.Hour

// idleWaitCPUs is how many idle host CPUs make a sample with a CPU waiter count as idle.
const idleWaitCPUs = 1.0

// OccupancyBucket is one minute of how full the host and the scheduler were.
// An average is over the bucket's samples. A host field covers HostSamples.
type OccupancyBucket struct {
	Start   time.Time `json:"start"`
	Samples int       `json:"samples"`
	// HostSamples is how many samples read the host's own counters.
	HostSamples int     `json:"host_samples"`
	CPUs        int     `json:"cpus"`
	Budget      float64 `json:"budget"`
	// HostBusy is how many CPUs were busy across the whole host.
	HostBusyAvg float64 `json:"host_busy_avg"`
	HostBusyMax float64 `json:"host_busy_max"`
	// HostRunnable is how many tasks wanted a CPU.
	HostRunnableAvg float64 `json:"host_runnable_avg"`
	HostRunnableMax int     `json:"host_runnable_max"`
	// Measured is the CPUs the leases used together.
	MeasuredAvg float64 `json:"measured_avg"`
	MeasuredMax float64 `json:"measured_max"`
	// Reserved is the CPUs the counted holders were admitted at together.
	ReservedAvg float64 `json:"reserved_avg"`
	ReservedMax float64 `json:"reserved_max"`
	RunningAvg  float64 `json:"running_avg"`
	RunningMax  int     `json:"running_max"`
	// WaitingCPU counts the leases queued on the CPU budget or the host load.
	WaitingCPUAvg float64 `json:"waiting_cpu_avg"`
	WaitingCPUMax int     `json:"waiting_cpu_max"`
	// WaitingOther counts the leases queued on the count cap or a group.
	WaitingOtherAvg float64 `json:"waiting_other_avg"`
	WaitingOtherMax int     `json:"waiting_other_max"`
	// OverSamples counts the samples where more tasks wanted a CPU than the host has.
	OverSamples int `json:"over_samples"`
	// IdleWaitSamples counts the samples where a lease waited on CPU while the host had one idle CPU or more.
	IdleWaitSamples int `json:"idle_wait_samples"`
	// IdleWaitCPUSamples is the idle host CPUs, summed over IdleWaitSamples.
	IdleWaitCPUSamples float64 `json:"idle_wait_cpu_samples"`
}

// occupancySample is what one governor tick saw.
type occupancySample struct {
	hostCPUs, hostRunnable     int
	hostBusy, measured, budget float64
	reserved                   float64
	running                    int
	waitingCPU, waitingOther   int
}

// occupancyBucket holds the sums one bucket's averages come from.
type occupancyBucket struct {
	out                                         OccupancyBucket
	busy, runnable, measured, reserved, running float64
	waitingCPU, waitingOther                    float64
}

// occupancyBook keeps the buckets of the last OccupancyWindow, oldest first.
type occupancyBook struct {
	buckets []occupancyBucket
}

// add files one sample in the bucket that covers now.
func (b *occupancyBook) add(now time.Time, s occupancySample) {
	start := now.UTC().Truncate(OccupancyBucketSpan)
	var k *occupancyBucket
	if n := len(b.buckets); n == 0 || start.After(b.buckets[n-1].out.Start) {
		b.buckets = append(b.buckets, occupancyBucket{out: OccupancyBucket{Start: start}})
		b.prune(start)
		k = &b.buckets[len(b.buckets)-1]
	} else if b.buckets[n-1].out.Start.Equal(start) {
		k = &b.buckets[n-1]
	} else {
		for i := n - 2; i >= 0; i-- {
			if b.buckets[i].out.Start.Equal(start) {
				k = &b.buckets[i]
				break
			}
			if b.buckets[i].out.Start.Before(start) {
				break
			}
		}
		if k == nil {
			return
		}
	}
	o := &k.out
	o.Samples++
	o.Budget = s.budget
	k.measured += s.measured
	o.MeasuredMax = max(o.MeasuredMax, s.measured)
	k.reserved += s.reserved
	o.ReservedMax = max(o.ReservedMax, s.reserved)
	k.running += float64(s.running)
	o.RunningMax = max(o.RunningMax, s.running)
	k.waitingCPU += float64(s.waitingCPU)
	o.WaitingCPUMax = max(o.WaitingCPUMax, s.waitingCPU)
	k.waitingOther += float64(s.waitingOther)
	o.WaitingOtherMax = max(o.WaitingOtherMax, s.waitingOther)
	if s.hostCPUs <= 0 {
		return
	}
	o.HostSamples++
	o.CPUs = s.hostCPUs
	k.busy += s.hostBusy
	o.HostBusyMax = max(o.HostBusyMax, s.hostBusy)
	k.runnable += float64(s.hostRunnable)
	o.HostRunnableMax = max(o.HostRunnableMax, s.hostRunnable)
	if s.hostRunnable > s.hostCPUs {
		o.OverSamples++
	}
	if idle := float64(s.hostCPUs) - s.hostBusy; s.waitingCPU > 0 && idle >= idleWaitCPUs {
		o.IdleWaitSamples++
		o.IdleWaitCPUSamples += idle
	}
}

// prune drops the buckets that start before the window that ends at newest.
func (b *occupancyBook) prune(newest time.Time) {
	oldest := newest.Add(-OccupancyWindow)
	i := 0
	for i < len(b.buckets) && b.buckets[i].out.Start.Before(oldest) {
		i++
	}
	if i > 0 {
		b.buckets = slices.Clone(b.buckets[i:])
	}
}

// list returns the buckets with their averages, oldest first.
func (b *occupancyBook) list() []OccupancyBucket {
	out := make([]OccupancyBucket, 0, len(b.buckets))
	for _, k := range b.buckets {
		o := k.out
		n := float64(o.Samples)
		o.MeasuredAvg, o.ReservedAvg, o.RunningAvg = k.measured/n, k.reserved/n, k.running/n
		o.WaitingCPUAvg, o.WaitingOtherAvg = k.waitingCPU/n, k.waitingOther/n
		if h := float64(o.HostSamples); h > 0 {
			o.HostBusyAvg, o.HostRunnableAvg = k.busy/h, k.runnable/h
		}
		out = append(out, o)
	}
	return out
}

// sumRates is the CPUs the measured leases used together.
func sumRates(rates map[*Lease]float64) float64 {
	total := 0.0
	for _, r := range rates {
		total += r
	}
	return total
}

// Occupancy returns one bucket per minute the governor sampled, oldest first.
func (s *Scheduler) Occupancy() []OccupancyBucket {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.occupancy.list()
}

// recordOccupancy files what one governor tick saw, with the plan as it stands after the tick.
func (s *Scheduler) recordOccupancy(reading Reading, measured float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.planStateLocked()
	sample := occupancySample{
		hostCPUs: reading.HostCPUs, hostRunnable: reading.HostRunnable, hostBusy: reading.HostBusy,
		measured: measured, budget: p.budget, reserved: p.reserved, running: p.running,
	}
	for _, l := range s.waiting {
		if l.told && l.state.Kind == WaitCPU {
			sample.waitingCPU++
			continue
		}
		sample.waitingOther++
	}
	s.occupancy.add(s.now(), sample)
}
