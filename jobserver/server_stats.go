// Stats summarizes the job table.

package jobserver

import (
	"os"
	"time"
)

// Stats summarizes the job table.
type Stats struct {
	Dir           string         `json:"dir"`
	Paused        bool           `json:"paused"`
	Uptime        string         `json:"uptime"`
	Running       int            `json:"running"`
	MaxConcurrent int            `json:"max_concurrent"`
	Total         int            `json:"total"`
	ByState       map[string]int `json:"by_state"`
	PID           int            `json:"pid"`
	Started       time.Time      `json:"started"`
	Revision      string         `json:"version"`
	// CPU is what the daemon last measured, and what it did about it.
	CPU CPUReport `json:"cpu"`
	// Controls lists the process controls in effect right now.
	Controls []Control `json:"controls,omitempty"`
	// Schedules are the schedules that add tasks on an interval.
	Schedules []ScheduleInfo `json:"schedules,omitempty"`
}

// Stats reports the server's current shape.
func (s *Server) Stats() Stats {
	byState := s.store.stateCounts()
	st := Stats{
		Dir:           s.cfg.Dir,
		Paused:        s.store.Paused(),
		Uptime:        time.Since(s.start).Round(time.Second).String(),
		MaxConcurrent: s.sched.MaxConcurrent(),
		ByState:       map[string]int{},
		PID:           os.Getpid(),
		Started:       s.start,
		Revision:      Revision,
		Schedules:     s.Schedules(),
	}
	for state, n := range byState {
		st.ByState[string(state)] = n
		st.Total += n
	}
	s.mu.Lock()
	st.Running = max(len(s.running), byState[StateRunning])
	s.mu.Unlock()
	if s.cfg.DisableCPU || s.sched.cfg.DisableCPU {
		st.CPU = CPUReport{Budget: s.sched.Budget(), CPUs: s.cfg.cpuCount(), Note: "cpu sampling is off"}
		return st
	}
	st.CPU = s.gov.report()
	st.Controls = s.gov.controls()
	return st
}
