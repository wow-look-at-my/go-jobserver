// Unified dashboard JSON snapshot and reusable scheduler load view for the web UI.

package jobserver

import (
	"encoding/json"
	"net/http"
	"sort"
	"time"
)

// SchedulerLoadView is the scheduler load snapshot rendered by the Scheduler Load UI.
// It holds the task cap, CPU budget, groups, open batches, and every holding or waiting lease.
type SchedulerLoadView struct {
	Note         string           `json:"note,omitempty"`
	PriorityKeys []PriorityKey    `json:"priority_keys"`
	Cap          SchedCapView     `json:"cap"`
	CPU          SchedCPUView     `json:"cpu"`
	Groups       []SchedGroupView `json:"groups"`
	Batches      []SchedBatchView `json:"batches"`
	Leases       []SchedLeaseView `json:"leases"`
	Classes      []ClassStats     `json:"classes,omitempty"`
	DefaultCost  float64          `json:"default_cost"`
	DefaultBase  float64          `json:"default_cost_declared"`
	DefaultOver  bool             `json:"default_cost_overridden,omitempty"`
}

// SchedCapView describes the scheduler's concurrency count cap.
type SchedCapView struct {
	Limit      int      `json:"limit"`
	Default    int      `json:"default,omitempty"`
	Overridden bool     `json:"overridden,omitempty"`
	Active     int      `json:"active"`
	Waiting    int      `json:"waiting"`
	Holders    []string `json:"holder_ids"`
}

// SchedCPUView describes the scheduler's CPU budget and host load reading.
type SchedCPUView struct {
	Budget       float64  `json:"budget"`
	Declared     float64  `json:"declared,omitempty"`
	Overridden   bool     `json:"overridden,omitempty"`
	Reserved     float64  `json:"reserved"`
	Measured     float64  `json:"measured"`
	OverBudget   bool     `json:"over_budget"`
	Waiting      int      `json:"waiting"`
	Holders      []string `json:"holder_ids"`
	HostBusy     float64  `json:"host_busy"`
	HostCPUs     int      `json:"host_cpus"`
	HostRunnable int      `json:"host_runnable"`
	HostError    string   `json:"host_error,omitempty"`
}

// SchedGroupView describes one concurrency group and its active/waiting leases.
type SchedGroupView struct {
	Name       string   `json:"name"`
	Limit      int      `json:"limit"`
	Declared   int      `json:"declared"`
	Overridden bool     `json:"overridden,omitempty"`
	Active     int      `json:"active"`
	Waiting    int      `json:"waiting"`
	Holders    []string `json:"holder_ids"`
	WaitingIDs []string `json:"waiting_ids"`
}

// SchedBatchView describes one open batch and its member lease IDs.
type SchedBatchView struct {
	Key     string     `json:"key"`
	Holders []string   `json:"holders"`
	Waiting []string   `json:"waiting"`
	Closes  *time.Time `json:"closes,omitempty"`
}

// SchedWaitView summarizes why a queued lease has not started without duplicating holder IDs.
type SchedWaitView struct {
	Kind     string `json:"kind"`
	Key      string `json:"key"`
	Holders  int    `json:"holders"`
	Position int    `json:"position"`
	Reason   string `json:"reason"`
}

// SchedLeaseView is one holding or waiting lease in SchedulerLoadView.
type SchedLeaseView struct {
	ID         string             `json:"id"`
	Kind       string             `json:"kind"`
	Class      string             `json:"class,omitempty"`
	Title      string             `json:"title,omitempty"`
	Group      string             `json:"group,omitempty"`
	Batch      string             `json:"batch,omitempty"`
	Holding    bool               `json:"holding"`
	Since      time.Time          `json:"since"`
	Priority   map[string]float64 `json:"priority,omitempty"`
	Cost       float64            `json:"cost"`
	CPUs       *float64           `json:"cpus,omitempty"`
	CPUSeconds float64            `json:"cpu_seconds,omitempty"`
	Revoked    string             `json:"revoked,omitempty"`
	Wait       *SchedWaitView     `json:"wait,omitempty"`
}

// LoadView builds a SchedulerLoadView directly from the scheduler's live status and CPU report.
func (s *Scheduler) LoadView() SchedulerLoadView {
	return buildSchedulerLoadView(s.Status(), s.Readings(), s.Classes(), nil)
}

// SchedulerLoadView builds a SchedulerLoadView enriched with task titles from the store.
func (s *Server) SchedulerLoadView() SchedulerLoadView {
	st := s.SchedulerStatus()
	reading := s.Readings()
	classes := s.sched.Classes()
	titles := map[string]string{}
	s.store.Read(func() {
		for _, li := range st.Holding {
			if j := s.store.held(li.ID); j != nil {
				titles[li.ID] = jobLabel(j)
			}
		}
		for _, li := range st.Waiting {
			if j := s.store.held(li.ID); j != nil {
				titles[li.ID] = jobLabel(j)
			}
		}
	})
	return buildSchedulerLoadView(st, reading, classes, titles)
}

func buildSchedulerLoadView(st SchedulerStatus, reading CPUReport, classes []ClassStats, titles map[string]string) SchedulerLoadView {
	doc := SchedulerLoadView{
		PriorityKeys: st.PriorityKeys,
		Cap: SchedCapView{
			Limit:      st.MaxConcurrent,
			Default:    st.MaxConcurrentDeclared,
			Overridden: st.MaxConcurrentOverride != nil,
			Active:     st.Running,
			Holders:    []string{},
		},
		CPU: SchedCPUView{
			Budget:       st.Budget,
			Declared:     st.BudgetDeclared,
			Overridden:   st.BudgetOverride != nil,
			Reserved:     st.Reserved,
			Measured:     reading.Measured,
			OverBudget:   reading.OverBudget,
			Holders:      []string{},
			HostBusy:     reading.HostBusy,
			HostCPUs:     reading.HostCPUs,
			HostRunnable: reading.HostRunnable,
			HostError:    reading.HostError,
		},
		Groups:      []SchedGroupView{},
		Batches:     []SchedBatchView{},
		Leases:      []SchedLeaseView{},
		Classes:     classes,
		DefaultCost: st.DefaultCost,
		DefaultBase: st.DefaultCostDeclared,
		DefaultOver: st.DefaultCostOverride != nil,
	}
	if doc.PriorityKeys == nil {
		doc.PriorityKeys = []PriorityKey{}
	}
	groups := map[string]*SchedGroupView{}
	for _, g := range st.Groups {
		groups[g.Name] = &SchedGroupView{
			Name:       g.Name,
			Limit:      g.Limit,
			Declared:   g.Declared,
			Overridden: g.Override != nil,
			Active:     g.Active,
			Waiting:    g.Waiting,
			Holders:    []string{},
			WaitingIDs: []string{},
		}
	}
	for _, b := range st.Batches {
		doc.Batches = append(doc.Batches, SchedBatchView{
			Key: b.Key, Holders: b.Holding, Waiting: b.Waiting, Closes: b.Closes,
		})
	}
	addLease := func(li LeaseInfo, holding bool) {
		kind := "task"
		if li.GroupOnly {
			kind = "group_only"
		}
		v := SchedLeaseView{
			ID:         li.ID,
			Kind:       kind,
			Class:      li.Class,
			Title:      titles[li.ID],
			Group:      li.Group,
			Batch:      li.Batch,
			Holding:    holding,
			Since:      li.Since,
			Priority:   li.Priority,
			Cost:       li.Cost,
			CPUSeconds: li.CPUSeconds,
			Revoked:    li.Revoked,
		}
		if cpus, ok := reading.Jobs[li.ID]; ok {
			v.CPUs = &cpus
		} else if li.CPUs > 0 {
			cpus := li.CPUs
			v.CPUs = &cpus
		}
		if li.Wait != nil {
			v.Wait = &SchedWaitView{
				Kind:     li.Wait.Kind,
				Key:      li.Wait.Key,
				Holders:  len(li.Wait.Holders),
				Position: li.Wait.Position,
				Reason:   li.Wait.Reason,
			}
		}
		doc.Leases = append(doc.Leases, v)
		if g := groups[li.Group]; g != nil {
			if holding {
				g.Holders = append(g.Holders, li.ID)
			} else {
				g.WaitingIDs = append(g.WaitingIDs, li.ID)
			}
		}
		if holding && !li.GroupOnly {
			doc.Cap.Holders = append(doc.Cap.Holders, li.ID)
			doc.CPU.Holders = append(doc.CPU.Holders, li.ID)
		}
		if !holding && li.Wait != nil {
			switch li.Wait.Kind {
			case WaitCap:
				doc.Cap.Waiting++
			case WaitCPU:
				doc.CPU.Waiting++
			}
		}
	}
	for _, li := range st.Holding {
		addLease(li, true)
	}
	for _, li := range st.Waiting {
		addLease(li, false)
	}
	for _, g := range groups {
		doc.Groups = append(doc.Groups, *g)
	}
	sort.Slice(doc.Groups, func(i, k int) bool { return doc.Groups[i].Name < doc.Groups[k].Name })
	return doc
}

// dashboardJob is the per-task snapshot served by GET /api/dashboard.
type dashboardJob struct {
	ID            string         `json:"id"`
	Name          string         `json:"name,omitempty"`
	State         State          `json:"state"`
	Terminal      bool           `json:"terminal"`
	Depth         int            `json:"depth"`
	Inbox         string         `json:"inbox,omitempty"`
	Command       []string       `json:"command,omitempty"`
	Dir           string         `json:"dir,omitempty"`
	Deps          []string       `json:"deps,omitempty"`
	Inputs        []string       `json:"inputs,omitempty"`
	Outputs       []string       `json:"outputs,omitempty"`
	Key           string         `json:"key,omitempty"`
	Identity      string         `json:"identity,omitempty"`
	CacheOf       string         `json:"cache_of,omitempty"`
	Attempts      int            `json:"attempts"`
	ExitCode      int            `json:"exit_code"`
	Error         string         `json:"error,omitempty"`
	Outcome       string         `json:"outcome,omitempty"`
	Created       time.Time      `json:"created"`
	Started       time.Time      `json:"started,omitzero"`
	Finished      time.Time      `json:"finished,omitzero"`
	LogBytes      int64          `json:"log_bytes"`
	CPUSeconds    float64        `json:"cpu_seconds,omitempty"`
	PolicyCost    float64        `json:"policy_cost,omitempty"`
	Mechanisms    string         `json:"mechanisms,omitempty"`
	Waits         []string       `json:"waits,omitempty"`
	Artifacts     []Artifact     `json:"artifacts,omitempty"`
	MonitorKey    string         `json:"monitor_key,omitempty"`
	MonitorStatus *MonitorStatus `json:"monitor_status,omitempty"`
}

type dashboardMonitor struct {
	ID          string         `json:"id"`
	Name        string         `json:"name,omitempty"`
	State       State          `json:"state"`
	Line        string         `json:"line"`
	WaitingJobs []string       `json:"waiting_jobs"`
	Error       string         `json:"error,omitempty"`
	Status      *MonitorStatus `json:"monitor_status,omitempty"`
}

type dashboardSnapshot struct {
	OK            bool               `json:"ok"`
	Now           time.Time          `json:"now"`
	Stats         Stats              `json:"stats"`
	Scheduler     SchedulerStatus    `json:"scheduler"`
	SchedulerView SchedulerLoadView  `json:"scheduler_view"`
	Summary       string             `json:"summary"`
	Jobs          []dashboardJob     `json:"jobs"`
	Monitors      []dashboardMonitor `json:"monitors"`
	Graph         JobGraph           `json:"graph"`
	Occupancy     []OccupancyBucket  `json:"occupancy,omitempty"`
}

// apiDashboard answers GET /api/dashboard with one focused-polling snapshot.
func (s *Server) apiDashboard(w http.ResponseWriter, r *http.Request) {
	waits, runs := s.explain()
	jobs := s.List()
	monitors := s.MonitorViews()
	snap := dashboardSnapshot{
		OK:            true,
		Now:           time.Now().UTC(),
		Stats:         s.Stats(),
		Scheduler:     s.SchedulerStatus(),
		SchedulerView: s.SchedulerLoadView(),
		Summary:       summarize(runs, waits),
		Jobs:          make([]dashboardJob, 0, len(jobs)),
		Monitors:      make([]dashboardMonitor, 0, len(monitors)),
		Graph:         s.Graph(),
	}
	if r.URL.Query().Get("occupancy") == "1" {
		snap.Occupancy = s.Occupancy()
	}
	s.store.Read(func() {
		children := Children(jobs)
		depths := depthsFrom(jobs, children)
		for _, j := range jobs {
			dj := dashboardJob{
				ID:         j.ID,
				Name:       j.Name,
				State:      j.State,
				Terminal:   j.State.Terminal(),
				Depth:      depths[j.ID],
				Inbox:      j.Inbox,
				Command:    append([]string(nil), j.Command...),
				Dir:        j.Dir,
				Deps:       append([]string(nil), j.Deps...),
				Inputs:     append([]string(nil), j.Inputs...),
				Outputs:    append([]string(nil), j.Outputs...),
				Key:        j.Key,
				Identity:   j.Identity,
				CacheOf:    j.CacheOf,
				Attempts:   j.Attempts,
				ExitCode:   j.ExitCode,
				Error:      j.Error,
				Outcome:    j.Outcome,
				Created:    j.Created,
				Started:    j.Started,
				Finished:   j.Finished,
				LogBytes:   j.LogBytes,
				CPUSeconds: j.CPUSeconds,
				PolicyCost: j.Policy.Cost,
				Mechanisms: enabledMechanisms(j.Policy),
				Artifacts:  append([]Artifact(nil), j.Artifacts...),
			}
			if j.Monitor != nil {
				dj.MonitorKey = j.Monitor.Key()
			}
			if j.MonitorStatus != nil {
				ms := *j.MonitorStatus
				dj.MonitorStatus = &ms
			}
			for _, wt := range waits[j.ID] {
				dj.Waits = append(dj.Waits, wt.Detail)
			}
			snap.Jobs = append(snap.Jobs, dj)
		}
		for _, m := range monitors {
			dm := dashboardMonitor{
				ID:          m.ID,
				Name:        m.Name,
				State:       m.State,
				Line:        m.Line,
				WaitingJobs: append([]string(nil), m.Waiting...),
				Error:       m.Error,
			}
			if m.MonitorStatus != nil {
				ms := *m.MonitorStatus
				dm.Status = &ms
			}
			snap.Monitors = append(snap.Monitors, dm)
		}
	})
	body, err := json.Marshal(snap)
	if err != nil {
		s.writeJSONStatus(w, http.StatusInternalServerError, Failure(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(body)
}

type logChunksResponse struct {
	OK         bool       `json:"ok"`
	Chunks     []LogChunk `json:"chunks"`
	Offset     int64      `json:"offset"`
	NextOffset int64      `json:"next_offset"`
	TotalBytes int64      `json:"total_bytes"`
	HasStderr  bool       `json:"has_stderr"`
	State      State      `json:"state"`
	Terminal   bool       `json:"terminal"`
	ExitCode   int        `json:"exit_code"`
	Error      string     `json:"error,omitempty"`
}

// apiLogsChunks answers GET /api/jobs/{id}/logs?format=chunks[&stream=all|stdout|stderr].
func (s *Server) apiLogsChunks(w http.ResponseWriter, id string, offset int64, maxBytes int, stream string) {
	j, err := s.Get(id)
	if err != nil {
		resp := Failure(err)
		s.writeJSONStatus(w, statusFor(resp), resp)
		return
	}
	res, err := s.store.ReadLogChunks(id, offset, maxBytes, stream)
	if err != nil {
		resp := Failure(err)
		s.writeJSONStatus(w, statusFor(resp), resp)
		return
	}
	out := logChunksResponse{
		OK:         true,
		Chunks:     res.Chunks,
		Offset:     res.Offset,
		NextOffset: res.NextOffset,
		TotalBytes: res.TotalBytes,
		HasStderr:  res.HasStderr,
	}
	s.store.Read(func() {
		out.State = j.State
		out.Terminal = j.State.Terminal()
		out.ExitCode = j.ExitCode
		out.Error = j.Error
	})
	body, err := json.Marshal(out)
	if err != nil {
		s.writeJSONStatus(w, http.StatusInternalServerError, Failure(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(body)
}
