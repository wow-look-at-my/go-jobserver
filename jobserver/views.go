// The views that answer "what runs, what watches, and why does this wait": the task graph, the monitors, the waits.

package jobserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"

	"github.com/wow-look-at-my/router"
)

// GraphNode is one task in the graph view.
type GraphNode struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	// Kind is "monitor" for a monitor task, "job" for a task of the default inbox, and the inbox name otherwise.
	Kind  string `json:"kind"`
	State State  `json:"state"`
	// Waiting says what the job waits on, one line per wait. It is empty for a job that runs or has ended.
	Waiting []string `json:"waiting,omitempty"`
	// Status is a monitor's last check, in words.
	Status string `json:"status,omitempty"`
}

// GraphEdge runs from a dependency to the job that waits for it.
type GraphEdge struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Label string `json:"label"`
}

// JobGraph is every job, every dependency, and the summary line.
type JobGraph struct {
	Summary string      `json:"summary"`
	Nodes   []GraphNode `json:"nodes"`
	Edges   []GraphEdge `json:"edges"`
}

// Graph returns the whole job graph with each node's waits.
func (s *Server) Graph() JobGraph { return s.graph((*Store).jobsLocked) }

// OpenGraph is Graph over the tasks memory holds: the open tasks, the ended
// tasks they depend on, and the tasks a caller waits on.
func (s *Server) OpenGraph() JobGraph {
	return s.graph(func(st *Store) []*Job { return SortedJobs(st.memJobs()) })
}

func (s *Server) graph(read func(*Store) []*Job) JobGraph {
	in := s.waitInputs()
	var ex explained
	g := JobGraph{Nodes: []GraphNode{}, Edges: []GraphEdge{}}
	s.store.Read(func() {
		ex = s.explainLocked(in)
		jobs := SortedJobs(read(s.store))
		byID := Index(jobs)
		for _, j := range jobs {
			n := GraphNode{ID: j.ID, Label: jobLabel(j), Kind: "job", State: j.State}
			switch {
			case j.Monitor != nil:
				n.Kind, n.Label, n.Status = "monitor", j.Monitor.Key(), monitorLine(j)
			case j.Inbox != "":
				n.Kind = j.Inbox
			}
			g.Nodes = append(g.Nodes, n)
			for _, d := range j.Deps {
				label := "before"
				switch dep, ok := byID[d]; {
				case ok && dep.Monitor != nil:
					label = "gates"
				case j.Trigger != "":
					label = "on " + j.Trigger
				}
				g.Edges = append(g.Edges, GraphEdge{From: d, To: j.ID, Label: label})
			}
		}
	})
	waits := ex.finish()
	for i := range g.Nodes {
		for _, w := range waits[g.Nodes[i].ID] {
			g.Nodes[i].Waiting = append(g.Nodes[i].Waiting, w.Detail)
		}
	}
	g.Summary = summarize(ex.running, waits)
	return g
}

// MonitorView is one monitor and the jobs that wait on it.
type MonitorView struct {
	*Job
	// Waiting are the unfinished jobs that depend on this monitor.
	Waiting []string `json:"waiting_jobs"`
	// Line is where the monitor stands, in one line.
	Line string `json:"line"`
}

// MonitorViews returns every monitor, watching ones first, each with the jobs that wait on it. It reads the monitor
// tasks and the open tasks in one pass under the store lock. Job is the store's record: read it inside Read.
func (s *Server) MonitorViews() []MonitorView {
	var out []MonitorView
	s.store.Read(func() {
		// A task that waits on a monitor has not ended, so memory holds it.
		children := Children(SortedJobs(s.store.memJobs()))
		for _, j := range s.store.inboxLocked(MonitorInboxName, 0) {
			if j.Monitor == nil {
				continue
			}
			v := MonitorView{Job: j, Line: monitorLine(j), Waiting: []string{}}
			for _, c := range children[j.ID] {
				if child := s.store.jobs[c]; child != nil && !child.State.Terminal() {
					v.Waiting = append(v.Waiting, c)
				}
			}
			out = append(out, v)
		}
		sort.SliceStable(out, func(i, k int) bool {
			return !out[i].State.Terminal() && out[k].State.Terminal()
		})
	})
	return out
}

// viewRoutes adds the view routes to the HTTP API.
func (s *Server) viewRoutes(r *router.Router) {
	r.HandleFunc("GET /api/graph", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		g := s.Graph()
		s.writeJSON(w, Response{OK: true, Graph: &g, Summary: g.Summary})
	})
	r.HandleFunc("GET /api/monitors", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		s.writeJSON(w, s.HandleContext(r.Context(), Request{Op: OpMonitors}))
	})
	r.HandleFunc("GET /api/kinds", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		s.writeJSON(w, s.HandleContext(r.Context(), Request{Op: OpKinds}))
	})
	r.HandleFunc("GET /api/why/{id}", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		resp := s.HandleContext(r.Context(), Request{Op: OpWhy, ID: r.PathValue("id")})
		s.writeJSONStatus(w, statusFor(resp), resp)
	})
	r.HandleFunc("GET /api/scheduler", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		s.writeJSON(w, s.HandleContext(r.Context(), Request{Op: OpScheduler}))
	})
	r.HandleFunc("GET /api/scheduler-load", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		body, err := json.Marshal(s.SchedulerLoadView())
		if err != nil {
			s.writeJSONStatus(w, http.StatusInternalServerError, Failure(err))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	})
	r.HandleFunc("GET /api/occupancy", router.Allow, func(w http.ResponseWriter, r *http.Request) {
		s.writeJSON(w, s.HandleContext(r.Context(), Request{Op: OpOccupancy}))
	})
}

// watchResponse runs Watch for a remote caller.
func (s *Server) watchResponse(spec MonitorSpec, title string) Response {
	t, existing, err := s.Watch(spec, title)
	if err != nil {
		return Failure(err)
	}
	j, err := s.Get(t.ID)
	if err != nil {
		return Failure(err)
	}
	return Response{OK: true, Job: j, Existing: existing}
}

// handleView answers the view ops and the watch ops. It reports false for any other op.
func (s *Server) handleView(req Request) (Response, bool) {
	switch req.Op {
	case OpMonitors:
		waits, runs := s.explain()
		return Response{OK: true, Monitors: s.MonitorViews(), Summary: summarize(runs, waits)}, true
	case OpKinds:
		return Response{OK: true, Kinds: s.MonitorKinds()}, true
	case OpWhy:
		ws, err := s.Why(req.ID)
		if err != nil {
			return Failure(err), true
		}
		return Response{OK: true, Waits: ws}, true
	case OpGraph:
		g := s.Graph()
		return Response{OK: true, Graph: &g, Summary: g.Summary}, true
	case OpScheduler:
		st := s.SchedulerStatus()
		return Response{OK: true, Scheduler: &st}, true
	case OpOccupancy:
		return Response{OK: true, Occupancy: s.Occupancy()}, true
	case OpWatch:
		if req.Monitor == nil {
			return Failure(fmt.Errorf("%w: watch needs a monitor", ErrBadState)), true
		}
		return s.watchResponse(*req.Monitor, req.Title), true
	case OpInboxAdd:
		if req.Inbox != MonitorInboxName {
			return Response{}, false
		}
		var m monitorTask
		if err := json.Unmarshal(req.Task, &m); err != nil {
			return Failure(fmt.Errorf("%w: monitor task: %v", ErrBadState, err)), true
		}
		if req.On != "" {
			return Failure(fmt.Errorf("%w: a monitor task takes no trigger", ErrBadState)), true
		}
		return s.watchResponse(m.Monitor, m.Title), true
	}
	return Response{}, false
}
