// Dashboard HTML pages and template helpers.

package jobserver

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"
)

//go:generate sh fetch-snippets.sh -out web/snippets

//go:embed dashboard.html web
var dashboardFiles embed.FS

var assetTypes = map[string]string{
	"dashboard.css": "text/css; charset=utf-8",
	"app.js":        "text/javascript; charset=utf-8",
	"logview.js":    "text/javascript; charset=utf-8",
	"schedview.js":  "text/javascript; charset=utf-8",
}

// serveAsset serves embedded dashboard CSS, ES modules, and build-time fetched js-snippets modules.
func (s *Server) serveAsset(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/assets/")
	ct, ok := assetTypes[name]
	if !ok {
		if !strings.HasPrefix(name, "snippets/") || !strings.HasSuffix(name, ".js") || !fs.ValidPath(name) {
			http.NotFound(w, r)
			return
		}
		ct = "text/javascript; charset=utf-8"
	}
	data, err := dashboardFiles.ReadFile("web/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(data)
}

// pages is parsed once; a parse failure is a build-time mistake, so it panics
// at first use rather than serving a broken page.
var pages = template.Must(template.New("dashboard.html").Funcs(template.FuncMap{
	"short":   shortTime,
	"dur":     shortDuration,
	"elapsed": elapsed,
	"args":    strings.Join,
	"pct":     func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) },
	"num":     func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) },
	"secs":    func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) + " s" },
}).ParseFS(dashboardFiles, "dashboard.html"))

// pageDashboard renders the job table.
func (s *Server) pageDashboard(w http.ResponseWriter, r *http.Request) {
	s.renderPage(w, s.pageData(r))
}

// pageJob renders one job with its output.
func (s *Server) pageJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.Get(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	res, _ := s.store.ReadLogChunks(id, 0, pageLogLimit, "")
	var raw strings.Builder
	for _, c := range res.Chunks {
		raw.WriteString(c.Text)
	}
	s.renderPage(w, pageData{
		Job:        j,
		Output:     raw.String(),
		Chunks:     res.Chunks,
		HasStderr:  res.HasStderr,
		NextOffset: res.NextOffset,
		TotalBytes: res.TotalBytes,
		Truncated:  res.TotalBytes > res.NextOffset,
		Now:        time.Now(),
	})
}

// jobInitPayload is the initial structured log snapshot embedded in /job/{id}.
type jobInitPayload struct {
	Chunks     []LogChunk `json:"chunks"`
	NextOffset int64      `json:"nextOffset"`
	TotalBytes int64      `json:"totalBytes"`
	Terminal   bool       `json:"terminal"`
	State      State      `json:"state"`
}

// renderPage fills the parts of data that read records, and renders the page, under the store's read lock. It writes
// the bytes after the lock, so a slow client holds no lock.
func (s *Server) renderPage(w http.ResponseWriter, data pageData) {
	var buf bytes.Buffer
	var err error
	s.store.Read(func() {
		if data.Job != nil {
			data.Mechanisms = enabledMechanisms(data.Job.Policy)
			if b, merr := json.Marshal(jobInitPayload{
				Chunks:     data.Chunks,
				NextOffset: data.NextOffset,
				TotalBytes: data.TotalBytes,
				Terminal:   data.Job.State.Terminal(),
				State:      data.Job.State,
			}); merr == nil {
				data.JobInit = string(b)
			}
		}
		err = pages.ExecuteTemplate(&buf, "dashboard.html", data)
	})
	if err != nil {
		s.cfg.Logf("go-jobserver: ERROR: render the page: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if _, err := w.Write(buf.Bytes()); err != nil {
		s.cfg.Logf("go-jobserver: write the page: %v", err)
	}
}

// pageLogLimit bounds how much output a job page shows.
const pageLogLimit = 256 << 10

// pageData is what the dashboard template renders.
type pageData struct {
	Stats      Stats
	Scheduler  SchedulerStatus
	Jobs       []*Job
	Job        *Job
	Output     string
	Chunks     []LogChunk
	HasStderr  bool
	NextOffset int64
	TotalBytes int64
	Truncated  bool
	JobInit    string
	Graph      []GraphRow
	Now        time.Time
	Mechanisms string
	// Waits lists what each waiting task waits on, and Summary is the line above the table.
	Waits    map[string][]Wait
	Summary  string
	Monitors []MonitorView
}

// enabledMechanisms names the controls a job turns on.
func enabledMechanisms(p JobPolicy) string {
	var parts []string
	for _, m := range p.Enabled() {
		label := string(m)
		switch m {
		case MechPriority:
			label = fmt.Sprintf("%s nice %d", m, p.Priority.Nice)
		case MechAffinity:
			cpus := joinInts(p.Affinity.CPUs)
			if cpus == "" {
				cpus = "last"
			}
			label = fmt.Sprintf("%s cpus %s", m, cpus)
		}
		parts = append(parts, label)
	}
	return strings.Join(parts, ", ")
}

// GraphRow is one job's place in the dependency order.
type GraphRow struct {
	Job      *Job
	Depth    int
	Children []string
}

// pageData assembles the dashboard's view of the world. It reads the dependencies of the jobs under the store lock.
func (s *Server) pageData(*http.Request) pageData {
	waits, runs := s.explain()
	data := pageData{Stats: s.Stats(), Scheduler: s.SchedulerStatus(), Jobs: s.List(), Now: time.Now(),
		Waits: waits, Summary: summarize(runs, waits), Monitors: s.MonitorViews()}
	s.store.Read(func() {
		children := Children(data.Jobs)
		depths := depthsFrom(data.Jobs, children)
		data.Graph = make([]GraphRow, 0, len(data.Jobs))
		for _, j := range data.Jobs {
			data.Graph = append(data.Graph, GraphRow{Job: j, Depth: depths[j.ID], Children: children[j.ID]})
		}
	})
	return data
}

func shortTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Format("15:04:05")
}

func shortDuration(d time.Duration) string {
	if d <= 0 {
		return "-"
	}
	return d.Round(time.Millisecond).String()
}

// elapsed is how long a job ran, for the pages.
func elapsed(j *Job) string {
	if j.Started.IsZero() {
		return "-"
	}
	if j.Finished.IsZero() {
		return shortDuration(time.Since(j.Started)) + " (running)"
	}
	return shortDuration(j.Finished.Sub(j.Started))
}
