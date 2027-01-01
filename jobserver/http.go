// HTTP routes, listeners, and JSON API handlers.

package jobserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/wow-look-at-my/router"
)

// maxRequestBody bounds the size of one JSON or spec POST body.
const maxRequestBody = 4 << 20

// sameOriginAuth rejects cross-origin browser requests on mutating routes.
type sameOriginAuth struct {
	cop *http.CrossOriginProtection
}

func (a *sameOriginAuth) Authorize(w http.ResponseWriter, r *http.Request) bool {
	if err := a.cop.Check(r); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return false
	}
	return true
}

// Mux returns the HTTP routes the dashboard and the JSON API answer on.
func (s *Server) Mux() *router.Router {
	r := router.New()
	sameOrigin := &sameOriginAuth{cop: http.NewCrossOriginProtection()}
	r.Register(sameOrigin)
	r.HandleFunc("GET /{$}", router.Allow, s.pageDashboard)
	r.HandleFunc("GET /job/{id}", router.Allow, s.pageJob)
	r.HandleFunc("GET /assets/", router.Allow, s.serveAsset)
	r.HandleFunc("GET /api/dashboard", router.Allow, s.apiDashboard)
	r.HandleFunc("GET /api/jobs", router.Allow, s.apiList)
	r.HandleFunc("POST /api/jobs", sameOrigin, s.apiEnqueue)
	r.HandleFunc("POST /api/interrupt", sameOrigin, s.apiInterrupt)
	r.HandleFunc("POST /api/interrupt/{id}", sameOrigin, s.apiInterruptID)
	r.HandleFunc("POST /api/", sameOrigin, s.apiCall)
	r.HandleFunc("GET /api/jobs/{id}", router.Allow, s.apiGet)
	r.HandleFunc("GET /api/jobs/{id}/logs", router.Allow, s.apiLogs)
	r.HandleFunc("GET /api/stats", router.Allow, s.apiStats)
	r.HandleFunc("GET /api/limits", router.Allow, s.apiGetLimits)
	r.HandleFunc("POST /api/limits", sameOrigin, s.apiSetLimits)
	r.HandleFunc("PATCH /api/limits", sameOrigin, s.apiSetLimits)
	r.HandleFunc("PUT /api/limits", sameOrigin, s.apiSetLimits)
	s.viewRoutes(r)
	return r
}

// Timeouts on a client.
var (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = time.Minute
	httpIdleTimeout       = 2 * time.Minute
)

// newHTTPServer builds the server that both the TCP and the file socket run.
func (s *Server) newHTTPServer() *http.Server {
	return &http.Server{
		Handler:           s.Mux(),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
}

// startHTTP listens on the configured address.
func (s *Server) startHTTP() error {
	if s.cfg.HTTPAddr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("go-jobserver: http: %w", err)
	}
	srv := s.newHTTPServer()
	s.addCloser(&httpServer{ln: ln, srv: srv})
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.cfg.Logf("go-jobserver: http: %v", err)
		}
	}()
	s.cfg.Logf("go-jobserver: dashboard on http://%s", ln.Addr())
	return nil
}

// startUnix serves the same routes over a file socket.
func (s *Server) startUnix() error {
	if s.cfg.UnixSocket == "" {
		return nil
	}
	if n := len(s.cfg.UnixSocket); n > unixPathLimit {
		return fmt.Errorf("go-jobserver: unix socket path is %d bytes and %s allows %d: pass --socket with a shorter path, or --no-socket to use the ipc service", n, runtime.GOOS, unixPathLimit)
	}
	if err := os.MkdirAll(filepath.Dir(s.cfg.UnixSocket), 0o700); err != nil {
		return err
	}
	ln, err := listenUnix(s.cfg.UnixSocket)
	if err != nil {
		return err
	}
	srv := s.newHTTPServer()
	s.addCloser(&unixServer{ln: ln, srv: srv})
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.cfg.Logf("go-jobserver: unix: %v", err)
		}
	}()
	s.cfg.Logf("go-jobserver: socket %s", s.cfg.UnixSocket)
	return nil
}

// listenUnix binds a file socket, clearing a leftover one that refuses connections.
// A live daemon's socket, an inaccessible socket, or a non-socket file is left alone and reported.
func listenUnix(path string) (net.Listener, error) {
	ln, err := net.Listen("unix", path)
	if err == nil {
		if cerr := os.Chmod(path, 0o600); cerr != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, cerr)
		}
		return ln, nil
	}
	if !isAddrInUse(err) {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, err)
	}
	info, lerr := os.Lstat(path)
	if lerr != nil {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, lerr)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: path exists and is not a socket", path)
	}
	conn, derr := net.DialTimeout("unix", path, time.Second)
	if derr == nil {
		conn.Close()
		return nil, fmt.Errorf("go-jobserver: unix socket %s: another daemon is listening", path)
	}
	if !isConnRefused(derr) {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, derr)
	}
	if rerr := os.Remove(path); rerr != nil {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: stale and %w", path, rerr)
	}
	ln, err = net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, err)
	}
	if cerr := os.Chmod(path, 0o600); cerr != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("go-jobserver: unix socket %s: %w", path, cerr)
	}
	return ln, nil
}

func isAddrInUse(err error) bool {
	return errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EADDRINUSE) || strings.Contains(err.Error(), "address already in use")
}

func isConnRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || strings.Contains(err.Error(), "connection refused")
}

// httpServer closes a TCP listener and its server.
type httpServer struct {
	ln  net.Listener
	srv *http.Server
}

func (h *httpServer) Close() error {
	_ = h.srv.Close()
	if err := h.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// unixServer closes a file socket and its server. Closing the Unix listener unlinks the socket file.
type unixServer struct {
	ln  net.Listener
	srv *http.Server
}

func (u *unixServer) Close() error {
	_ = u.srv.Close()
	if err := u.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// apiList answers GET /api/jobs.
func (s *Server) apiList(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, Response{OK: true, Jobs: s.List()})
}

// apiGet answers GET /api/jobs/{id}.
func (s *Server) apiGet(w http.ResponseWriter, r *http.Request) {
	j, err := s.Get(r.PathValue("id"))
	if err != nil {
		s.writeJSONStatus(w, http.StatusNotFound, Failure(err))
		return
	}
	s.writeJSON(w, Response{OK: true, Job: j})
}

// apiLogs answers GET /api/jobs/{id}/logs, honoring ?offset= and ?max=.
func (s *Server) apiLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var offset int64
	if raw := q.Get("offset"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			s.writeJSONStatus(w, http.StatusBadRequest, Failure(fmt.Errorf("%w: invalid offset %q", ErrBadState, raw)))
			return
		}
		offset = n
	}
	var max int
	if raw := q.Get("max"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			s.writeJSONStatus(w, http.StatusBadRequest, Failure(fmt.Errorf("%w: invalid max %q", ErrBadState, raw)))
			return
		}
		max = n
	}
	if q.Get("format") == "chunks" {
		stream := q.Get("stream")
		if stream != "" && stream != "all" && stream != StreamStdout && stream != StreamStderr {
			s.writeJSONStatus(w, http.StatusBadRequest, Failure(fmt.Errorf("%w: invalid stream %q", ErrBadState, stream)))
			return
		}
		s.apiLogsChunks(w, r.PathValue("id"), offset, max, stream)
		return
	}
	out, err := s.Logs(r.PathValue("id"), offset, max)
	if err != nil {
		resp := Failure(err)
		s.writeJSONStatus(w, statusFor(resp), resp)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Write(out)
}

// apiStats answers GET /api/stats.
func (s *Server) apiStats(w http.ResponseWriter, r *http.Request) {
	st := s.Stats()
	s.writeJSON(w, Response{OK: true, Stats: &st})
}

// apiGetLimits answers GET /api/limits.
func (s *Server) apiGetLimits(w http.ResponseWriter, r *http.Request) {
	st := s.SchedulerStatus()
	s.writeJSON(w, Response{OK: true, Scheduler: &st})
}

// apiSetLimits answers POST, PATCH and PUT /api/limits with either a request envelope or a flat LimitsUpdate body.
func (s *Server) apiSetLimits(w http.ResponseWriter, r *http.Request) {
	body, status, err := readBody(w, r)
	if err != nil {
		s.writeJSONStatus(w, status, badRequestResp(err))
		return
	}
	req, err := decodeLimitsRequest(body)
	if err != nil {
		s.writeJSONStatus(w, http.StatusBadRequest, badRequestResp(err))
		return
	}
	resp := s.HandleContext(r.Context(), req)
	s.writeJSONStatus(w, statusFor(resp), resp)
}

func badRequestResp(err error) Response {
	return Response{OK: false, Error: err.Error(), Code: CodeBadRequest}
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, err
		}
		return nil, http.StatusBadRequest, err
	}
	return body, 0, nil
}

// apiEnqueue answers POST /api/jobs with a job spec in the body.
func (s *Server) apiEnqueue(w http.ResponseWriter, r *http.Request) {
	body, status, err := readBody(w, r)
	if err != nil {
		s.writeJSONStatus(w, status, badRequestResp(err))
		return
	}
	spec, err := decodeSpec(body)
	if err != nil {
		s.writeJSONStatus(w, http.StatusBadRequest, badRequestResp(err))
		return
	}
	resp := s.HandleContext(r.Context(), Request{Op: OpEnqueue, Spec: spec})
	s.writeJSONStatus(w, statusFor(resp), resp)
}

// apiInterrupt answers POST /api/interrupt: an empty body interrupts all jobs; a JSON request names one job or op.
func (s *Server) apiInterrupt(w http.ResponseWriter, r *http.Request) {
	body, status, err := readBody(w, r)
	if err != nil {
		s.writeJSONStatus(w, status, badRequestResp(err))
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		resp := s.HandleContext(r.Context(), Request{Op: OpInterruptAll})
		s.writeJSONStatus(w, statusFor(resp), resp)
		return
	}
	var req Request
	if err := json.Unmarshal(trimmed, &req); err != nil {
		s.writeJSONStatus(w, http.StatusBadRequest, badRequestResp(err))
		return
	}
	if req.Op != "" && req.Op != OpInterrupt && req.Op != OpInterruptAll {
		s.writeJSONStatus(w, http.StatusBadRequest, Failure(fmt.Errorf("%w: body op %q does not match route %q", ErrBadState, req.Op, OpInterrupt)))
		return
	}
	if req.Op == "" {
		if req.ID == "" {
			req.Op = OpInterruptAll
		} else {
			req.Op = OpInterrupt
		}
	}
	resp := s.HandleContext(r.Context(), req)
	s.writeJSONStatus(w, statusFor(resp), resp)
}

// apiInterruptID answers POST /api/interrupt/{id}.
func (s *Server) apiInterruptID(w http.ResponseWriter, r *http.Request) {
	resp := s.HandleContext(r.Context(), Request{Op: OpInterrupt, ID: r.PathValue("id")})
	s.writeJSONStatus(w, statusFor(resp), resp)
}

// apiCall answers POST /api/<op> with either a request envelope or an empty body.
func (s *Server) apiCall(w http.ResponseWriter, r *http.Request) {
	op := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/"), "/")
	if strings.Contains(op, "/") {
		s.writeJSONStatus(w, http.StatusNotFound, Response{OK: false, Error: fmt.Sprintf("go-jobserver: no route %s", r.URL.Path), Code: CodeNotFound})
		return
	}
	body, status, err := readBody(w, r)
	if err != nil {
		s.writeJSONStatus(w, status, badRequestResp(err))
		return
	}
	req := Request{Op: op}
	if len(bytes.TrimSpace(body)) > 0 {
		var bodyReq Request
		if err := json.Unmarshal(body, &bodyReq); err != nil {
			s.writeJSONStatus(w, http.StatusBadRequest, badRequestResp(err))
			return
		}
		if bodyReq.Op != "" && op != "" && bodyReq.Op != op {
			s.writeJSONStatus(w, http.StatusBadRequest, Failure(fmt.Errorf("%w: body op %q does not match route %q", ErrBadState, bodyReq.Op, op)))
			return
		}
		req = bodyReq
	}
	if req.Op == "" {
		req.Op = op
	}
	resp := s.HandleContext(r.Context(), req)
	s.writeJSONStatus(w, statusFor(resp), resp)
}

// decodeSpec accepts a Spec object, a bare argv array, or a command line.
func decodeSpec(body []byte) (*Spec, error) {
	text := bytes.TrimSpace(body)
	if len(text) == 0 {
		return nil, fmt.Errorf("go-jobserver: empty job body")
	}
	if text[0] == '{' {
		type plain Spec
		var raw struct {
			plain
			Command json.RawMessage `json:"command"`
		}
		if err := json.Unmarshal(text, &raw); err != nil {
			return nil, err
		}
		argv, err := decodeCommand(raw.Command)
		if err != nil {
			return nil, err
		}
		spec := Spec(raw.plain)
		spec.Command = argv
		if len(spec.Command) == 0 {
			return nil, fmt.Errorf("go-jobserver: body carries no command")
		}
		return &spec, nil
	}
	if text[0] == '[' {
		var argv []string
		if err := json.Unmarshal(text, &argv); err != nil {
			return nil, err
		}
		if len(argv) == 0 {
			return nil, fmt.Errorf("go-jobserver: body carries no command")
		}
		return &Spec{Command: argv}, nil
	}
	// A plain text body is a command line.
	if argv := splitCommand(string(text)); len(argv) > 0 {
		return &Spec{Command: argv}, nil
	}
	return nil, fmt.Errorf("go-jobserver: body carries no command")
}

// statusFor maps a failed response to an HTTP status.
func statusFor(resp Response) int {
	if resp.OK {
		return http.StatusOK
	}
	switch resp.Code {
	case CodeNotFound, CodeNoStep:
		return http.StatusNotFound
	case CodeBadRequest:
		return http.StatusBadRequest
	case CodeNotConsumer, CodeNotRunning, CodeStopped, CodeAllOpen:
		return http.StatusConflict
	}
	return http.StatusInternalServerError
}

func (s *Server) writeJSON(w http.ResponseWriter, resp Response) {
	s.writeJSONStatus(w, statusFor(resp), resp)
}

// writeJSONStatus encodes resp under the store's read lock, because its jobs are the store's records. It writes the
// bytes after the lock, so a slow client holds no lock.
func (s *Server) writeJSONStatus(w http.ResponseWriter, status int, resp Response) {
	body, err := s.encode(resp)
	if err != nil {
		status = http.StatusInternalServerError
		body, _ = json.Marshal(Failure(err))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		s.cfg.Logf("go-jobserver: write a response: %v", err)
	}
}

// encode renders a response as JSON under the store's read lock.
func (s *Server) encode(resp Response) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	var err error
	s.store.Read(func() { err = enc.Encode(resp) })
	return buf.Bytes(), err
}
