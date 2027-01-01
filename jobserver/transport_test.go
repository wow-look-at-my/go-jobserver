package jobserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAPIHandleAnswersEveryOperation(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	resp := srv.Handle(Request{Op: OpEnqueue, Spec: &Spec{Command: []string{"x"}, Draft: true}})
	require.True(t, resp.OK, resp.Error)
	id := resp.Job.ID

	require.True(t, srv.Handle(Request{Op: OpGet, ID: id}).OK)
	require.True(t, srv.Handle(Request{Op: OpActivate, ID: id}).OK)
	waitState(t, srv, id, StateCompleted)
	require.True(t, srv.Handle(Request{Op: OpLogs, ID: id}).OK)
	require.True(t, srv.Handle(Request{Op: OpList}).OK)
	require.True(t, srv.Handle(Request{Op: OpStats}).OK)
	require.True(t, srv.Handle(Request{Op: OpPause}).OK)
	require.True(t, srv.Handle(Request{Op: OpResume}).OK)
	require.True(t, srv.Handle(Request{Op: OpInterruptAll}).OK)

	bad := srv.Handle(Request{Op: "nonsense"})
	assert.False(t, bad.OK)
	assert.Contains(t, bad.Error, "unknown op")
	noSpec := srv.Handle(Request{Op: OpEnqueue})
	assert.False(t, noSpec.OK)
	missing := srv.Handle(Request{Op: OpGet, ID: "ghost"})
	assert.False(t, missing.OK)
}

func TestHTTPTransport(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	body, err := json.Marshal(Spec{Command: []string{"x"}, Draft: true})
	require.NoError(t, err)
	res, err := http.Post(front.URL+"/api/jobs", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	var created Response
	require.NoError(t, json.NewDecoder(res.Body).Decode(&created))
	res.Body.Close()
	require.True(t, created.OK, created.Error)
	require.Equal(t, http.StatusOK, res.StatusCode)

	// A bare argv array is accepted too.
	res, err = http.Post(front.URL+"/api/jobs", "application/json", bytes.NewReader([]byte(`["y"]`)))
	require.NoError(t, err)
	var second Response
	require.NoError(t, json.NewDecoder(res.Body).Decode(&second))
	res.Body.Close()
	require.True(t, second.OK, second.Error)
	require.Equal(t, []string{"y"}, second.Job.Command)

	// The generic endpoint takes a request envelope.
	reqBody, err := json.Marshal(Request{Op: OpActivate, ID: created.Job.ID})
	require.NoError(t, err)
	res, err = http.Post(front.URL+"/api/activate", "application/json", bytes.NewReader(reqBody))
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
	waitState(t, srv, created.Job.ID, StateCompleted)

	res, err = http.Get(front.URL + "/api/jobs")
	require.NoError(t, err)
	var listed Response
	require.NoError(t, json.NewDecoder(res.Body).Decode(&listed))
	res.Body.Close()
	assert.Len(t, listed.Jobs, 2)

	res, err = http.Get(front.URL + "/api/jobs/" + created.Job.ID + "/logs")
	require.NoError(t, err)
	log, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Empty(t, log)

	res, err = http.Get(front.URL + "/api/stats")
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)

	res, err = http.Get(front.URL + "/api/jobs/ghost")
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusNotFound, res.StatusCode)

	res, err = http.Get(front.URL + "/")
	require.NoError(t, err)
	page, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.Contains(t, string(page), "go-jobserver")
	assert.Contains(t, string(page), created.Job.ID)
	assert.Contains(t, string(page), "</html>", "the dashboard rendered only part of the page")

	res, err = http.Get(front.URL + "/job/" + created.Job.ID)
	require.NoError(t, err)
	detail, _ := io.ReadAll(res.Body)
	res.Body.Close()
	assert.Contains(t, string(detail), created.Job.ID)
	assert.Contains(t, string(detail), "</html>", "the job page rendered only part of the page")
	assert.Contains(t, string(detail), "completed")
}

func TestStartRefusesASocketPathThePlatformCannotBind(t *testing.T) {
	dir := shortDir(t)
	cfg := DefaultConfig(dir)
	cfg.UnixSocket = filepath.Join(dir, strings.Repeat("x", 200), "go-jobserver.sock")
	cfg.HTTPAddr = ""
	cfg.IPC = false
	srv, err := New(cfg)
	require.NoError(t, err)
	err = srv.Start()
	require.Error(t, err)
	require.Contains(t, err.Error(), "unix socket path")
	require.Contains(t, err.Error(), "-no-socket")
	srv.Close()

	// The same daemon starts once the socket has a path the platform allows.
	cfg.UnixSocket = filepath.Join(dir, "js.sock")
	srv2, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, srv2.Start())
	require.NoError(t, srv2.Close())
}

func TestHTTPRejectsAnEmptyBody(t *testing.T) {
	srv := newTestServer(t, nil)
	front := httptest.NewServer(srv.Mux())
	defer front.Close()
	res, err := http.Post(front.URL+"/api/jobs", "application/json", bytes.NewReader(nil))
	require.NoError(t, err)
	defer res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)
}

func TestClientOverTheUnixSocket(t *testing.T) {
	dir := shortDir(t)
	srv := newTestServer(t, func(c *Config) {
		c.Dir = dir
		c.UnixSocket = filepath.Join(dir, "go-jobserver.sock")
		c.Runner = &fakeRunner{}
	})
	require.FileExists(t, filepath.Join(dir, "go-jobserver.sock"))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Dial(ctx, srv.Config())
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Ping(ctx))

	resp, err := c.Enqueue(ctx, Spec{Command: []string{"x"}, Draft: true})
	require.NoError(t, err)
	require.True(t, resp.OK, resp.Error)
	_, err = c.Do(ctx, Request{Op: OpActivate, ID: resp.Job.ID})
	require.NoError(t, err)
	done, err := c.Wait(ctx, resp.Job.ID, 10*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, StateCompleted, done.State)

	logs, err := c.Logs(ctx, resp.Job.ID, 0, 1<<20)
	require.NoError(t, err)
	assert.True(t, logs.OK)
}

func TestClientOverIPC(t *testing.T) {
	dir := t.TempDir()
	srv := newTestServer(t, func(c *Config) {
		c.Dir = dir
		c.IPC = true
		c.IPCName = IPCName(dir)
		c.Runner = &fakeRunner{}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Dial(ctx, srv.Config())
	require.NoError(t, err)
	require.NotNil(t, c.ipc, "the client did not use the ipc service")
	defer c.Close()

	resp, err := c.Enqueue(ctx, Spec{Command: []string{"x"}})
	require.NoError(t, err)
	require.True(t, resp.OK, resp.Error)
	done, err := c.Wait(ctx, resp.Job.ID, 10*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, StateCompleted, done.State)

	stats, err := c.Do(ctx, Request{Op: OpStats})
	require.NoError(t, err)
	require.True(t, stats.OK)
	assert.Equal(t, 1, stats.Stats.Total)
}

func TestDialReportsAMissingDaemon(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := Dial(ctx, Config{Dir: dir, IPC: true, IPCName: "go-jobserver-no-such-daemon-" + nameSuffix(dir)})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNoDaemon)
}

func TestCommandSpecDecodesEachForm(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		want    []string
		title   string
		wantErr bool
	}{
		{"json spec", `{"title":"t","command":["make","-j4"],"draft":true}`, []string{"make", "-j4"}, "t", false},
		{"json array", `["ls","-l"]`, []string{"ls", "-l"}, "", false},
		{"json string", `"echo quoted"`, []string{"echo", "quoted"}, "", false},
		{"no command", `{"title":"x"}`, nil, "x", false},
		{"bad json", `{"command":`, nil, "", true},
		{"bad array", `[1]`, nil, "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var spec CommandSpec
			err := json.Unmarshal([]byte(c.body), &spec)
			if c.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.want, spec.Command)
			assert.Equal(t, c.title, spec.Title)
		})
	}
	var line CommandSpec
	require.NoError(t, line.UnmarshalText([]byte("  echo hi\n")))
	assert.Equal(t, []string{"echo", "hi"}, line.Command)
	require.NoError(t, line.UnmarshalText([]byte("   ")))
	assert.Empty(t, line.Command)
}

func TestDefaultInboxRefusesASpecWithNoCommand(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	_, err := srv.DefaultInbox().AddTask(&CommandSpec{TaskSpec: TaskSpec{Title: "x"}})
	assert.ErrorIs(t, err, ErrNoCommand)
}

func TestDecodeSpec(t *testing.T) {
	spec, err := decodeSpec([]byte(`{"command":["a"]}`))
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, spec.Command)
	spec, err = decodeSpec([]byte(`["b"]`))
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, spec.Command)
	spec, err = decodeSpec([]byte("c d\n"))
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, spec.Command)
	_, err = decodeSpec(nil)
	assert.Error(t, err)
	_, err = decodeSpec([]byte("   \n"))
	assert.Error(t, err)
}

func TestStatusForMapsErrors(t *testing.T) {
	assert.Equal(t, http.StatusOK, statusFor(Response{OK: true}))
	assert.Equal(t, http.StatusNotFound, statusFor(Failure(ErrNotFound)))
	assert.Equal(t, http.StatusBadRequest, statusFor(Failure(ErrNoCommand)))
	assert.Equal(t, http.StatusInternalServerError, statusFor(Failure(io.EOF)))
}

func TestPageHelpers(t *testing.T) {
	assert.Equal(t, "-", shortTime(time.Time{}))
	assert.NotEqual(t, "-", shortTime(time.Now()))
	assert.Equal(t, "-", shortDuration(0))
	assert.Equal(t, "5ms", shortDuration(5*time.Millisecond))
	assert.Equal(t, "-", elapsed(&Job{}))
	running := elapsed(&Job{Started: time.Now()})
	assert.NotEqual(t, "-", running)
	assert.Contains(t, running, "running")
	done := elapsed(&Job{Started: time.Now().Add(-time.Second), Finished: time.Now()})
	assert.Contains(t, done, "s")
}

func TestHTTPPostCrossOriginRejected(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	req, err := http.NewRequest(http.MethodPost, front.URL+"/api/jobs", bytes.NewReader([]byte(`["echo","x"]`)))
	require.NoError(t, err)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	req.Header.Set("Origin", "https://evil.example")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusForbidden, res.StatusCode)
}

func TestHTTPInterruptAndValidationRoutes(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	front := httptest.NewServer(srv.Mux())
	defer front.Close()

	// POST /api/interrupt with empty body interrupts all.
	res, err := http.Post(front.URL+"/api/interrupt", "application/json", nil)
	require.NoError(t, err)
	var resp Response
	require.NoError(t, json.NewDecoder(res.Body).Decode(&resp))
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.True(t, resp.OK)

	// POST /api/interrupt/{id} interrupts one draft job.
	j, _, err := srv.Enqueue(Spec{Command: []string{"true"}, Draft: true})
	require.NoError(t, err)
	res, err = http.Post(front.URL+"/api/interrupt/"+j.ID, "application/json", nil)
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusOK, res.StatusCode)

	// Mismatched op on POST /api/<op> is rejected.
	res, err = http.Post(front.URL+"/api/stats", "application/json", bytes.NewReader([]byte(`{"op":"pause"}`)))
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)

	res, err = http.Get(front.URL + "/api/jobs/" + j.ID + "/logs?offset=-1")
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)

	res, err = http.Get(front.URL + "/api/jobs/" + j.ID + "/logs?max=abc")
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)

	// statusFor maps step and wait errors.
	assert.Equal(t, http.StatusNotFound, statusFor(Failure(ErrNoStep)))
	assert.Equal(t, http.StatusConflict, statusFor(Failure(ErrAllOpen)))
}

func TestDecodeSpecStrictAndCommandString(t *testing.T) {
	spec, err := decodeSpec([]byte(`{"command":"echo hi","draft":true}`))
	require.NoError(t, err)
	assert.Equal(t, []string{"echo", "hi"}, spec.Command)
	assert.True(t, spec.Draft)

	for _, bad := range []string{`{"command":`, `[1]`, `[]`, `{}`} {
		_, err := decodeSpec([]byte(bad))
		assert.Error(t, err, "input %s should fail", bad)
	}
}

func TestListenUnixRefusesNonSocketFile(t *testing.T) {
	path := filepath.Join(shortDir(t), "keep.txt")
	require.NoError(t, os.WriteFile(path, []byte("precious"), 0o644))
	ln, err := listenUnix(path)
	require.Error(t, err)
	assert.Nil(t, ln)
	assert.Contains(t, err.Error(), "not a socket")
	got, rerr := os.ReadFile(path)
	require.NoError(t, rerr)
	assert.Equal(t, "precious", string(got))
}

func TestDialFallsBackToIPCOnStaleSocket(t *testing.T) {
	dir := shortDir(t)
	srv := newTestServer(t, func(c *Config) {
		c.Dir = dir
		c.UnixSocket = ""
		c.IPC = true
		c.IPCName = IPCName(dir)
		c.Runner = &fakeRunner{}
	})
	stale := filepath.Join(dir, "stale.sock")
	require.NoError(t, os.WriteFile(stale, []byte("not a socket"), 0o600))

	cfg := srv.Config()
	cfg.UnixSocket = stale
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, cfg)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Ping(ctx))
}

func TestInvalidJobIDRejected(t *testing.T) {
	srv := newTestServer(t, func(c *Config) { c.Runner = &fakeRunner{} })
	for _, bad := range []string{"../escape", "a/b", "a\\b", "bad\nid"} {
		_, _, err := srv.Enqueue(Spec{ID: bad, Command: []string{"true"}})
		assert.ErrorIs(t, err, ErrBadState, "Enqueue %q", bad)
		_, err = srv.store.ReadLog(bad, 0, 100)
		assert.ErrorIs(t, err, ErrBadState, "ReadLog %q", bad)
		_, err = srv.store.LogWriter(bad)
		assert.ErrorIs(t, err, ErrBadState, "LogWriter %q", bad)
		err = srv.store.RemoveLog(bad)
		assert.ErrorIs(t, err, ErrBadState, "RemoveLog %q", bad)
	}
}
