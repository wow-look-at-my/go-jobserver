// TaskSpec is what to do. Adding it to an inbox makes a Task.

package jobserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
)

// TaskSpec is what to do. Adding it to an inbox makes a Task. Embed it to carry more fields.
type TaskSpec struct {
	Title       string        `json:"title"`
	Description string        `json:"description,omitempty"`
	Timeout     time.Duration `json:"timeout,omitempty"` // zero: none
}

// iSpec is the constraint for a spec type. Only a type that embeds TaskSpec has the spec method.
type iSpec interface{ spec() *TaskSpec }

func (s *TaskSpec) spec() *TaskSpec { return s }

// TaskState is where a task stands.
type TaskState uint8

const (
	// Queued is a task that waits on its trigger, on admission or on a consumer.
	Queued TaskState = iota
	// Running is a task that runs, or that a consumer holds.
	Running
	// Succeeded is a task that ended with no error.
	Succeeded
	// Failed is a task that ended with an error.
	Failed
	// Cancelled is a task that was cancelled, or whose trigger can no longer fire.
	Cancelled
)

// String names the state.
func (s TaskState) String() string {
	switch s {
	case Queued:
		return "queued"
	case Running:
		return "running"
	case Succeeded:
		return "succeeded"
	case Failed:
		return "failed"
	case Cancelled:
		return "cancelled"
	}
	return "unknown"
}

// taskStateOf maps a job state to a task state.
func taskStateOf(st State) TaskState {
	switch st {
	case StateRunning:
		return Running
	case StateCompleted, StateCached:
		return Succeeded
	case StateFailed:
		return Failed
	case StateCancelled, StateBlocked:
		return Cancelled
	}
	return Queued
}

// TaskError says why a task did not succeed. Err is set when State is Failed.
type TaskError struct {
	State   TaskState
	Message string
	Err     error
}

// Error renders the state and the message.
func (e *TaskError) Error() string { return e.State.String() + ": " + e.Message }

// Unwrap returns the error the task failed with.
func (e *TaskError) Unwrap() error { return e.Err }

// Trigger kinds name what a triggered task waits for.
const (
	triggerSuccess = "success"
	triggerFail    = "fail"
	triggerEnded   = "ended"
)

// Consumer is the handle of the consumer bound to an inbox.
type Consumer string

var (
	// ErrNotConsumer is returned for a call through a consumer that is not the bound now.
	ErrNotConsumer = errors.New("jobserver: not the bound consumer")
	// ErrNotRunning is returned for a Done or a Started on a task that is no longer checked out.
	ErrNotRunning = errors.New("jobserver: task is not running")
	// ErrInboxExists is returned for a second inbox with a name that is in use.
	ErrInboxExists = errors.New("jobserver: inbox name is in use")
	// ErrStopped is returned for a task added after Stop.
	ErrStopped = errors.New("jobserver: server is stopped")
	// ErrBadInbox is returned for an inbox type that is not valid.
	ErrBadInbox = errors.New("jobserver: bad inbox type")
)

// Messages for the ways a task ends that are not its own result.
const (
	msgConsumerGone = "the consumer went away"
	msgTimedOut     = "timed out"
	msgCancelled    = "cancelled"
	msgDrained      = "drained"
	msgNeverFires   = "the trigger can no longer fire"
	msgInboxGone    = "its inbox was not opened again within the retention period"
)

// taskBackend is what a Task reads and controls its job through: the local server or a client.
type taskBackend interface {
	job(id string) (*Job, error)
	waitJob(ctx context.Context, id string) (*Job, error)
	cancel(id string) error
	errOf(id string) error
}

// localRecords is the part of a backend in this process: it hands out a task's record and reads it under the store lock.
type localRecords interface {
	liveRecord(id string) *Job
	readRecord(rec *Job, fn func(j *Job))
	waitRecord(ctx context.Context, rec *Job) (*Job, error)
	recordDetails(inbox string, rec *Job) (*TaskDetails, error)
}

// Task is one task in an inbox. It is not generic, so a task from any inbox can trigger a task in any other.
type Task struct {
	ID string
	b  taskBackend
	// rec is the task's record in this process. A prune drops it from the store, and this pointer keeps it readable.
	rec *Job
}

// newTask makes the handle of a task. A local backend gives it the task's record.
func newTask(b taskBackend, id string) *Task {
	t := &Task{ID: id, b: b}
	if l, ok := b.(localRecords); ok {
		t.rec = l.liveRecord(id)
	}
	return t
}

// job returns the task's job: the record when the task has one, else the job the backend reads by ID.
func (t *Task) job() (*Job, error) {
	if t.rec != nil {
		return t.rec, nil
	}
	return t.b.job(t.ID)
}

// read runs fn on j. A record of this process is read under the store lock. A job a client decoded is its own.
func (t *Task) read(j *Job, fn func(j *Job)) {
	if l, ok := t.b.(localRecords); ok {
		l.readRecord(j, fn)
		return
	}
	fn(j)
}

// waitJob blocks until the task's job ends.
func (t *Task) waitJob(ctx context.Context) (*Job, error) {
	if t.rec != nil {
		return t.b.(localRecords).waitRecord(ctx, t.rec)
	}
	return t.b.waitJob(ctx, t.ID)
}

// State returns the task's state now. A task the backend cannot read is Failed.
func (t *Task) State() TaskState {
	j, err := t.job()
	if err != nil {
		return Failed
	}
	var st State
	t.read(j, func(j *Job) { st = j.State })
	return taskStateOf(st)
}

// Cancel cancels the task, queued or running.
func (t *Task) Cancel() error { return t.b.cancel(t.ID) }

// Wait blocks until the task ends. The error is nil on success.
func (t *Task) Wait(ctx context.Context) *TaskError {
	j, err := t.waitJob(ctx)
	if err != nil {
		return &TaskError{State: Failed, Message: err.Error(), Err: err}
	}
	return t.errorOf(j)
}

// errorOf is the TaskError of an ended job, or nil when it succeeded.
func (t *Task) errorOf(j *Job) *TaskError {
	var (
		state State
		msg   string
		err   error
	)
	t.read(j, func(j *Job) { state, msg, err = j.State, j.Error, j.err })
	st := taskStateOf(state)
	switch st {
	case Succeeded:
		return nil
	case Failed:
		if err == nil {
			err = t.b.errOf(t.ID)
		}
		if err == nil {
			err = errors.New(msg)
		}
		return &TaskError{State: st, Message: msg, Err: err}
	}
	return &TaskError{State: st, Message: msg}
}

// CommandSpec is a task of the default inbox: a command the Runner runs.
type CommandSpec struct {
	TaskSpec
	ID      string   `json:"id,omitempty"`
	Command []string `json:"command"`
	Deps    []string `json:"deps,omitempty"`
	Inputs  []string `json:"inputs,omitempty"`
	Outputs []string `json:"outputs,omitempty"`
	Env     []string `json:"env,omitempty"`
	Dir     string   `json:"dir,omitempty"`
	Key     string   `json:"key,omitempty"`
	// Draft creates the task held until Activate.
	Draft bool `json:"draft,omitempty"`
	// Force skips the dedup lookup.
	Force  bool      `json:"force,omitempty"`
	Policy JobPolicy `json:"policy,omitzero"`
}

// CommandResult is what a command task left.
type CommandResult struct {
	ExitCode  int        `json:"exit_code"`
	Artifacts []Artifact `json:"artifacts,omitempty"`
	LogBytes  int64      `json:"log_bytes"`
	// CacheOf names the task whose outputs this reused.
	CacheOf string `json:"cache_of,omitempty"`
}

// decodeCommand reads a command field encoded as either a JSON string array or a single command line string.
func decodeCommand(raw json.RawMessage) ([]string, error) {
	text := bytes.TrimSpace(raw)
	if len(text) == 0 || bytes.Equal(text, []byte("null")) {
		return nil, nil
	}
	if text[0] == '"' {
		var line string
		if err := json.Unmarshal(text, &line); err != nil {
			return nil, err
		}
		return splitCommand(line), nil
	}
	var argv []string
	if err := json.Unmarshal(text, &argv); err != nil {
		return nil, err
	}
	return argv, nil
}

// UnmarshalJSON reads a spec object, an argv array, or a string that holds a command line.
func (c *CommandSpec) UnmarshalJSON(b []byte) error {
	text := bytes.TrimSpace(b)
	if len(text) > 0 && text[0] == '[' {
		var argv []string
		if err := json.Unmarshal(text, &argv); err != nil {
			return err
		}
		*c = CommandSpec{Command: argv}
		return nil
	}
	if len(text) > 0 && text[0] == '"' {
		var line string
		if err := json.Unmarshal(text, &line); err != nil {
			return err
		}
		return c.UnmarshalText([]byte(line))
	}
	type plain CommandSpec
	var raw struct {
		plain
		Command json.RawMessage `json:"command"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	argv, err := decodeCommand(raw.Command)
	if err != nil {
		return err
	}
	*c = CommandSpec(raw.plain)
	c.Command = argv
	return nil
}

// UnmarshalText reads a command line. Whitespace separates the words.
func (c *CommandSpec) UnmarshalText(text []byte) error {
	*c = CommandSpec{Command: splitCommand(string(text))}
	return nil
}

// toSpec is the job spec of a command task.
func (c *CommandSpec) toSpec() Spec {
	return Spec{ID: c.ID, Name: c.Title, Command: c.Command, Deps: c.Deps, Inputs: c.Inputs, Outputs: c.Outputs,
		Env: c.Env, Dir: c.Dir, Key: c.Key, Draft: c.Draft, Force: c.Force, Policy: c.Policy}
}

// commandSpecOf rebuilds the command spec of a default task. For a record of this process, the caller holds the store's read lock.
func commandSpecOf(j *Job) *CommandSpec {
	return &CommandSpec{TaskSpec: TaskSpec{Title: j.Name, Description: j.Description, Timeout: j.Timeout},
		ID: j.ID, Command: j.Command, Deps: j.Deps, Inputs: j.Inputs, Outputs: j.Outputs, Env: j.Env,
		Dir: j.Dir, Key: j.Key, Draft: j.State == StateDraft, Force: j.Force, Policy: j.Policy}
}

// resultOf is the result JSON of an ended job.
func resultOf(j *Job) json.RawMessage {
	if j.Inbox != "" {
		return j.Result
	}
	b, _ := json.Marshal(CommandResult{ExitCode: j.ExitCode, Artifacts: j.Artifacts, LogBytes: j.LogBytes, CacheOf: j.CacheOf})
	return b
}

// specOf is the spec JSON of a job.
func specOf(j *Job) json.RawMessage {
	if j.Inbox != "" {
		return j.Spec
	}
	b, _ := json.Marshal(commandSpecOf(j))
	return b
}
