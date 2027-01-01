// inboxCore holds the live state of one named inbox: its leases, its consumer and its checked-out tasks.

package jobserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/wow-look-at-my/go-jobserver/priority"
)

// runFunc runs one task spec and returns its result, as JSON.
type runFunc func(ctx context.Context, spec json.RawMessage) (json.RawMessage, error)

// inboxCore holds the live state of one named inbox. The store holds its tasks.
type inboxCore struct {
	s    *Server
	name string
	keys *priority.Keys
	rank int
	// run is nil for an inbox whose consumer takes its tasks.
	run runFunc

	mu       sync.Mutex
	consumer Consumer
	// consumerName is the name the bound consumer gave to Bind. Each task it takes keeps the name.
	consumerName string
	// leasing holds the tasks that wait for admission, admitted the ones a consumer has not taken, and out the checked-out ones.
	leasing  map[string]leasingEntry
	admitted map[string]*grant
	out      map[string]*grant
	// held holds the tasks that gave back their lease to a better queued task. offer skips them until Take clears the set.
	held map[string]bool
	// avail is closed and replaced when leasing or admitted grows or the consumer changes.
	avail chan struct{}
	runs  sync.WaitGroup
	// closing stops a Run call that ends from recording its end, so the next open resumes the task.
	closing bool
	// isDefault marks the default inbox. The server's executor runs each task it admits.
	isDefault bool
	hooks     inboxHooks
}

type leasingEntry struct {
	cancel context.CancelFunc
	g      *grant
}

// inboxHooks are the optional parts of an inbox that shape its leases.
type inboxHooks struct {
	// leaseFor builds the lease request of a task. Nil uses the task's name and policy. The core sets the ID.
	leaseFor func(j *Job) (LeaseRequest, error)
	// onQueue hears where a task waits for admission, and a zero QueueState once it is admitted.
	onQueue func(id string, q QueueState)
}

// pending reports whether a task waits for admission or holds a slot in the inbox.
func (c *inboxCore) pending(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, leasing := c.leasing[id]
	return leasing || c.admitted[id] != nil || c.out[id] != nil
}

// withdraw cancels every request for admission and releases unstarted admitted leases.
// The tasks stay queued, and the next offer asks again.
func (c *inboxCore) withdraw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, e := range c.leasing {
		e.cancel()
		delete(c.leasing, id)
	}
	for id, g := range c.admitted {
		g.lease.Release()
		delete(c.admitted, id)
	}
}

// grant is one admitted task.
type grant struct {
	id       string
	lease    *Lease
	prio     priority.MultiPriority
	created  time.Time
	spec     json.RawMessage
	timeout  time.Duration
	consumer Consumer
	cancel   context.CancelFunc
	timer    *time.Timer
}

func newInboxCore(s *Server, name string, keys *priority.Keys, rank int, run runFunc) *inboxCore {
	return &inboxCore{s: s, name: name, keys: keys, rank: rank, run: run,
		leasing: map[string]leasingEntry{}, admitted: map[string]*grant{}, out: map[string]*grant{},
		held: map[string]bool{}, avail: make(chan struct{})}
}

// signal wakes every Take that waits. Caller holds c.mu.
func (c *inboxCore) signal() {
	close(c.avail)
	c.avail = make(chan struct{})
}

// offer asks for admission of a task whose trigger fired. A consumer inbox asks only while a consumer is bound.
func (c *inboxCore) offer(j *Job) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || (c.run == nil && c.consumer == "" && !c.isDefault) {
		return
	}
	if _, ok := c.leasing[j.ID]; ok {
		return
	}
	if c.admitted[j.ID] != nil || c.out[j.ID] != nil || c.held[j.ID] {
		return
	}
	var (
		values map[string]int
		req    LeaseRequest
	)
	c.s.store.Read(func() {
		values = j.Priority
		req = LeaseRequest{ID: j.ID, Class: j.Name, Fallback: []string{"inbox:" + c.name}, Policy: j.Policy.clone()}
		if c.isDefault {
			req = c.s.leaseFor(j)
		}
	})
	prio, err := c.keys.FromValues(values)
	if err != nil {
		c.s.finish(j.ID, StateFailed, -1, err.Error(), nil, -1)
		return
	}
	switch {
	case c.isDefault:
	case c.hooks.leaseFor != nil:
		shaped, err := c.hooks.leaseFor(j)
		if err != nil {
			c.s.finish(j.ID, StateFailed, -1, "the lease request: "+err.Error(), nil, -1)
			return
		}
		shaped.ID = j.ID
		if shaped.Class == "" {
			shaped.Class = req.Class
		}
		if shaped.Fallback == nil {
			shaped.Fallback = req.Fallback
		}
		req = shaped
	}
	ctx, cancel := context.WithCancel(context.Background())
	g := &grant{id: j.ID, prio: prio, created: j.Created, spec: j.Spec, timeout: j.Timeout}
	c.leasing[j.ID] = leasingEntry{cancel: cancel, g: g}
	if c.run == nil && !c.isDefault {
		c.signal()
	}
	notify := c.queueNotifier(g.id)
	order := &leaseOrder{keys: c.keys, prio: g.prio, rank: c.rank, arrival: g.created.UnixNano()}
	// The request joins the queue here, in the order of the offers. A free slot goes to the task offered first.
	l, err := c.s.sched.enqueue(req, order, notify)
	c.runs.Add(1)
	go c.acquire(ctx, g, l, err, notify)
}

// queueNotifier returns the function that records where a task waits for admission. The scheduler calls it under its
// lock, so it must not take c.mu.
func (c *inboxCore) queueNotifier(id string) func(QueueState) {
	var recorded QueueState
	var recordedAt time.Time
	told := false
	return func(q QueueState) {
		now := time.Now()
		if told && q.Kind == recorded.Kind && q.Key == recorded.Key && q.Reason == recorded.Reason && now.Sub(recordedAt) < queueReasonRefresh {
			if c.hooks.onQueue != nil {
				c.hooks.onQueue(id, q)
			}
			return
		}
		told, recorded, recordedAt = true, q, now
		if err := c.s.store.QueueWait(id, q); err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrNotRunning) {
			c.s.cfg.Logf("go-jobserver: ERROR: inbox %s: record the queue wait of %s: %v", c.name, id, err)
		}
		if c.hooks.onQueue != nil {
			c.hooks.onQueue(id, q)
		}
	}
}

// acquire waits for the admission of a lease that offer enqueued, and hands the task to its runner or its consumer.
// err is the error of the enqueue.
func (c *inboxCore) acquire(ctx context.Context, g *grant, l *Lease, err error, notify func(QueueState)) {
	defer c.runs.Done()
	if err == nil {
		l, err = c.s.sched.wait(ctx, l)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, live := c.leasing[g.id]
	if !live || ctx.Err() != nil {
		if l != nil {
			l.Release()
		}
		return
	}
	cancel := entry.cancel
	delete(c.leasing, g.id)
	if err != nil {
		cancel()
		switch {
		case errors.Is(err, ErrDuplicateLease):
			// An earlier offer of the task still leaves the queue. The next tick offers it again.
			c.s.Wake()
		case !errors.Is(err, ErrSchedulerClosed):
			// The scheduler refuses this request every time, such as one naming an undeclared group.
			c.s.cfg.Logf("go-jobserver: ERROR: inbox %s: admit %s: %v", c.name, g.id, err)
			c.s.finish(g.id, StateFailed, -1, "admission: "+err.Error(), nil, -1)
		}
		return
	}
	g.lease = l
	if st, ok := c.s.store.stateOf(g.id); !ok || st != StateActive || c.s.store.Paused() {
		cancel()
		l.Release()
		c.s.Wake()
		return
	}
	notify(QueueState{})
	if c.isDefault {
		cancel()
		// dispatch takes the lease. It runs under c.mu, so no tick offers the task again before it shows as running.
		c.s.dispatch(g.id, l)
		return
	}
	if c.run == nil {
		cancel()
		c.admitted[g.id] = g
		c.signal()
		return
	}
	started, serr := c.s.store.startIfActive(g.id)
	if serr != nil || !started {
		cancel()
		l.Release()
		return
	}
	g.cancel = cancel
	c.out[g.id] = g
	c.runs.Add(1)
	ctx = context.WithValue(ctx, leaseCtxKey{}, l)
	go c.runTask(context.WithValue(ctx, taskCtxKey{}, newTask(localNamed{Server: c.s, c: c}, g.id)), g)
}

// runTask runs one task through the inbox's Run and records the outcome.
func (c *inboxCore) runTask(ctx context.Context, g *grant) {
	defer c.runs.Done()
	defer c.s.Wake()
	parent := ctx
	var stop context.CancelFunc
	if g.timeout > 0 {
		ctx, stop = context.WithTimeout(ctx, g.timeout)
	}
	go func() {
		select {
		case <-g.lease.Revoked():
			g.cancel()
		case <-ctx.Done():
		}
	}()
	result, err := c.run(ctx, g.spec)
	timedOut := parent.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded)
	canceled := ctx.Err() != nil
	if stop != nil {
		stop()
	}
	revoked := g.lease.RevokeReason()
	c.mu.Lock()
	_, still := c.out[g.id]
	delete(c.out, g.id)
	closing := c.closing
	c.mu.Unlock()
	c.s.settle(g.id, g.lease)
	defer g.cancel()
	if !still || (closing && canceled) {
		return
	}
	switch {
	case revoked != "":
		c.s.finish(g.id, StateFailed, -1, "revoked by the scheduler: "+revoked, nil, -1)
	case timedOut:
		c.s.finish(g.id, StateFailed, -1, msgTimedOut, nil, -1)
	case canceled:
		c.s.finish(g.id, StateCancelled, -1, msgCancelled, nil, -1)
	default:
		c.s.settleTask(g.id, result, err)
	}
}

// checkedOut returns a task the consumer holds. Caller holds c.mu.
func (c *inboxCore) checkedOut(who Consumer, id string) (*grant, error) {
	if who == "" || c.consumer != who {
		return nil, ErrNotConsumer
	}
	g := c.out[id]
	if g == nil || g.consumer != who {
		return nil, fmt.Errorf("%w: %s", ErrNotRunning, id)
	}
	return g, nil
}

// started names the process a consumer runs a task in, so the governor can measure and control it.
func (c *inboxCore) started(who Consumer, id string, pid int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, err := c.checkedOut(who, id)
	if err != nil {
		return err
	}
	g.lease.AttachProcess(pid)
	return nil
}

// done settles a checked-out task.
func (c *inboxCore) done(who Consumer, id string, result json.RawMessage, taskErr error) error {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrStopped
	}
	g, err := c.checkedOut(who, id)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	delete(c.out, id)
	c.mu.Unlock()
	if g.timer != nil {
		g.timer.Stop()
	}
	c.s.settle(id, g.lease)
	c.s.settleTask(id, result, taskErr)
	c.s.Wake()
	return nil
}

// expire fails a checked-out task whose timeout passed.
func (c *inboxCore) expire(id string) {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	g := c.out[id]
	if g == nil {
		c.mu.Unlock()
		return
	}
	delete(c.out, id)
	c.runs.Add(1)
	c.mu.Unlock()
	defer c.runs.Done()
	c.s.settle(id, g.lease)
	c.s.finish(id, StateFailed, -1, msgTimedOut, nil, -1)
	c.s.Wake()
}

// leaseCtxKey carries the lease a Run call runs under.
type leaseCtxKey struct{}

// LeaseFromContext returns the lease a Run method runs under, from the context it got. It is nil for another context.
func LeaseFromContext(ctx context.Context) *Lease {
	l, _ := ctx.Value(leaseCtxKey{}).(*Lease)
	return l
}
