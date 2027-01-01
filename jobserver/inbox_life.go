// Consumer binding, task cancellation and inbox shutdown.

package jobserver

import (
	"crypto/rand"
	"encoding/hex"
)

// bind attaches a new consumer under name. The one loses every task it held.
func (c *inboxCore) bind(name string) Consumer {
	var b [8]byte
	_, _ = rand.Read(b[:])
	who := Consumer("c-" + hex.EncodeToString(b[:]))
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ""
	}
	lost := c.dropConsumerLocked()
	c.consumer, c.consumerName = who, clip(name)
	c.signal()
	c.mu.Unlock()
	c.failLost(lost)
	c.s.Wake()
	return who
}

// unbind detaches a consumer. Its checked-out tasks fail. Its queued tasks stay for the next consumer.
func (c *inboxCore) unbind(who Consumer) error {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrStopped
	}
	if who == "" || c.consumer != who {
		c.mu.Unlock()
		return ErrNotConsumer
	}
	lost := c.dropConsumerLocked()
	c.consumer, c.consumerName = "", ""
	c.signal()
	c.mu.Unlock()
	c.failLost(lost)
	return nil
}

// dropConsumerLocked gives back every lease the consumer's tasks held, and returns the checked-out ones. Caller holds c.mu.
func (c *inboxCore) dropConsumerLocked() []*grant {
	if c.consumer == "" {
		return nil
	}
	clear(c.held)
	for id, e := range c.leasing {
		e.cancel()
		delete(c.leasing, id)
	}
	for id, g := range c.admitted {
		g.lease.Release()
		delete(c.admitted, id)
	}
	var lost []*grant
	for id, g := range c.out {
		if g.consumer == c.consumer {
			lost = append(lost, g)
			delete(c.out, id)
		}
	}
	return lost
}

func (c *inboxCore) failLost(lost []*grant) {
	for _, g := range lost {
		if g.timer != nil {
			g.timer.Stop()
		}
		c.s.settle(g.id, g.lease)
		c.s.finish(g.id, StateFailed, -1, msgConsumerGone, nil, -1)
	}
	if len(lost) > 0 {
		c.s.Wake()
	}
}

// forgetQueued drops a queued or admitted task without disturbing a running or checked-out one.
// It reports true when the task is already checked out or running.
func (c *inboxCore) forgetQueued(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.out[id] != nil {
		return true
	}
	delete(c.held, id)
	if e, ok := c.leasing[id]; ok {
		e.cancel()
		delete(c.leasing, id)
	}
	if g := c.admitted[id]; g != nil {
		g.lease.Release()
		delete(c.admitted, id)
	}
	return false
}

// forget drops a task from every live set, and reports whether a Run call still owns it. A Run call records its own end.
func (c *inboxCore) forget(id string) (running bool) {
	c.mu.Lock()
	delete(c.held, id)
	if e, ok := c.leasing[id]; ok {
		e.cancel()
		delete(c.leasing, id)
	}
	if g := c.admitted[id]; g != nil {
		g.lease.Release()
		delete(c.admitted, id)
	}
	g := c.out[id]
	if g != nil && c.run != nil {
		c.mu.Unlock()
		g.cancel()
		return true
	}
	delete(c.out, id)
	c.mu.Unlock()
	if g != nil {
		if g.timer != nil {
			g.timer.Stop()
		}
		c.s.settle(id, g.lease)
	}
	return false
}

// close lets go of every lease and Run call, and records nothing. The next open of the inbox decides about the tasks.
func (c *inboxCore) close() {
	c.mu.Lock()
	c.closing = true
	clear(c.held)
	for id, e := range c.leasing {
		e.cancel()
		delete(c.leasing, id)
	}
	for id, g := range c.admitted {
		g.lease.Release()
		delete(c.admitted, id)
	}
	out := make([]*grant, 0, len(c.out))
	for id, g := range c.out {
		out = append(out, g)
		if c.run == nil {
			delete(c.out, id)
		}
	}
	c.consumer, c.consumerName = "", ""
	c.signal()
	c.mu.Unlock()
	for _, g := range out {
		if c.run != nil {
			g.cancel()
			continue
		}
		if g.timer != nil {
			g.timer.Stop()
		}
		g.lease.Release()
	}
	c.runs.Wait()
}

// stopAll cancels every task the inbox holds and waits for its Run calls.
func (c *inboxCore) stopAll() {
	c.mu.Lock()
	ids := make([]string, 0, len(c.leasing)+len(c.admitted)+len(c.out))
	for id := range c.leasing {
		ids = append(ids, id)
	}
	for id := range c.admitted {
		ids = append(ids, id)
	}
	for id := range c.out {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		if !c.forget(id) {
			c.s.finishIfLive(id, StateCancelled, msgCancelled)
		}
	}
	c.runs.Wait()
}
