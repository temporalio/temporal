package failpoint

import (
	"context"
	"slices"
	"sync"
)

// Gate holds executions of a failpoint and releases them under the control of a test, one at a time
// or all at once. An execution is held from the moment it arrives until it is released, its context
// ends, or the failpoint is disabled or reconfigured.
type Gate struct {
	mu      sync.Mutex
	pending []*gateWaiter
	// changed is closed and replaced when the held executions change or the gate ends. It wakes WaitBlocked.
	changed chan struct{}
	// held is closed when the gate holds an execution or ends. It is nil until Blocked needs it.
	held chan struct{}
	// closed is set when the failpoint is disabled or reconfigured, which releases the executions.
	closed bool
	// exhausted is set when the failpoint claimed its last fire, so that no execution arrives after
	// the ones that are held.
	exhausted bool
}

type gateWaiter struct {
	ctx    context.Context
	result chan gateResult
}

// gateResult is how an execution leaves the gate. released is set if a release, not the end of the
// context, ended the hold.
type gateResult struct {
	err      error
	released bool
}

// WaitBlocked waits until the gate holds an execution. Executions that were already released do not
// count, so after releasing one, WaitBlocked waits for the next. It returns ErrNotBlocked if no execution
// can arrive any more: the failpoint was disabled or reconfigured, or it fired for the last time and
// the executions it held are gone. It returns ctx.Err() if ctx ends.
func (g *Gate) WaitBlocked(ctx context.Context) error {
	for {
		g.mu.Lock()
		switch {
		case g.liveLocked() > 0:
			g.mu.Unlock()
			return nil
		case g.endedLocked():
			g.mu.Unlock()
			return ErrNotBlocked
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()

		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Blocked returns a channel for a select. It is closed once the gate holds an execution or can receive no
// more: at once if it holds one now or has ended, otherwise when the next execution arrives. Call Blocked
// again to wait for another arrival after releasing, and WaitBlocked to tell the two cases apart.
func (g *Gate) Blocked() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.liveLocked() > 0 || g.endedLocked() {
		return closedChannel
	}
	if g.held == nil {
		g.held = make(chan struct{})
	}
	return g.held
}

var closedChannel = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// UnblockOne releases the longest-waiting execution, so that its call of the failpoint returns err, or
// does nothing if none is held. It does not release the next arrival in advance.
// It reports whether it released an execution.
func (g *Gate) UnblockOne(err error) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.release(1, err)
}

// liveLocked counts the held executions whose context has not ended.
func (g *Gate) liveLocked() int {
	n := 0
	for _, w := range g.pending {
		if w.ctx.Err() == nil {
			n++
		}
	}
	return n
}

// endedLocked reports that no execution can arrive and none is held.
func (g *Gate) endedLocked() bool {
	return g.closed || (g.exhausted && len(g.pending) == 0)
}

func (g *Gate) arrive(ctx context.Context) *gateWaiter {
	g.mu.Lock()
	defer g.mu.Unlock()
	w := &gateWaiter{
		ctx:    ctx,
		result: make(chan gateResult, 1),
	}
	if err := ctx.Err(); err != nil {
		// The execution is over before it is held, so it is never visible to the test.
		w.result <- gateResult{err: err}
		return w
	}
	g.pending = append(g.pending, w)
	g.notify()
	return w
}

// wait holds the execution of w. injected reports that a release gave the execution an error, which is then
// the outcome of the call. A context that ends first returns its error and false.
func (g *Gate) wait(w *gateWaiter) (injected bool, err error) {
	select {
	case r := <-w.result:
		return r.released && r.err != nil, r.err
	case <-w.ctx.Done():
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.removeLocked(w) {
		g.notify()
		return false, w.ctx.Err()
	}
	// Release published the result before removing the waiter from the queue.
	r := <-w.result
	return r.released && r.err != nil, r.err
}

// leave removes w from the queue if it is still there. An execution calls it when it stops for a reason
// other than a release, such as a panic, so that no stale entry takes the next release.
func (g *Gate) leave(w *gateWaiter) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.removeLocked(w) {
		g.notify()
	}
}

func (g *Gate) removeLocked(w *gateWaiter) bool {
	i := slices.Index(g.pending, w)
	if i < 0 {
		return false
	}
	g.pending = slices.Delete(g.pending, i, i+1)
	return true
}

// close ends the gate and releases the held executions. The failpoint calls it when it is disabled or
// reconfigured.
func (g *Gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	g.release(len(g.pending), nil)
	g.notify()
}

// exhaust records that the failpoint claimed its last fire.
func (g *Gate) exhaust() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.exhausted = true
	g.notify()
}

func (g *Gate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
	if g.held != nil && (g.liveLocked() > 0 || g.endedLocked()) {
		close(g.held)
		g.held = nil
	}
}

func (g *Gate) release(n int, err error) bool {
	released := false
	changed := false
	for n > 0 && len(g.pending) > 0 {
		w := g.pending[0]
		if canceled := w.ctx.Err(); canceled != nil {
			w.result <- gateResult{err: canceled}
		} else {
			w.result <- gateResult{err: err, released: true}
			released = true
			n--
		}
		g.pending[0] = nil
		g.pending = g.pending[1:]
		changed = true
	}
	if changed {
		g.notify()
	}
	return released
}
