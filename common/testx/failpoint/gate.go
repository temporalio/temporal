package failpoint

import (
	"context"
	"slices"
	"sync"
)

// Gate holds executions and releases them under test control.
type Gate struct {
	mu      sync.Mutex
	arrived int
	pending []*gateWaiter
	changed chan struct{}
	closed  bool
}

type gateWaiter struct {
	ctx    context.Context
	result chan error
}

// Wait waits for the first execution to arrive.
func (g *Gate) Wait(ctx context.Context) error {
	return g.WaitN(ctx, 1)
}

// WaitN waits until at least n executions have arrived, including ones that left.
// It returns ErrNotBlocking if the gate is closed before n arrivals, or ctx.Err() if ctx ends.
func (g *Gate) WaitN(ctx context.Context, n int) error {
	for {
		g.mu.Lock()
		switch {
		case g.arrived >= n:
			g.mu.Unlock()
			return nil
		case g.closed:
			g.mu.Unlock()
			return ErrNotBlocking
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

// Arrived returns how many executions have reached the gate.
func (g *Gate) Arrived() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.arrived
}

// ReleaseOne releases the longest-waiting execution with err, or does nothing if none are waiting.
func (g *Gate) ReleaseOne(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.release(1, err)
}

// ReleaseAll releases all currently waiting executions with err. Future arrivals still block.
func (g *Gate) ReleaseAll(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.release(len(g.pending), err)
}

func (g *Gate) arrive(ctx context.Context) *gateWaiter {
	g.mu.Lock()
	defer g.mu.Unlock()
	w := &gateWaiter{
		ctx:    ctx,
		result: make(chan error, 1),
	}
	g.pending = append(g.pending, w)
	g.arrived++
	g.notify()
	return w
}

func (g *Gate) wait(w *gateWaiter) error {
	select {
	case err := <-w.result:
		return err
	case <-w.ctx.Done():
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if i := slices.Index(g.pending, w); i >= 0 {
		g.pending = slices.Delete(g.pending, i, i+1)
		return w.ctx.Err()
	}
	// Release published the result before removing the waiter from the queue.
	return <-w.result
}

func (g *Gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	g.notify()
	g.release(len(g.pending), nil)
}

func (g *Gate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

func (g *Gate) release(n int, err error) {
	for n > 0 && len(g.pending) > 0 {
		w := g.pending[0]
		if canceled := w.ctx.Err(); canceled != nil {
			w.result <- canceled
		} else {
			w.result <- err
			n--
		}
		g.pending[0] = nil
		g.pending = g.pending[1:]
	}
}
