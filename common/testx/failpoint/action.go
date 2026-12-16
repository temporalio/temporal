package failpoint

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Action is what a failpoint does when it executes.
type Action int32

const (
	// ActionNone means executions don't fire. The failpoint is disabled, spent, or was never
	// configured.
	ActionNone Action = iota
	ActionReturn
	ActionCall
	ActionBlock
	ActionPause
	ActionPanic
)

func (a Action) String() string {
	switch a {
	case ActionNone:
		return "None"
	case ActionReturn:
		return "Return"
	case ActionCall:
		return "Call"
	case ActionBlock:
		return "Block"
	case ActionPause:
		return "Pause"
	case ActionPanic:
		return "Panic"
	default:
		return fmt.Sprintf("Action(%d)", int32(a))
	}
}

// Option configures when an action fires.
type Option interface {
	apply(*actionOptions)
}

// Recurrence controls how often a configured action can fire. Its zero value is unlimited.
type Recurrence int

// Once retires the configured action as soon as it fires. It is equivalent to Times(1).
const Once Recurrence = 1

// Times retires the configured action after n fires. A nonpositive n retires it immediately.
func Times(n int) Recurrence {
	if n <= 0 {
		return -1
	}
	return Recurrence(n)
}

func (r Recurrence) apply(o *actionOptions) {
	o.recurrence = r
}

type whenOption func(any) bool

// When fires an action only when pred accepts the execution argument. An execution that pred rejects
// is not a fire and does not consume a recurrence, and less specific registrations and rules decide it.
// An argument that cannot be asserted to A does not match. Predicates can run concurrently.
func When[A any](pred func(A) bool) Option {
	return whenOption(func(arg any) bool {
		value, ok := arg.(A)
		return ok && pred(value)
	})
}

func (w whenOption) apply(o *actionOptions) {
	o.predicates = append(o.predicates, w)
}

type onLastFireOption func()

// OnLastFire calls fn after the final execution of a finite action finishes, including after a
// hold or during panic unwinding. The callback runs on the execution goroutine without the lock.
func OnLastFire(fn func()) Option {
	return onLastFireOption(fn)
}

func (fn onLastFireOption) apply(o *actionOptions) {
	o.onLastFire = fn
}

type actionOptions struct {
	recurrence Recurrence
	predicates []whenOption
	onLastFire onLastFireOption
}

func (o actionOptions) matches(arg any) bool {
	for _, pred := range o.predicates {
		if !pred(arg) {
			return false
		}
	}
	return true
}

type actionConfig[T any] struct {
	actionOptions

	action     Action
	value      T
	panicValue any
	callback   func(context.Context, any) T
	duration   time.Duration

	// released is closed when the block or pause is disabled or replaced, which ends the hold.
	released chan struct{}
	// arrived is closed by the first execution that reaches a block. The function that Block returns waits for it.
	arrived chan struct{}
	gate    *Gate
}

// hold is what an execution does while a block, gate or pause holds it. injected reports that a release of
// a gate gave the execution an error, which is then the outcome of the call.
func (c actionConfig[T]) hold(ctx context.Context, waiter *gateWaiter) (injected bool, err error) {
	if waiter != nil {
		return c.gate.wait(waiter)
	}
	_, err = c.holdUntilReleased(ctx)
	return false, err
}

// holdUntilReleased is what an execution does while a block or pause holds it.
func (c actionConfig[T]) holdUntilReleased(ctx context.Context) (released bool, err error) {
	// A pause ends after its duration. A block has no timeout: a nil channel never fires.
	var timeout <-chan time.Time
	if c.action == ActionPause {
		if c.duration <= 0 {
			return false, nil
		}
		timer := time.NewTimer(c.duration)
		defer timer.Stop()
		timeout = timer.C
	}

	select {
	case <-timeout:
	case <-c.released:
		return true, ctx.Err()
	case <-ctx.Done():
	}
	return false, ctx.Err()
}

// hasArrived reports whether an execution has reached the block.
func (c actionConfig[T]) hasArrived() bool {
	select {
	case <-c.arrived:
		return true
	default:
		return false
	}
}

// ErrNotBlocking indicates that the block was released before an execution arrived,
// or that the gate was closed before the requested number of arrivals.
var ErrNotBlocking = errors.New("failpoint is not configured to block")

// waitBlocked returns when an execution has reached the block or ctx ends.
func (c actionConfig[T]) waitBlocked(ctx context.Context) error {
	if c.hasArrived() {
		return nil
	}
	select {
	case <-c.arrived:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.released:
	}
	// The block was released. An arrival wins over a release that came at the same time.
	if c.hasArrived() {
		return nil
	}
	return ErrNotBlocking
}
