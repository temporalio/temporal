package failpoint

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Action is what a failpoint or rule does when it executes.
type Action int32

const (
	// ActionNone means that no action is configured: the failpoint is disabled or was never
	// configured, so its executions don't fire.
	ActionNone Action = iota
	ActionReturn
	ActionCall
	ActionBlock
	ActionPause
	// ActionOn, ActionError, and ActionDelay describe fires of switch, error, and delay rules.
	ActionOn
	ActionError
	ActionDelay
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
	case ActionOn:
		return "On"
	case ActionError:
		return "Error"
	case ActionDelay:
		return "Delay"
	default:
		return fmt.Sprintf("Action(%d)", int32(a))
	}
}

type actionConfig[T any] struct {
	action   Action
	value    T
	callback func(context.Context, any) T
	duration time.Duration

	// released is closed when the block or pause is disabled or replaced, which ends the hold.
	released chan struct{}
	// arrived is closed by the first execution that reaches a block. The function that Block returns waits for it.
	arrived chan struct{}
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

// ErrNotBlocking indicates that the block was released before an execution arrived.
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
