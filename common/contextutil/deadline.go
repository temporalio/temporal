package contextutil

import (
	"context"
	"time"
)

var noop = func() {}

// WithDeadlineBuffer returns a child context with a deadline that ensures that at least buffer
// amount of time remains after the child deadline expires and before the parent deadline expires.
// The returned context timeout is therefore <= the requested timeout. If the parent deadline itself
// does not allow buffer amount of time, then the returned context deadline expires immediately. Use
// this method to create child context when the child cannot use all of parent's deadline but
// instead there is a need to leave some time for parent to do some post-work.
func WithDeadlineBuffer(
	parent context.Context,
	timeout time.Duration,
	buffer time.Duration,
) (context.Context, context.CancelFunc) {
	if parent.Err() != nil {
		return parent, noop
	}

	parentDeadline, parentHasDeadline := parent.Deadline()

	if !parentHasDeadline {
		// No parent deadline, so buffer is available to parent after child deadline expiry.
		return context.WithTimeout(parent, timeout)
	}

	// If parent deadline itself does not allow buffer then set child timeout to zero. Otherwise
	// compute child deadline such that at least buffer remains after it and before parent deadline.
	remaining := time.Until(parentDeadline) - buffer
	if remaining < timeout {
		timeout = max(0, remaining)
	}
	return context.WithTimeout(parent, timeout)
}

// WithLatestDeadline returns a context for an operation that runs on behalf of all of ctxs.
// The returned context has the values of the context in ctxs with the latest deadline, and it
// has that deadline. It is not canceled when any of ctxs is canceled. If any of ctxs has no
// deadline, the returned context has the values of the first such context and no deadline.
// At least one context must be passed; it panics if called with none.
// As with context.WithDeadline, the caller must call the returned CancelFunc as soon as the
// operation is done. Otherwise the returned context's timer is not released until the deadline
// passes.
func WithLatestDeadline(ctxs ...context.Context) (context.Context, context.CancelFunc) {
	latest := ctxs[0]
	latestDeadline, hasDeadline := latest.Deadline()
	for _, ctx := range ctxs[1:] {
		if !hasDeadline {
			break
		}
		if deadline, ok := ctx.Deadline(); !ok || deadline.After(latestDeadline) {
			latest, latestDeadline, hasDeadline = ctx, deadline, ok
		}
	}
	detached := context.WithoutCancel(latest)
	if !hasDeadline {
		return context.WithCancel(detached)
	}
	return context.WithDeadline(detached, latestDeadline)
}
