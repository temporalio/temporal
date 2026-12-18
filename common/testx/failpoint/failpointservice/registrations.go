package failpointservice

import (
	"context"
	"slices"
	"sync"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxRegistrations = 256

type registration struct {
	matcher failpoint.Matcher
	remove  func()
	wait    func(context.Context) error
	handle  failpoint.Handle
}

type registrations struct {
	registry *failpoint.Registry

	mu     sync.Mutex
	owned  map[string][]registration
	count  int
	closed bool
}

func (r *registrations) options(target target, handle failpoint.Handle, recurrence failpoint.Recurrence) []failpoint.Option {
	if recurrence != failpoint.Once {
		return nil
	}
	return []failpoint.Option{recurrence, failpoint.OnLastFire(func() { r.disable(target, handle) })}
}

func (r *registrations) set(target target, handle failpoint.Handle, wait func(context.Context) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return status.Error(codes.Unavailable, "failpoint control is shutting down")
	}
	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i < 0 && r.count >= maxRegistrations {
		return status.Errorf(codes.ResourceExhausted, "remote failpoint registration limit of %d reached", maxRegistrations)
	}
	// The registry replaces what is registered for the same key and scope, which would disable a
	// registration of the process itself. Only a registration of this service can be replaced.
	remove, ok := r.trySet(target, handle, entries, i)
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "failpoint %q is registered by the process for this scope", target.key.Name)
	}
	entry := registration{
		matcher: target.matcher,
		remove:  remove,
		wait:    wait,
		handle:  handle,
	}
	if i >= 0 {
		entries[i] = entry
	} else {
		r.owned[target.key.Name] = append(entries, entry)
		r.count++
	}
	return nil
}

func (r *registrations) trySet(target target, handle failpoint.Handle, entries []registration, i int) (func(), bool) {
	canReplace := func(failpoint.Handle) bool { return false }
	if i >= 0 {
		owned := entries[i].handle
		canReplace = func(existing failpoint.Handle) bool { return existing == owned }
	}
	return r.registry.TrySet(handle, target.matcher, canReplace)
}

func (r *registrations) disable(target target, expected failpoint.Handle) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i < 0 || (expected != nil && entries[i].handle != expected) {
		return
	}
	entries[i].remove()
	if len(entries) == 1 {
		delete(r.owned, target.key.Name)
	} else {
		r.owned[target.key.Name] = slices.Delete(entries, i, i+1)
	}
	r.count--
}

func (r *registrations) disableAll(closeController bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.closed = r.closed || closeController
	for _, entries := range r.owned {
		for _, entry := range entries {
			entry.remove()
		}
	}
	clear(r.owned)
	r.count = 0
}

func (r *registrations) waitForBlock(ctx context.Context, target target) error {
	r.mu.Lock()
	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	var wait func(context.Context) error
	if i >= 0 && entries[i].wait != nil && r.registry.Get(target.key.Fault, target.matcher) == entries[i].handle {
		wait = entries[i].wait
	}
	r.mu.Unlock()
	if wait == nil {
		return failpoint.ErrNotBlocked
	}
	return wait(ctx)
}

func indexOf(entries []registration, matcher failpoint.Matcher) int {
	return slices.IndexFunc(entries, func(entry registration) bool { return entry.matcher.Equal(matcher) })
}
