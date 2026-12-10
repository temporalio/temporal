//go:build test_dep

package failpointservice

import (
	"context"
	"slices"
	"sync"

	"go.temporal.io/testx/failpoint"
)

type registration struct {
	matcher failpoint.Matcher
	remove  func()
	wait    func(context.Context) error
	handle  failpoint.Handle
}

type registrations struct {
	registry *failpoint.Registry

	mu    sync.Mutex
	owned map[string][]registration
}

func (r *registrations) set(target target, handle failpoint.Handle, wait func(context.Context) error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry := registration{
		matcher: target.matcher,
		remove:  r.registry.Set(handle, target.matcher),
		wait:    wait,
		handle:  handle,
	}
	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i >= 0 {
		entries[i] = entry
	} else {
		r.owned[target.key.Name] = append(entries, entry)
	}
}

func (r *registrations) disable(target target) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i < 0 {
		return
	}
	entries[i].remove()
	if len(entries) == 1 {
		delete(r.owned, target.key.Name)
	} else {
		r.owned[target.key.Name] = slices.Delete(entries, i, i+1)
	}
}

func (r *registrations) disableAll() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, entries := range r.owned {
		for _, entry := range entries {
			entry.remove()
		}
	}
	clear(r.owned)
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
		return failpoint.ErrNotBlocking
	}
	return wait(ctx)
}

func indexOf(entries []registration, matcher failpoint.Matcher) int {
	return slices.IndexFunc(entries, func(entry registration) bool { return entry.matcher.Equal(matcher) })
}
