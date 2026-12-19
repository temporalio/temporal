package control

import (
	"context"
	"slices"
	"sync"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
)

const maxRegistrations = 256

type registration struct {
	matcher failpoint.Matcher
	remove  func()
	gate    *failpoint.Gate
	handle  failpoint.Handle
}

type registrations struct {
	registry *failpoint.Registry

	mu     sync.Mutex
	owned  map[string][]registration
	count  int
	closed bool
}

func (r *registrations) options(target target, handle failpoint.Handle, once bool) []failpoint.Option {
	if !once {
		return nil
	}
	return []failpoint.Option{failpoint.Once, failpoint.OnLastFire(func() { _ = r.disable(context.Background(), target, handle) })}
}

func (r *registrations) set(ctx context.Context, target target, handle failpoint.Handle, gate *failpoint.Gate) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed {
		return failpointcontrol.ErrClosed
	}
	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i < 0 && r.count >= maxRegistrations {
		r.prune()
		entries = r.owned[target.key.Name]
		if r.count >= maxRegistrations {
			return errorf(failpointcontrol.ErrLimit, "remote failpoint registration limit of %d reached", maxRegistrations)
		}
	}
	// The registry replaces what is registered for the same key and scope, which would disable a
	// registration of the process itself. Only a registration of this controller can be replaced.
	remove, ok := r.trySet(target, handle, entries, i)
	if !ok {
		return errorf(failpointcontrol.ErrProcessOwned, "failpoint %q is registered by the process for this scope", DiagnosticKey(target.key.Name))
	}
	entry := registration{
		matcher: target.matcher,
		remove:  remove,
		gate:    gate,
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

// prune drops entries that the registry has already removed or replaced. The caller holds mu.
func (r *registrations) prune() {
	for name, entries := range r.owned {
		key, _ := failpoint.LookupKey(name)
		kept := slices.DeleteFunc(entries, func(entry registration) bool {
			return !r.isCurrent(key, entry)
		})
		r.count -= len(entries) - len(kept)
		if len(kept) == 0 {
			delete(r.owned, name)
		} else {
			r.owned[name] = kept
		}
	}
}

func (r *registrations) trySet(target target, handle failpoint.Handle, entries []registration, i int) (func(), bool) {
	var expected failpoint.Handle
	if i >= 0 {
		expected = entries[i].handle
	}
	return r.registry.CompareAndSet(handle, target.matcher, expected)
}

func (r *registrations) disable(ctx context.Context, target target, expected failpoint.Handle) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i < 0 || (expected != nil && entries[i].handle != expected) {
		return nil
	}
	entries[i].remove()
	if len(entries) == 1 {
		delete(r.owned, target.key.Name)
	} else {
		r.owned[target.key.Name] = slices.Delete(entries, i, i+1)
	}
	r.count--
	return nil
}

func (r *registrations) disableAll(ctx context.Context, closeController bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	r.closed = r.closed || closeController
	for _, entries := range r.owned {
		for _, entry := range entries {
			entry.remove()
		}
	}
	clear(r.owned)
	r.count = 0
	return nil
}

func (r *registrations) blockGate(target target) *failpoint.Gate {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.blockGateLocked(target)
}

func (r *registrations) unblockOne(ctx context.Context, target target, injected error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	gate := r.blockGateLocked(target)
	if gate == nil || !gate.UnblockOne(injected) {
		return failpointcontrol.ErrNotBlocked
	}
	return nil
}

func (r *registrations) blockGateLocked(target target) *failpoint.Gate {
	entries := r.owned[target.key.Name]
	i := indexOf(entries, target.matcher)
	if i >= 0 && entries[i].gate != nil && r.isCurrent(target.key, entries[i]) {
		return entries[i].gate
	}
	return nil
}

func (r *registrations) isCurrent(key failpoint.KeyInfo, entry registration) bool {
	if key.Kind == failpoint.KeyKindSwitch {
		return r.registry.Get(key.Switch, entry.matcher) == entry.handle
	}
	return r.registry.Get(key.Fault, entry.matcher) == entry.handle
}

func indexOf(entries []registration, matcher failpoint.Matcher) int {
	return slices.IndexFunc(entries, func(entry registration) bool { return entry.matcher.Equal(matcher) })
}
