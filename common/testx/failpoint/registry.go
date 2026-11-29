package failpoint

import (
	"sync"
	"sync/atomic"
)

// entry is a failpoint that a Registry holds. *Failpoint[T] implements it for every T. The
// registry keys an entry by the key of the failpoint, so an entry is always registered under the
// key whose type it has.
type entry interface {
	Disable()
	id() keyID
}

func validateEntry(fp entry) {
	if fp == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	if fp.id().name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
}

// Registry manages failpoint instances.
// It provides thread-safe operations to register and query failpoints.
type Registry struct {
	mu         sync.RWMutex
	failpoints map[keyID]entry
	// mayFire is true while a failpoint is registered. It is updated under mu, and read without it by
	// Get and lookup, so a lookup in an empty registry doesn't take the lock.
	mayFire atomic.Bool
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{
		failpoints: make(map[keyID]entry),
	}
}

// Get retrieves a failpoint by key. Returns nil if not found.
func (r *Registry) Get(key AnyKey) entry {
	if key == nil || !r.mayFire.Load() {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.failpoints[key.id()]
}

// updateMayFireLocked publishes mayFire after a change of the failpoints. The caller must hold
// r.mu.
func (r *Registry) updateMayFireLocked() {
	r.mayFire.Store(len(r.failpoints) > 0)
}

// lookup returns the failpoint registered for key or, for a scoped key, for the unscoped key,
// from one snapshot of the registry.
func (r *Registry) lookup(key keyID) (entry, bool) {
	if !r.mayFire.Load() {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lookupLocked(key)
}

// lookupLocked is lookup for a caller that holds r.mu, shared or exclusive.
func (r *Registry) lookupLocked(key keyID) (entry, bool) {
	if fp := r.failpoints[key]; fp != nil {
		return fp, true
	}
	if key.scope != "" {
		if fp := r.failpoints[keyID{name: key.name}]; fp != nil {
			return fp, true
		}
	}
	return nil, false
}

// Set registers fp for its key, replacing the failpoint registered for the key, if any. It panics
// if fp is nil or its key has an empty name.
func (r *Registry) Set(fp entry) {
	validateEntry(fp)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failpoints[fp.id()] = fp
	r.updateMayFireLocked()
}

// Delete removes a failpoint from the registry.
func (r *Registry) Delete(key AnyKey) {
	if key == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failpoints, key.id())
	r.updateMayFireLocked()
}
