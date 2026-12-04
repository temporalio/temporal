package failpoint

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher   Matcher
	failpoint *SwitchFailpoint
}

// Registry manages failpoint instances.
// It supports concurrent registration and queries using immutable snapshots of registrations.
type Registry struct {
	writeMu sync.Mutex
	// failpoints holds the registrations of each key name and is nil when empty. A name has few
	// registrations, so lookup walks them.
	failpoints atomic.Pointer[map[string][]registration]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get(key Switch, matcher Matcher) *SwitchFailpoint {
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	for _, reg := range (*snapshot)[key.name] {
		if reg.matcher == matcher {
			return reg.failpoint
		}
	}
	return nil
}

// lookup returns the failpoint that applies to the execution of name in scope. It takes a
// registration whose matcher matches the scope before one that matches any scope, even if the
// failpoint of the first is off.
func (r *Registry) lookup(name string, scope Scope) *SwitchFailpoint {
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	regs := (*snapshot)[name]
	var fallback *SwitchFailpoint
	for _, reg := range regs {
		switch {
		case reg.matcher.any():
			fallback = reg.failpoint
		case reg.matcher.matches(scope):
			return reg.failpoint
		default:
		}
	}
	if fallback == nil {
		// No registration applies: tell the ones that record why they did not fire.
		for _, reg := range regs {
			reg.failpoint.noteMiss(scope)
		}
	}
	return fallback
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. It panics if fp is nil or its key has an empty name.
func (r *Registry) Set(fp *SwitchFailpoint, matcher Matcher) {
	if fp == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	name := fp.key.name
	if name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	var next map[string][]registration
	if snapshot := r.failpoints.Load(); snapshot != nil {
		next = maps.Clone(*snapshot)
	} else {
		next = make(map[string][]registration)
	}
	regs := next[name]
	replaced := false
	for i, reg := range regs {
		if reg.matcher == matcher {
			regs = slices.Clone(regs)
			regs[i].failpoint = fp
			replaced = true
			break
		}
	}
	if !replaced {
		regs = append(slices.Clip(regs), registration{matcher: matcher, failpoint: fp})
	}
	next[name] = regs
	r.failpoints.Store(&next)
}

// Delete removes the failpoint registered for key and matcher.
func (r *Registry) Delete(key Switch, matcher Matcher) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return
	}
	regs := (*snapshot)[key.name]
	for i, reg := range regs {
		if reg.matcher != matcher {
			continue
		}
		next := maps.Clone(*snapshot)
		if len(regs) == 1 {
			delete(next, key.name)
		} else {
			next[key.name] = slices.Delete(slices.Clone(regs), i, i+1)
		}
		if len(next) == 0 {
			r.failpoints.Store(nil)
		} else {
			r.failpoints.Store(&next)
		}
		return
	}
}
