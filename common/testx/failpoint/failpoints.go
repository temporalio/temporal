// Package failpoint injects faults at named points in code under test.
package failpoint

import (
	"slices"
	"sync"
	"sync/atomic"
)

// maxMissedScopes bounds the scopes that RecordMisses remembers.
const maxMissedScopes = 8

// Failpoint switches an alternate branch on at a named key in code under test. A new failpoint
// starts off and is configured with On. Call Disable to turn it off.
type Failpoint struct {
	// mu guards all fields in this struct.
	mu sync.Mutex

	key    Switch
	action Action

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	// recording is whether RecordMisses was called. It is read without mu, so an execution that no
	// registration applies to costs a failpoint that did not ask to record one atomic load.
	recording atomic.Bool
	// missed holds the first scopes of the executions that no registration applied to, if recording,
	// and missedMore is whether there were more distinct ones than it keeps.
	missed     []string
	missedMore bool
}

// New creates a Failpoint with the given key.
func New(key Switch) *Failpoint {
	return &Failpoint{key: key}
}

// RecordMisses makes the failpoint remember up to 8 distinct scopes of executions of its key that no
// registration applied to, for MissedScopes: a test reads them to see why a failpoint never fired.
// Without this call the failpoint records nothing. It returns the failpoint, so it chains.
func (f *Failpoint) RecordMisses() *Failpoint {
	f.recording.Store(true)
	return f
}

// MissedScopes returns the scopes that RecordMisses remembered, in the order that they were first
// seen, each as space-separated name=value pairs, or "no scope" for an execution without one. It
// keeps the first 8 distinct scopes, not the last, and truncated reports that there were more.
func (f *Failpoint) MissedScopes() (scopes []string, truncated bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.missed), f.missedMore
}

// noteMiss remembers the scope of an execution that no registration of the key applied to.
func (f *Failpoint) noteMiss(scope Scope) {
	if !f.recording.Load() {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	text := formatScope(scope)
	switch {
	case slices.Contains(f.missed, text):
	case len(f.missed) >= maxMissedScopes:
		f.missedMore = true
	default:
		f.missed = append(f.missed, text)
	}
}

// Disable turns the failpoint off.
func (f *Failpoint) Disable() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.action = ActionNone
}

// On turns the failpoint on: Trip returns true. It returns the failpoint, so a test can inject
// and turn it on in one line and keep the handle.
func (f *Failpoint) On() *Failpoint {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.action = ActionOn
	return f
}

// fire reports whether the failpoint fires, which it does if it is configured with On, and
// counts the fire if it does.
func (f *Failpoint) fire() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.action != ActionOn {
		return false
	}
	f.totalFires++
	return true
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *Failpoint) TotalFires() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.totalFires
}
