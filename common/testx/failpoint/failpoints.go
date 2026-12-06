// Package failpoint switches branches at named points in code under test.
package failpoint

import "sync"

// Failpoint supplies a test value at its key. A new failpoint starts disabled.
type Failpoint[T any] struct {
	key registryKey

	// mu guards config and totalFires.
	mu     sync.Mutex
	config actionConfig[T]

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	missRecorder
}

type actionConfig[T any] struct {
	action Action
	value  T
}

// Handle is the constraint for *SwitchFailpoint and *Failpoint[T] values.
type Handle interface {
	asEntry() entry
}

type entry interface {
	registryKey() registryKey
	Disable()
	// Returning the recorder keeps execution scopes off the heap.
	misses() *missRecorder
}

func (f *Failpoint[T]) registryKey() registryKey {
	return f.key
}

func (f *Failpoint[T]) asEntry() entry {
	if f == nil {
		return nil
	}
	return f
}

func (f *Failpoint[T]) misses() *missRecorder {
	return &f.missRecorder
}

// New creates a disabled failpoint for key. Register it with Registry.Set.
func New[F Handle](key KeyOf[F]) F {
	return key.newFailpoint()
}

func (f *Failpoint[T]) install(config actionConfig[T]) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.config = config
}

// Disable turns the failpoint off.
func (f *Failpoint[T]) Disable() {
	f.install(actionConfig[T]{})
}

// Return configures the value returned when the failpoint fires.
func (f *Failpoint[T]) Return(value T) {
	f.install(actionConfig[T]{action: ActionReturn, value: value})
}

// execute returns the configured value and counts the fire when the failpoint is on.
func (f *Failpoint[T]) execute() (value T, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.config.action == ActionNone {
		return value, false
	}
	f.totalFires++
	return f.config.value, true
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *Failpoint[T]) TotalFires() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.totalFires
}

// SwitchFailpoint switches an alternate branch on at a named key in code under test. A new failpoint
// starts off and is configured with On. Call Disable to turn it off.
type SwitchFailpoint struct {
	fp *Failpoint[bool]
}

func (f *SwitchFailpoint) asEntry() entry {
	if f == nil {
		return nil
	}
	return f.fp.asEntry()
}

// RecordMisses enables recording scopes where no registration for this key applies.
func (f *SwitchFailpoint) RecordMisses() {
	f.fp.RecordMisses()
}

// MissedScopes returns distinct recorded scopes in first-seen order and reports whether
// more were omitted.
func (f *SwitchFailpoint) MissedScopes() (scopes []string, truncated bool) {
	return f.fp.MissedScopes()
}

// Disable turns the failpoint off.
func (f *SwitchFailpoint) Disable() {
	f.fp.Disable()
}

// On turns the failpoint on: Trip returns true. It returns the failpoint, so a test can inject
// and turn it on in one line and keep the handle.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.fp.Return(true)
	return f
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.fp.TotalFires()
}
