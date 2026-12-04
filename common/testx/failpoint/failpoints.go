// Package failpoint injects faults and timing control at named points in code under test.
package failpoint

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// maxMissedScopes bounds the scopes that RecordMisses remembers.
const maxMissedScopes = 8

// Failpoint configures the value or timing of executions of its key. It starts disabled.
type Failpoint[T any] struct {
	// mu guards all fields in this struct, except what missRecorder guards itself.
	mu sync.Mutex

	name     string
	action   Action
	pauseDur time.Duration
	// pauseCh is closed to end the pauses of the current configuration early.
	pauseCh chan struct{}

	// Each armed block owns its channels. Only arrival closes arrivedCh. Disabling or reconfiguring
	// closes blockCh, so Wait distinguishes arrival from release without relocking.
	blockCh   chan struct{}
	arrivedCh chan struct{}
	arrived   bool

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	// missRecorder synchronizes access to its own fields.
	missRecorder

	value    T
	callback func() T
}

type entry interface {
	keyName() string
	Disable()
	TotalFires() int64
	// Returning the recorder instead of taking a Scope keeps execution scopes off the heap.
	misses() *missRecorder
}

func (f *Failpoint[T]) keyName() string {
	return f.name
}

// RecordMisses makes the failpoint remember up to 8 distinct scopes of executions of its key that no
// registration applied to, for MissedScopes: a test reads them to see why a failpoint never fired.
// Without this call the failpoint records nothing. It returns the failpoint, so it chains.
func (f *Failpoint[T]) RecordMisses() *Failpoint[T] {
	f.recording.Store(true)
	return f
}

func (f *Failpoint[T]) misses() *missRecorder {
	return &f.missRecorder
}

type missRecorder struct {
	// recording is whether RecordMisses was called. It is read without mu, so an execution that no
	// registration applies to costs a failpoint that did not ask to record one atomic load.
	recording atomic.Bool

	// mu guards missed and missedMore.
	mu         sync.Mutex
	missed     []string
	missedMore bool
}

// MissedScopes returns the scopes that RecordMisses remembered, in the order that they were first
// seen, each as space-separated name=value pairs, or "no scope" for an execution without one. It
// keeps the first 8 distinct scopes, not the last, and truncated reports that there were more.
func (m *missRecorder) MissedScopes() (scopes []string, truncated bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.missed), m.missedMore
}

// noteMiss remembers the scope of an execution that no registration of the key applied to.
func (m *missRecorder) noteMiss(scope Scope) {
	if !m.recording.Load() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	text := formatScope(scope)
	switch {
	case slices.Contains(m.missed, text):
	case len(m.missed) >= maxMissedScopes:
		m.missedMore = true
	default:
		m.missed = append(m.missed, text)
	}
}

func (f *Failpoint[T]) install(action Action, pauseDur time.Duration, set func()) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.disableLocked()
	f.action = action
	f.pauseDur = pauseDur
	if set != nil {
		set()
	}
	switch action {
	case ActionPause:
		f.pauseCh = make(chan struct{})
	case ActionBlock:
		f.blockCh = make(chan struct{})
		f.arrivedCh = make(chan struct{})
	default:
	}
}

func (f *Failpoint[T]) disableLocked() {
	f.action = ActionNone
	f.pauseDur = 0
	if f.pauseCh != nil {
		close(f.pauseCh)
		f.pauseCh = nil
	}
	if f.blockCh != nil {
		close(f.blockCh)
		f.blockCh = nil
	}
	f.arrivedCh = nil
	f.arrived = false
}

// Disable turns off the failpoint and releases paused executions, blocked executions, and Wait callers.
func (f *Failpoint[T]) Disable() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.disableLocked()
}

// Block holds executions until Disable or reconfiguration.
func (f *Failpoint[T]) Block() {
	f.install(ActionBlock, 0, nil)
}

// Pause delays executions independently for dur. Disabling or reconfiguring ends active pauses.
func (f *Failpoint[T]) Pause(dur time.Duration) {
	f.install(ActionPause, dur, nil)
}

// TotalFires returns how often the failpoint fired in its lifetime, whatever its action.
func (f *Failpoint[T]) TotalFires() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.totalFires
}

// ErrNotBlocking is returned by Wait when the failpoint is not configured to block, or is disabled
// or reconfigured before an execution reaches the block.
var ErrNotBlocking = errors.New("failpoint is not configured to block")

// Wait returns when an execution reaches the armed block or ctx ends. It returns ErrNotBlocking if no
// block is armed or it is released before arrival.
func (f *Failpoint[T]) Wait(ctx context.Context) error {
	f.mu.Lock()
	if f.action != ActionBlock {
		f.mu.Unlock()
		return ErrNotBlocking
	}
	if f.arrived {
		f.mu.Unlock()
		return nil
	}
	arrivedCh, blockCh := f.arrivedCh, f.blockCh
	f.mu.Unlock()

	select {
	case <-arrivedCh:
		return nil
	case <-blockCh:
		// If an execution arrived just before Disable/reconfiguration closed blockCh, both
		// channels are closed; arrival wins.
		select {
		case <-arrivedCh:
			return nil
		default:
			return ErrNotBlocking
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// claim snapshots the action so executions can wait independently and callbacks can reenter without
// holding the failpoint lock.
type claim struct {
	action   Action
	pauseDur time.Duration
	pauseCh  chan struct{}
	blockCh  chan struct{}
}

// The caller must hold f.mu.
func (f *Failpoint[T]) claimLocked() (claim, bool) {
	if f.action == ActionNone {
		return claim{}, false
	}
	f.totalFires++
	if f.action == ActionBlock && !f.arrived {
		f.arrived = true
		close(f.arrivedCh)
	}
	return claim{action: f.action, pauseDur: f.pauseDur, pauseCh: f.pauseCh, blockCh: f.blockCh}, true
}

func (c claim) hold() {
	switch c.action {
	case ActionPause:
		timer := time.NewTimer(c.pauseDur)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-c.pauseCh:
		}
	case ActionBlock:
		<-c.blockCh
	default:
	}
}

// Return makes Execute return value and true.
func (f *Failpoint[T]) Return(value T) {
	f.install(ActionReturn, 0, func() { f.value = value })
}

// Call makes Execute return fn's result and true. Callbacks may run concurrently, reenter the failpoint,
// and outlive Disable or reconfiguration.
func (f *Failpoint[T]) Call(fn func() T) {
	f.install(ActionCall, 0, func() { f.callback = fn })
}

func (f *Failpoint[T]) execute(r *Registry, scope Scope) (value T, ok bool) {
	f.mu.Lock()
	c, fired := f.claimLocked()
	configured, callback := f.value, f.callback
	f.mu.Unlock()
	if !fired {
		return value, false
	}
	switch c.action {
	case ActionReturn, ActionOn:
		return configured, true
	case ActionCall:
		return callback(), true
	default:
		c.hold()
	}
	return value, false
}

// SwitchFailpoint controls a switch and starts disabled.
type SwitchFailpoint struct {
	engine *Failpoint[bool]
}

type failpointFacade interface {
	Disable()
	TotalFires() int64
	MissedScopes() (scopes []string, truncated bool)
}

func engineOf[F failpointFacade](fp F) entry {
	switch typed := any(fp).(type) {
	case *SwitchFailpoint:
		if typed.engine == nil {
			return nil
		}
		return typed.engine
	case entry:
		return typed
	default:
		//nolint:forbidigo // a failpoint of an unknown type is a programming error
		panic(fmt.Sprintf("failpoint: %T is not a failpoint of a Switch or a Key", fp))
	}
}

// New creates a disabled failpoint for key. Register it with Registry.Set.
func New[F any](key KeyOf[F]) F {
	return key.NewFailpoint()
}

// On makes Trip return true and returns f for chaining.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.engine.install(ActionOn, 0, func() { f.engine.value = true })
	return f
}

// RecordMisses enables recording scopes where no registration for this key applies.
func (f *SwitchFailpoint) RecordMisses() *SwitchFailpoint {
	f.engine.RecordMisses()
	return f
}

// MissedScopes returns distinct recorded scopes in first-seen order and reports whether more were
// omitted.
func (f *SwitchFailpoint) MissedScopes() (scopes []string, truncated bool) {
	return f.engine.MissedScopes()
}

// Call runs fn and makes Trip return false. Callbacks may run concurrently, reenter the failpoint, and
// outlive Disable or reconfiguration.
func (f *SwitchFailpoint) Call(fn func()) {
	f.engine.Call(func() bool {
		fn()
		return false
	})
}

// Block holds executions until Disable or reconfiguration.
func (f *SwitchFailpoint) Block() {
	f.engine.Block()
}

// Pause delays executions independently for dur. Disabling or reconfiguring ends active pauses.
func (f *SwitchFailpoint) Pause(dur time.Duration) {
	f.engine.Pause(dur)
}

// Disable turns off the failpoint and releases paused executions, blocked executions, and Wait callers.
func (f *SwitchFailpoint) Disable() {
	f.engine.Disable()
}

// TotalFires returns how often the failpoint fired in its lifetime, whatever its action.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.engine.TotalFires()
}

// Wait returns when an execution reaches the armed block or ctx ends. It returns ErrNotBlocking if no
// block is armed or it is released before arrival.
func (f *SwitchFailpoint) Wait(ctx context.Context) error {
	return f.engine.Wait(ctx)
}
