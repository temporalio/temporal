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

// Failpoint makes a call site take a value at the Key[T] that it was created for. A new
// failpoint is off and is configured with Return, Call, Block or Pause. It is the engine of every
// failpoint: the SwitchFailpoint of a Switch wraps a *Failpoint[bool].
type Failpoint[T any] struct {
	// mu guards all fields in this struct, except what missRecorder guards itself.
	mu sync.Mutex

	name     string
	action   Action
	pauseDur time.Duration
	// pauseCh is closed to end the pauses of the current configuration early.
	pauseCh chan struct{}

	// Block synchronization: blockCh, arrivedCh, and arrived belong to one armed block
	// configuration.
	//
	// When an execution fires a Block failpoint it:
	//   1. Sets arrived and closes arrivedCh on the first arrival of this configuration, waking
	//      any Wait callers.
	//   2. Parks on blockCh, without holding mu, until Disable or reconfiguration closes it.
	//
	// Disable and reconfiguration close blockCh (never arrivedCh), so Wait distinguishes arrival
	// from release without extra allocations or a post-wake lock.
	blockCh   chan struct{}
	arrivedCh chan struct{}
	arrived   bool

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	// missRecorder remembers the executions that no registration applied to, if RecordMisses was
	// called. It guards itself.
	missRecorder

	// value and callback are the typed part of the configuration, set by the action that needs them.
	value    T
	callback func(arg any) T
}

// entry is what the registry needs of a failpoint, whatever the type of its key's value.
type entry interface {
	keyName() string
	Disable()
	TotalFires() int64
	// misses returns the recorder that the registry tells of an execution that no registration
	// applied to. The registry calls it, rather than an interface method that takes the scope, so
	// that the scope of an execution does not escape to the heap.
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

// missRecorder is the part of a failpoint that remembers the scopes of the executions that no
// registration applied to.
type missRecorder struct {
	// recording is whether RecordMisses was called. It is read without mu, so an execution that no
	// registration applies to costs a failpoint that did not ask to record one atomic load.
	recording atomic.Bool

	// mu guards missed and missedMore.
	mu sync.Mutex
	// missed holds the first scopes of the executions that no registration applied to, if recording,
	// and missedMore is whether there were more distinct ones than it keeps.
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

// install replaces the configuration: it releases the executions that the previous one holds, sets
// the action, and runs set, under the lock, to store what the action needs.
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

// Disable turns the failpoint off, so it doesn't fire, and releases the executions that it blocks
// or pauses and the callers of Wait. Registry.Delete and a Registry.Set that replaces the failpoint
// disable it too.
func (f *Failpoint[T]) Disable() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.disableLocked()
}

// Block configures the failpoint to hold every execution until Disable or reconfiguration
// releases it. It replaces any configured action.
func (f *Failpoint[T]) Block() {
	f.install(ActionBlock, 0, nil)
}

// Pause configures the failpoint to delay every execution by dur, and then let it proceed as if
// the failpoint were off. Concurrent executions pause in parallel. Disable and reconfiguration end
// the pauses that already started. It replaces any configured action.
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

// Wait blocks until an execution reaches the block or ctx is done. It can be called before or after
// the execution starts. It returns ErrNotBlocking if the failpoint is not configured to block, or
// if it is disabled or reconfigured before an execution arrives.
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

// claim is what an execution that fires takes from the configuration, so that it can act on it
// without holding the lock: concurrent executions must not wait for each other's pause, block or
// callback, and a callback can call into the failpoint.
type claim struct {
	action   Action
	pauseDur time.Duration
	pauseCh  chan struct{}
	blockCh  chan struct{}
}

// claimLocked counts an execution that fires, and reports whether it does, which it does if an
// action is configured. The caller must hold f.mu.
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

// hold performs a Pause or Block, and returns once it ends.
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

// Return configures the failpoint to return value: Execute returns it and true. It replaces any
// configured action.
func (f *Failpoint[T]) Return(value T) {
	f.install(ActionReturn, 0, func() { f.value = value })
}

// Call configures the failpoint to call fn and return its result: Execute returns it and true. fn
// runs without holding the failpoint's lock: the callbacks of concurrent executions can run in
// parallel and must synchronize their own state, and fn can call into the failpoint. Disable and
// reconfiguration don't wait for callbacks that already started. It replaces any configured action.
func (f *Failpoint[T]) Call(fn func() T) {
	f.install(ActionCall, 0, func() { f.callback = func(any) T { return fn() } })
}

// CallWith is Call for a callback that takes the argument of the execution, see Key.ExecuteWith: fn
// gets it if it has type A, and the zero A otherwise, such as when the call site passes no argument.
func (f *Failpoint[T]) CallWith[A any](fn func(A) T) {
	f.install(ActionCall, 0, func() {
		f.callback = func(arg any) T {
			a, _ := arg.(A)
			return fn(a)
		}
	})
}

// execute returns the value that the failpoint sets, and whether it set one. A Pause or Block
// holds the execution and then reports false.
func (f *Failpoint[T]) execute(r *Registry, scope Scope, arg any) (value T, ok bool) {
	f.mu.Lock()
	c, fired := f.claimLocked()
	configured, callback := f.value, f.callback
	f.mu.Unlock()
	if !fired {
		return value, false
	}
	r.emitFire(f.name, scope, 0, nil, c.action)
	switch c.action {
	case ActionReturn, ActionOn:
		return configured, true
	case ActionCall:
		return callback(arg), true
	default:
		c.hold()
	}
	return value, false
}

// SwitchFailpoint makes code take an alternate branch at the Switch that it was created for. A new
// failpoint is off and is configured with On, Call, Block or Pause. It wraps the
// *Failpoint[bool] of the boolean key of the switch, which has no Return: a switch is switched
// with On.
type SwitchFailpoint struct {
	engine *Failpoint[bool]
}

// failpointFacade is the failpoint of a Switch or of a Key[T], the types that Registry.Set and
// Registry.Get take. Only the methods that the registry needs are named; it recognizes the two
// types itself.
type failpointFacade interface {
	Disable()
	TotalFires() int64
	MissedScopes() (scopes []string, truncated bool)
}

// engineOf returns the engine that fp is or wraps, nil for a SwitchFailpoint that has none.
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

// New creates a failpoint for key, which is off, and returns it. Register it with Registry.Set. The
// type of the failpoint is that of the key, so a Switch has a *SwitchFailpoint, which has On, and a
// Key[T] has a *Failpoint[T], which has Return.
func New[F any](key KeyOf[F]) F {
	return key.NewFailpoint()
}

// On turns the failpoint on: Trip returns true. It replaces any configured action. It returns the
// failpoint, so a test can inject and turn it on in one line and keep the handle.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.engine.install(ActionOn, 0, func() { f.engine.value = true })
	return f
}

// RecordMisses makes the failpoint remember up to 8 distinct scopes of executions of its key that no
// registration applied to, for MissedScopes: a test reads them to see why a failpoint never fired.
// Without this call the failpoint records nothing. It returns the failpoint, so it chains.
func (f *SwitchFailpoint) RecordMisses() *SwitchFailpoint {
	f.engine.RecordMisses()
	return f
}

// MissedScopes returns the scopes that RecordMisses remembered, in the order that they were first
// seen, each as space-separated name=value pairs, or "no scope" for an execution without one. It
// keeps the first 8 distinct scopes, not the last, and truncated reports that there were more.
func (f *SwitchFailpoint) MissedScopes() (scopes []string, truncated bool) {
	return f.engine.MissedScopes()
}

// Call configures the failpoint to call fn. Trip returns false: it is for a test that wants to run
// code at the point, not to make the code take its alternate branch. fn runs without holding the
// failpoint's lock: the callbacks of concurrent executions can run in parallel and must
// synchronize their own state, and fn can call into the failpoint. Disable and reconfiguration
// don't wait for callbacks that already started. It replaces any configured action.
func (f *SwitchFailpoint) Call(fn func()) {
	f.engine.Call(func() bool {
		fn()
		return false
	})
}

// Block configures the failpoint to hold every execution until Disable or reconfiguration
// releases it. It replaces any configured action.
func (f *SwitchFailpoint) Block() {
	f.engine.Block()
}

// Pause configures the failpoint to delay every execution by dur, and then let it proceed as if
// the failpoint were off. Concurrent executions pause in parallel. Disable and reconfiguration end
// the pauses that already started. It replaces any configured action.
func (f *SwitchFailpoint) Pause(dur time.Duration) {
	f.engine.Pause(dur)
}

// Disable turns the failpoint off, so it doesn't fire, and releases the executions that it blocks
// or pauses and the callers of Wait. Registry.Delete and a Registry.Set that replaces the failpoint
// disable it too.
func (f *SwitchFailpoint) Disable() {
	f.engine.Disable()
}

// TotalFires returns how often the failpoint fired in its lifetime, whatever its action.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.engine.TotalFires()
}

// Wait blocks until an execution reaches the block or ctx is done. It can be called before or after
// the execution starts. It returns ErrNotBlocking if the failpoint is not configured to block, or
// if it is disabled or reconfigured before an execution arrives.
func (f *SwitchFailpoint) Wait(ctx context.Context) error {
	return f.engine.Wait(ctx)
}
