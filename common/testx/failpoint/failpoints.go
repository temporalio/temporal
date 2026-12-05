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
	name string

	// mu guards config and totalFires.
	mu     sync.Mutex
	config actionConfig[T]

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	// missRecorder synchronizes access to its own fields.
	missRecorder
}

type actionConfig[T any] struct {
	action   Action
	value    T
	callback func(any) T
	duration time.Duration

	// Each armed block or pause owns its release channel. Only arrival closes arrived. Disabling
	// or reconfiguring closes release, so Wait distinguishes arrival from release without relocking.
	release    chan struct{}
	arrived    chan struct{}
	hasArrived bool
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

func (f *Failpoint[T]) install(config actionConfig[T]) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.config.release != nil {
		close(f.config.release)
	}
	f.config = config
}

// Disable turns off the failpoint and releases blocked and paused executions and Wait callers.
func (f *Failpoint[T]) Disable() {
	f.install(actionConfig[T]{})
}

// Block holds executions until Disable or reconfiguration.
// FaultKey executions can also end when their context is done.
func (f *Failpoint[T]) Block() {
	f.install(actionConfig[T]{
		action:  ActionBlock,
		release: make(chan struct{}),
		arrived: make(chan struct{}),
	})
}

// Pause delays executions independently for duration. Disabling or reconfiguring ends active pauses.
// FaultKey executions can also end when their context is done.
func (f *Failpoint[T]) Pause(duration time.Duration) {
	f.install(actionConfig[T]{
		action:   ActionPause,
		duration: duration,
		release:  make(chan struct{}),
	})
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
	if f.config.action != ActionBlock {
		f.mu.Unlock()
		return ErrNotBlocking
	}
	if f.config.hasArrived {
		f.mu.Unlock()
		return nil
	}
	arrived, release := f.config.arrived, f.config.release
	f.mu.Unlock()

	select {
	case <-arrived:
		return nil
	case <-release:
		// If both channels are closed, arrival wins.
		select {
		case <-arrived:
			return nil
		default:
			return ErrNotBlocking
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Return makes Execute return value and true, and makes Fail return value.
func (f *Failpoint[T]) Return(value T) {
	f.install(actionConfig[T]{action: ActionReturn, value: value})
}

// Call makes Execute return fn's result and true, and makes Fail return fn's result.
// Callbacks may run concurrently, reenter the failpoint, and outlive Disable or reconfiguration.
func (f *Failpoint[T]) Call(fn func() T) {
	f.install(actionConfig[T]{action: ActionCall, callback: func(any) T { return fn() }})
}

// CallWith passes fn the execution argument, or the zero value of A if the argument is absent or
// cannot be asserted to A.
func (f *Failpoint[T]) CallWith[A any](fn func(A) T) {
	f.install(actionConfig[T]{
		action: ActionCall,
		callback: func(arg any) T {
			if value, ok := arg.(A); ok {
				return fn(value)
			}
			var zero A
			return fn(zero)
		},
	})
}

// execute snapshots the configuration so waits and callbacks can run without the failpoint lock.
func (f *Failpoint[T]) execute(ctx context.Context, registry *Registry, arg any, scope Scope) (value T, ok bool, err error) {
	f.mu.Lock()
	if f.config.action == ActionNone {
		f.mu.Unlock()
		return value, false, nil
	}
	config := f.config
	f.totalFires++
	if config.action == ActionBlock && !config.hasArrived {
		f.config.hasArrived = true
		close(config.arrived)
	}
	f.mu.Unlock()

	registry.emitFire(f.name, scope, 0, nil, config.action)
	switch config.action {
	case ActionReturn, ActionOn:
		return config.value, true, nil
	case ActionCall:
		return config.callback(arg), true, nil
	case ActionBlock:
		select {
		case <-config.release:
		case <-ctx.Done():
			return value, false, ctx.Err()
		}
	case ActionPause:
		return value, false, waitDelay(ctx, config.duration, config.release)
	default:
	}
	return value, false, nil
}

func waitDelay(ctx context.Context, duration time.Duration, release <-chan struct{}) error {
	if duration <= 0 {
		return nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-release:
	case <-ctx.Done():
	}
	return ctx.Err()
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
		panic(fmt.Sprintf("failpoint: %T is not a failpoint of a Switch, FaultKey, or HookKey", fp))
	}
}

// New creates a disabled failpoint for key. Register it with Registry.Set.
func New[F any](key KeyOf[F]) F {
	return key.NewFailpoint()
}

// On makes Trip return true and returns f for chaining.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.engine.install(actionConfig[bool]{action: ActionOn, value: true})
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

// Pause delays executions independently for duration. Disabling or reconfiguring ends active pauses.
func (f *SwitchFailpoint) Pause(duration time.Duration) {
	f.engine.Pause(duration)
}

// Disable turns off the failpoint and releases blocked and paused executions and Wait callers.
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
