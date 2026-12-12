// Package failpoint switches branches and injects errors at named points in code under test.
package failpoint

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// Failpoint supplies a test value at its key. A new failpoint starts disabled.
type Failpoint[T any] struct {
	key registryKey

	// mu guards config.
	mu     sync.Mutex
	config actionConfig[T]

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires atomic.Int64

	missRecorder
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
	return key.newHandle()
}

func (f *Failpoint[T]) configure(config actionConfig[T]) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.config.released != nil {
		close(f.config.released)
	}
	f.config = config
}

// Disable turns the failpoint off. Executions that it holds with Block or Pause are released, as by
// any reconfiguration. It keeps TotalFires and the recorded misses.
func (f *Failpoint[T]) Disable() {
	f.configure(actionConfig[T]{})
}

// Return configures the value returned when the failpoint fires.
func (f *Failpoint[T]) Return(value T) {
	f.configure(actionConfig[T]{action: ActionReturn, value: value})
}

// Call configures a callback whose result is returned when the failpoint fires.
// Callbacks may run concurrently, reenter the failpoint, and outlive reconfiguration.
func (f *Failpoint[T]) Call(fn func(context.Context) T) {
	f.CallWith(func(ctx context.Context, _ any) T { return fn(ctx) })
}

// CallWith is Call with an argument. An absent argument gives fn the zero value of A.
// An incompatible argument type panics when the failpoint executes.
func (f *Failpoint[T]) CallWith[A any](fn func(context.Context, A) T) {
	f.configure(actionConfig[T]{
		action: ActionCall,
		callback: func(ctx context.Context, arg any) T {
			if arg == nil {
				var zero A
				return fn(ctx, zero)
			}
			value, ok := arg.(A)
			if !ok {
				//nolint:forbidigo // a mismatched callback argument is a programming error
				panic(fmt.Sprintf("failpoint: callback argument has type %T, want %v", arg, reflect.TypeFor[A]()))
			}
			return fn(ctx, value)
		},
	})
}

// Block holds executions until the failpoint is disabled or reconfigured, or their context ends.
// It returns a function that waits for an execution to reach this block. The function returns nil
// on arrival, ErrNotBlocking if the block is released first, and ctx.Err() if ctx ends.
func (f *Failpoint[T]) Block() (waitBlocked func(context.Context) error) {
	config := actionConfig[T]{action: ActionBlock, released: make(chan struct{}), arrived: make(chan struct{})}
	f.configure(config)
	return config.waitBlocked
}

// Pause delays each execution for duration. The pause can end early just like a block.
func (f *Failpoint[T]) Pause(duration time.Duration) {
	f.configure(actionConfig[T]{action: ActionPause, duration: duration, released: make(chan struct{})})
}

// execute snapshots the configuration so callbacks and waits run without the failpoint lock.
func (f *Failpoint[T]) execute(ctx context.Context, handlers *eventHandlers, arg any, scope Scope) (value T, err error) {
	f.mu.Lock()
	if f.config.action == ActionNone {
		f.mu.Unlock()
		return value, nil
	}
	f.totalFires.Add(1)
	config := f.config
	if config.action == ActionBlock && !config.hasArrived() {
		close(config.arrived)
	}
	f.mu.Unlock()

	list := handlers.snapshot()
	fire := Fire{
		Decision: Decision{Name: f.key.name},
		Action:   config.action,
		Delay:    max(config.duration, 0),
	}
	report := func() { list.sendFire(ctx, fire, scope, nil) }

	if config.action == ActionCall {
		// Report after the callback, which gives the error, and also if it panics.
		defer report()
		value = config.callback(ctx, arg)
		fire.Err = errorOf(value)
		return value, nil
	}
	// Report before a hold, so that a handler sees the fire while the execution waits.
	fire.Err = errorOf(config.value)
	report()

	switch config.action {
	case ActionReturn:
		return config.value, nil
	case ActionBlock, ActionPause:
		_, err = config.holdUntilReleased(ctx)
		return value, err
	default:
		return value, nil
	}
}

// errorOf returns v as an error, or nil if it is not one.
func errorOf(v any) error {
	err, _ := v.(error) //nolint:revive // a value that is not an error records no error
	return err
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *Failpoint[T]) TotalFires() int64 {
	return f.totalFires.Load()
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

// On turns the failpoint on: Trip returns true. Call Disable to turn it off.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.fp.Return(true)
	return f
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.fp.TotalFires()
}
