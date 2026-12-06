// Package failpoint switches branches and injects errors at named points in code under test.
package failpoint

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"
)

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
	action   Action
	value    T
	callback func(context.Context, any) T
	duration time.Duration

	// Each block or pause has its own release channel. Only arrival closes arrived.
	release    chan struct{}
	arrived    chan struct{}
	hasArrived bool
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

	if f.config.release != nil {
		close(f.config.release)
	}
	f.config = config
}

// Disable turns the failpoint off and releases blocked and paused executions.
func (f *Failpoint[T]) Disable() {
	f.install(actionConfig[T]{})
}

// Return configures the value returned when the failpoint fires.
func (f *Failpoint[T]) Return(value T) {
	f.install(actionConfig[T]{action: ActionReturn, value: value})
}

// Call configures a callback whose result is returned when the failpoint fires.
// Callbacks may run concurrently, reenter the failpoint, and outlive reconfiguration.
func (f *Failpoint[T]) Call(fn func(context.Context) T) {
	f.CallWith(func(ctx context.Context, _ any) T { return fn(ctx) })
}

// CallWith is Call with an argument. An absent argument gives fn the zero value of A.
// An incompatible argument type panics when the failpoint executes.
func (f *Failpoint[T]) CallWith[A any](fn func(context.Context, A) T) {
	f.install(actionConfig[T]{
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
func (f *Failpoint[T]) Block() {
	f.install(actionConfig[T]{action: ActionBlock, release: make(chan struct{}), arrived: make(chan struct{})})
}

// Pause delays each execution for duration. The pause can end early just like a block.
func (f *Failpoint[T]) Pause(duration time.Duration) {
	f.install(actionConfig[T]{action: ActionPause, duration: duration, release: make(chan struct{})})
}

// ErrNotBlocking indicates that Wait observed no block or that the block was released before arrival.
var ErrNotBlocking = errors.New("failpoint is not configured to block")

// Wait returns when an execution reaches the current block or ctx ends.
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
		// Arrival wins when both channels are closed.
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

// execute snapshots the configuration so callbacks and waits run without the failpoint lock.
func (f *Failpoint[T]) execute(ctx context.Context, arg any) (T, error) {
	var zero T
	f.mu.Lock()
	if f.config.action == ActionNone {
		f.mu.Unlock()
		return zero, nil
	}
	f.totalFires++
	config := f.config
	if config.action == ActionBlock && !config.hasArrived {
		f.config.hasArrived = true
		close(config.arrived)
	}
	f.mu.Unlock()

	switch config.action {
	case ActionReturn:
		return config.value, nil
	case ActionCall:
		return config.callback(ctx, arg), nil
	case ActionBlock, ActionPause:
		return zero, config.wait(ctx)
	default:
		return zero, nil
	}
}

func (c actionConfig[T]) wait(ctx context.Context) error {
	var timeout <-chan time.Time
	if c.action == ActionPause {
		if c.duration <= 0 {
			return nil
		}
		timer := time.NewTimer(c.duration)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-timeout:
	case <-c.release:
	case <-ctx.Done():
	}
	return ctx.Err()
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
// It releases blocked and paused executions.
func (f *SwitchFailpoint) Disable() {
	f.fp.Disable()
}

// On turns the failpoint on: Trip returns true. It returns the failpoint, so a test can inject
// and turn it on in one line and keep the handle.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.fp.Return(true)
	return f
}

// Call runs fn with context.Background() and makes Trip return false.
func (f *SwitchFailpoint) Call(fn func(context.Context)) {
	f.fp.Call(func(ctx context.Context) bool {
		fn(ctx)
		return false
	})
}

// Block holds executions until disabled or reconfigured, then Trip returns false.
func (f *SwitchFailpoint) Block() {
	f.fp.Block()
}

// Wait returns when an execution reaches the current block or ctx ends. See ErrNotBlocking.
func (f *SwitchFailpoint) Wait(ctx context.Context) error {
	return f.fp.Wait(ctx)
}

// Pause delays each execution for duration, then Trip returns false.
func (f *SwitchFailpoint) Pause(duration time.Duration) {
	f.fp.Pause(duration)
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.fp.TotalFires()
}
