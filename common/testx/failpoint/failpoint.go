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

	// mu guards config and its revision.
	mu       sync.Mutex
	config   actionConfig[T]
	revision uint64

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
	state() (Action, bool)
	Disable()
	isSpent() bool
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

func (f *Failpoint[T]) isSpent() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.config.spent
}

// New creates a disabled failpoint for key. Register it with Registry.Set.
func New[F Handle](key KeyOf[F]) F {
	return key.newHandle()
}

func (f *Failpoint[T]) configure(config actionConfig[T], opts ...Option) {
	for _, opt := range opts {
		opt.apply(&config.actionOptions)
	}
	if config.remaining < 0 {
		config.action = ActionNone
		config.spent = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.config.released != nil {
		close(f.config.released)
	}
	if f.config.gate != nil {
		f.config.gate.close()
	}
	f.config = config
	f.revision++
}

// Disable turns the failpoint off. Executions that it holds with Block, Gate, or Pause are released, as by
// any reconfiguration. It keeps TotalFires and the recorded misses.
func (f *Failpoint[T]) Disable() {
	f.configure(actionConfig[T]{})
}

// Return configures the value returned when the failpoint fires.
func (f *Failpoint[T]) Return(value T, opts ...Option) {
	f.configure(actionConfig[T]{action: ActionReturn, value: value}, opts...)
}

// Call configures a callback whose result is returned when the failpoint fires.
// Callbacks may run concurrently, reenter the failpoint, and outlive reconfiguration.
func (f *Failpoint[T]) Call(fn func(context.Context) T, opts ...Option) {
	f.CallWith(func(ctx context.Context, _ any) T { return fn(ctx) }, opts...)
}

// CallWith is Call with an argument. An absent argument gives fn the zero value of A.
// An incompatible argument type panics when the failpoint executes.
func (f *Failpoint[T]) CallWith[A any](fn func(context.Context, A) T, opts ...Option) {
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
	}, opts...)
}

// Block holds executions until the failpoint is disabled or reconfigured, or their context ends.
// It returns a function that waits for an execution to reach this block. The function returns nil
// on arrival, ErrNotBlocking if the block is released first, and ctx.Err() if ctx ends.
func (f *Failpoint[T]) Block(opts ...Option) (waitBlocked func(context.Context) error) {
	config := actionConfig[T]{
		action:   ActionBlock,
		released: make(chan struct{}),
		arrived:  make(chan struct{}),
	}
	f.configure(config, opts...)
	return config.waitBlocked
}

// Gate holds executions until they are released, the failpoint is disabled or reconfigured,
// or their context ends.
func (f *Failpoint[T]) Gate() *Gate {
	gate := &Gate{}
	f.configure(actionConfig[T]{action: ActionBlock, gate: gate})
	return gate
}

// Pause delays each execution for duration. The pause can end early just like a block.
func (f *Failpoint[T]) Pause(duration time.Duration, opts ...Option) {
	f.configure(actionConfig[T]{action: ActionPause, duration: duration, released: make(chan struct{})}, opts...)
}

// Panic configures the failpoint to panic with value when it fires.
func (f *Failpoint[T]) Panic(value any, opts ...Option) {
	f.configure(actionConfig[T]{action: ActionPanic, panicValue: value}, opts...)
}

func (f *Failpoint[T]) begin(ctx context.Context, arg any) (actionConfig[T], *gateWaiter) {
	f.mu.Lock()
	for f.config.action != ActionNone && len(f.config.predicates) != 0 {
		options, revision := f.config.actionOptions, f.revision
		f.mu.Unlock()
		matches := options.matches(arg)
		f.mu.Lock()
		if revision != f.revision {
			continue
		}
		if !matches {
			f.mu.Unlock()
			return actionConfig[T]{}, nil
		}
		break
	}

	config := f.config
	if config.action == ActionNone {
		f.mu.Unlock()
		return config, nil
	}
	f.totalFires.Add(1)
	var waiter *gateWaiter
	if config.gate != nil {
		waiter = config.gate.arrive(ctx)
	} else if config.action == ActionBlock && !config.hasArrived() {
		close(config.arrived)
	}
	if f.config.remaining > 0 {
		f.config.remaining--
		if f.config.remaining == 0 {
			// Preserve the release channel so Disable or reconfiguration can still end an in-flight hold.
			f.config = actionConfig[T]{
				spent:    true,
				released: config.released,
			}
		}
	}
	f.mu.Unlock()
	return config, waiter
}

// execute snapshots the configuration so callbacks, waits, and panics run without the failpoint lock.
// A spent action tells the caller to look for another registration.
func (f *Failpoint[T]) execute(ctx context.Context, handlers *eventHandlers, arg any, scope Scope) (value T, applies bool, err error) {
	config, waiter := f.begin(ctx, arg)
	if config.action == ActionNone {
		return value, !config.spent, nil
	}
	applies = true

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
		return value, applies, nil
	}
	// Report before a hold, so that a handler sees the fire while the execution waits.
	fire.Err = errorOf(config.value)
	report()

	switch config.action {
	case ActionReturn:
		return config.value, applies, nil
	case ActionBlock, ActionPause:
		return value, applies, config.hold(ctx, waiter)
	case ActionPanic:
		//nolint:forbidigo // The failpoint is configured to inject this panic.
		panic(config.panicValue)
	default:
		return value, applies, nil
	}
}

// errorOf returns v as an error, or nil if it is not one.
func errorOf(v any) error {
	err, _ := v.(error) //nolint:revive // a value that is not an error records no error
	return err
}

// hold is what an execution does while a block, a gate or a pause holds it.
func (c actionConfig[T]) hold(ctx context.Context, waiter *gateWaiter) error {
	if waiter != nil {
		return c.gate.wait(waiter)
	}
	_, err := c.holdUntilReleased(ctx)
	return err
}

func (f *Failpoint[T]) state() (Action, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.config.action, f.config.remaining == Once
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *Failpoint[T]) TotalFires() int64 {
	return f.totalFires.Load()
}

// FaultFailpoint injects an error or holds an execution at a fault key.
type FaultFailpoint = Failpoint[error]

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
func (f *SwitchFailpoint) On(opts ...Option) *SwitchFailpoint {
	f.fp.Return(true, opts...)
	return f
}

// Panic configures the failpoint to panic with value when it fires.
func (f *SwitchFailpoint) Panic(value any, opts ...Option) {
	f.fp.Panic(value, opts...)
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *SwitchFailpoint) TotalFires() int64 {
	return f.fp.TotalFires()
}
