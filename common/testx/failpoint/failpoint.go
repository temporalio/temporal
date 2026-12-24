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

	// mu guards the action configuration, its revision, and the remaining fires.
	mu        sync.Mutex
	config    actionConfig[T]
	revision  uint64
	remaining int

	// spent is written under mu and read without it during registration selection.
	spent atomic.Bool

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
	state() RegistrationState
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
	return f.spent.Load()
}

// New creates a disabled failpoint for key. Register it with Registry.Set.
func New[F Handle](key KeyOf[F]) F {
	return key.newHandle()
}

func (f *Failpoint[T]) configure(config actionConfig[T], opts ...Option) {
	for _, opt := range opts {
		opt.apply(&config.actionOptions)
	}
	retired := config.recurrence < 0
	if retired {
		if config.released != nil {
			close(config.released)
		}
		if config.gate != nil {
			config.gate.close()
		}
		config = actionConfig[T]{}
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
	f.remaining = int(config.recurrence)
	f.spent.Store(retired)
	f.revision++
}

// Disable turns the failpoint off. Executions that it holds with Block or Pause are released,
// as by any reconfiguration. It keeps TotalFires and the recorded misses.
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

// Block holds executions so that a test can step them through: it waits until executions are held with
// [Gate.WaitBlocked] or [Gate.Blocked], and releases them one at a time or all at once, with an error
// or none. An execution stays held until it is released, the failpoint is disabled or reconfigured, or its
// context ends. An execution whose context has already ended when it arrives does not fire.
func (f *Failpoint[T]) Block(opts ...Option) *Gate {
	gate := &Gate{}
	f.configure(actionConfig[T]{action: ActionBlock, gate: gate}, opts...)
	return gate
}

// UnblockOne releases the longest-waiting execution that the failpoint holds at its gate, so that its call returns
// err. It does nothing if the failpoint has no gate or holds no execution, as [Gate.UnblockOne] does.
func (f *Failpoint[T]) UnblockOne(err error) {
	if gate := f.currentGate(); gate != nil {
		gate.UnblockOne(err)
	}
}

// WaitBlocked waits until the failpoint holds an execution at its gate, like [Gate.WaitBlocked]. It returns
// ErrNotBlocked if the failpoint has no gate: it was never configured with Block, or has been disabled or
// reconfigured since.
func (f *Failpoint[T]) WaitBlocked(ctx context.Context) error {
	gate := f.currentGate()
	if gate == nil {
		return ErrNotBlocked
	}
	return gate.WaitBlocked(ctx)
}

// Blocked returns a channel for a select, like [Gate.Blocked]. It is closed at once if the failpoint has no gate.
func (f *Failpoint[T]) Blocked() <-chan struct{} {
	gate := f.currentGate()
	if gate == nil {
		return closedChannel
	}
	return gate.Blocked()
}

// currentGate returns the gate of the current configuration, or nil if it has none.
func (f *Failpoint[T]) currentGate() *Gate {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.config.gate
}

// Pause delays each execution for duration. The pause can end early just like a block.
func (f *Failpoint[T]) Pause(duration time.Duration, opts ...Option) {
	f.configure(actionConfig[T]{action: ActionPause, duration: duration, released: make(chan struct{})}, opts...)
}

// Panic configures the failpoint to panic with value when it fires.
func (f *Failpoint[T]) Panic(value any, opts ...Option) {
	f.configure(actionConfig[T]{action: ActionPanic, panicValue: value}, opts...)
}

// execute snapshots the configuration so callbacks, waits, and panics run without the failpoint lock.
// A spent action, or an execution that a When predicate rejected, tells the caller to look for
// another registration. action is the action that ran, and ActionNone for a registration that applies but does nothing, such as an off switch.
func (f *Failpoint[T]) execute(ctx context.Context, registry *Registry, reg *registration, arg any) (value T, applies bool, action Action, err error) {
	config, waiter, applies, err := f.begin(ctx, registry, reg, arg)
	if err != nil || config.action == ActionNone {
		return value, applies, config.action, err
	}
	if config.onLastFire != nil {
		defer config.onLastFire()
	}
	if waiter != nil {
		// Whatever ends the execution, the gate does not keep it, so that a stale entry cannot take a release.
		defer config.gate.leave(waiter)
	}
	if list := registry.handlers.snapshot(); list != nil {
		fire := Fire{
			KeyName: f.key.name,
			Action:  config.action,
			Delay:   max(config.duration, 0),
		}
		if config.action == ActionCall {
			// Report after the callback, which gives the error, and also if it panics.
			defer func() {
				fire.Err = errorOf(value)
				list.sendFire(ctx, fire)
			}()
		} else {
			// Report before a hold, so that a handler sees the fire while the execution waits.
			fire.Err = errorOf(config.value)
			list.sendFire(ctx, fire)
		}
	}

	switch config.action {
	case ActionReturn:
		return config.value, applies, config.action, nil
	case ActionCall:
		return config.callback(ctx, arg), applies, config.action, nil
	case ActionBlock, ActionPause:
		injected, err := config.hold(ctx, waiter)
		if injected {
			// A release gave the execution an error: that is the outcome of the call, as if a Return had injected it.
			return value, applies, ActionReturn, err
		}
		return value, applies, config.action, err
	case ActionPanic:
		//nolint:forbidigo // The failpoint is configured to inject this panic.
		panic(config.panicValue)
	default:
		return value, applies, config.action, nil
	}
}

func (f *Failpoint[T]) begin(ctx context.Context, registry *Registry, reg *registration, arg any) (actionConfig[T], *gateWaiter, bool, error) {
	for {
		options, revision := f.predicates()
		matches := options.matches(arg)
		if config, waiter, applies, done, err := f.claim(ctx, registry, reg, revision, matches); done {
			return config, waiter, applies, err
		}
	}
}

// predicates returns the predicates of the configured action and the revision of the configuration.
func (f *Failpoint[T]) predicates() (actionOptions, uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.config.action == ActionNone {
		return actionOptions{}, f.revision
	}
	return f.config.actionOptions, f.revision
}

// claim returns the configuration for an execution and claims one of its fires. It reports false if the
// configuration changed since predicates returned it, even one that had no predicates, so that the
// caller evaluates the predicates of the new configuration. A detached registration no longer applies.
func (f *Failpoint[T]) claim(ctx context.Context, registry *Registry, reg *registration, revision uint64, matches bool) (config actionConfig[T], waiter *gateWaiter, applies, done bool, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// The atomic snapshot read avoids taking the registry writer lock while holding f.mu.
	if !registry.isCurrent(f.key, reg) {
		return config, nil, false, true, nil
	}
	if revision != f.revision {
		return config, nil, false, false, nil
	}
	if !matches {
		return config, nil, false, true, nil
	}
	config = f.config
	if config.action == ActionNone {
		applies = !f.spent.Load()
		return config, nil, applies, true, nil
	}
	if config.gate != nil {
		waiter, err = config.gate.arrive(ctx)
		if err != nil {
			return config, nil, true, true, err
		}
	}
	f.totalFires.Add(1)
	if f.remaining != 1 {
		config.onLastFire = nil
	}
	if f.remaining > 0 {
		f.remaining--
		if f.remaining == 0 {
			// Preserve the release channel or gate so Disable or reconfiguration can still end an in-flight hold.
			f.config = actionConfig[T]{released: config.released, gate: config.gate}
			f.spent.Store(true)
			if config.gate != nil {
				config.gate.exhaust()
			}
		}
	}
	return config, waiter, true, true, nil
}

// errorOf returns v as an error, or nil if it is not one.
func errorOf(v any) error {
	err, _ := v.(error) //nolint:revive // a value that is not an error records no error
	return err
}

func (f *Failpoint[T]) state() RegistrationState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return RegistrationState{
		Action:         f.config.action,
		Once:           f.config.recurrence == Once,
		RemainingFires: f.remaining,
		Spent:          f.spent.Load(),
	}
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *Failpoint[T]) TotalFires() int64 {
	return f.totalFires.Load()
}

// FaultFailpoint injects an error or a panic, or holds an execution at a fault key.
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
