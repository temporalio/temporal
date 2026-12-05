package failpoint

import "context"

// KeyOf associates a key with its failpoint type.
type KeyOf[F any] interface {
	AnyKey
	// NewFailpoint returns a failpoint for the key, which is off.
	NewFailpoint() F
}

// AnyKey is a key of any kind.
type AnyKey interface {
	Name() string
	anyKey()
}

// Switch is a failpoint key for taking an alternate branch.
type Switch struct {
	name string
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, KeyKindSwitch, opts)
	return Switch{name: name}
}

// Name returns the failpoint name.
func (k Switch) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewSwitch. It
// is empty for an undeclared key.
func (k Switch) Description() string {
	return declaredDescription(k.name)
}

func (k Switch) String() string {
	return k.name
}

func (k Switch) anyKey() {}

// NewFailpoint returns a failpoint for the switch, which is off.
func (k Switch) NewFailpoint() *SwitchFailpoint {
	return &SwitchFailpoint{engine: &Failpoint[bool]{name: k.name}}
}

// Trip reports whether the switch takes its alternate branch. A matching registration overrides rules,
// even if disabled. Only On trips a registered switch. Otherwise the first matching rule decides.
//
// A nil Registry has no failpoints and no rules. See Registry.NeverExecuted for execution tracking.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	fp, result := registry.resolve(k.name, scope)
	if fp == nil {
		return result.fired
	}
	typed, ok := fp.(*Failpoint[bool])
	if !ok {
		return false
	}
	on, _, _ := typed.execute(context.Background(), registry, nil, scope)
	return on
}

// FaultKey is a failpoint key for injecting an error or delay.
type FaultKey struct {
	name string
}

// NewFaultKey declares a fault key with the same name and description requirements as NewSwitch.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	declare(name, description, KeyKindFault, opts)
	return FaultKey{name: name}
}

// Name returns the failpoint name.
func (k FaultKey) Name() string {
	return k.name
}

// Description returns the declared description.
func (k FaultKey) Description() string {
	return declaredDescription(k.name)
}

func (k FaultKey) String() string {
	return k.name
}

func (k FaultKey) anyKey() {}

// NewFailpoint returns a failpoint for the fault key, which is off.
func (k FaultKey) NewFailpoint() *Failpoint[error] {
	return &Failpoint[error]{name: k.name}
}

// Fail uses a matching registration or the first matching rule. It returns a configured error, or
// nil if no error is configured or a wait completes or is released. If ctx ends during a Block,
// Pause, or rule delay, Fail returns ctx.Err().
//
// A nil Registry has no failpoints or rules. See Registry.NeverExecuted for execution tracking.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	return k.FailWith(ctx, registry, nil, scope...)
}

// FailWith is Fail with an argument for callbacks configured by CallWith.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if registry == nil {
		return nil
	}
	fp, result := registry.resolve(k.name, scope)
	if fp == nil {
		if result.delay > 0 {
			return waitDelay(ctx, result.delay, nil)
		}
		return result.err
	}
	typed, ok := fp.(*Failpoint[error])
	if !ok {
		return nil
	}
	value, _, err := typed.execute(ctx, registry, arg, scope)
	if err != nil {
		return err
	}
	return value
}

// HookKey is the key of a test hook: a value that a test supplies to a call site.
// Code other than testhooks should use Switch or FaultKey.
type HookKey[T any] struct {
	name string
}

// NewHookKey creates a test hook key without declaring it for rules.
func NewHookKey[T any](name string) HookKey[T] {
	return HookKey[T]{name: name}
}

// Name returns the failpoint name.
func (k HookKey[T]) Name() string {
	return k.name
}

func (k HookKey[T]) String() string {
	return k.name
}

func (k HookKey[T]) anyKey() {}

// NewFailpoint returns a failpoint for the key, which is off.
func (k HookKey[T]) NewFailpoint() *Failpoint[T] {
	return &Failpoint[T]{name: k.name}
}

// Execute returns the value that the failpoint for the scope sets, and true. It returns the zero
// value and false if no failpoint applies, the failpoint is off, or a blocked or paused execution
// resumes.
// It uses the same registration lookup as Switch.Trip and ignores rules.
//
// A nil Registry has no failpoints.
func (k HookKey[T]) Execute(registry *Registry, scope ...ScopeValue) (T, bool) {
	return k.ExecuteWith(registry, nil, scope...)
}

// ExecuteWith is Execute with an argument for callbacks configured by CallWith.
func (k HookKey[T]) ExecuteWith(registry *Registry, arg any, scope ...ScopeValue) (value T, ok bool) {
	if registry == nil {
		return value, false
	}
	fp, ok := registry.lookup(k.name, scope).(*Failpoint[T])
	if !ok {
		return value, false
	}
	value, ok, _ = fp.execute(context.Background(), registry, arg, scope)
	return value, ok
}
