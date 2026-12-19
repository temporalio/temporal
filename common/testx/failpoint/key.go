package failpoint

import (
	"context"
	"slices"
)

// keyBase is what the keys of every kind have in common. A hook key is undeclared, so its
// description is empty.
type keyBase struct {
	name        string
	description string
}

// Name returns the failpoint name.
func (k keyBase) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to the key's
// constructor. It is empty for an undeclared key.
func (k keyBase) Description() string {
	return k.description
}

func (k keyBase) String() string {
	return k.name
}

// KeyOf associates a key with its failpoint type.
type KeyOf[F Handle] interface {
	anyKey
	newHandle() F
}

type anyKey interface {
	Name() string
	registryKey() registryKey
}

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is either on
// or off and carries no value.
type Switch struct {
	keyBase
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, kindSwitch, opts)
	return Switch{keyBase{name: name, description: description}}
}

func (k Switch) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindSwitch}
}

func (k Switch) newHandle() *SwitchFailpoint {
	return &SwitchFailpoint{fp: &Failpoint[bool]{key: k.registryKey()}}
}

// Trip reports whether the switch is on for the scope. Among the failpoints registered for the key,
// the most specific unspent match applies; one without a matcher applies when no other
// matches. A failpoint that applies decides, even when it is off. Otherwise the first rule that
// matches the key and the scope decides; see Registry.SetRules.
// With FromCtx, the first registry in attachment order where a failpoint applies or a rule matches
// decides, even when the switch stays off.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(ctx context.Context, registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	if registry.ctxSource {
		scope := scopeWithContext(ctx, scope)
		for _, r := range contextRegistries(ctx) {
			if !r.Configured() {
				continue
			}
			// The first registry with a failpoint or a rule for the switch decides, even when it is off.
			if on, decided := k.tripWithScope(ctx, r, scope); decided {
				return on
			}
		}
		return false
	}
	on, _ := k.tripWithScope(ctx, registry, scopeWithContext(ctx, scope))
	return on
}

// tripWithScope reports whether the switch is on, and whether a failpoint or a rule of registry decided it.
func (k Switch) tripWithScope(ctx context.Context, registry *Registry, scope Scope) (on, decided bool) {
	key := k.registryKey()
	if on, applies, _, _ := executeRegistered[bool](ctx, registry, key, nil, scope); applies {
		return on, true
	}
	result := registry.fireRule(ctx, key, scope)
	return result.fired, result.matched
}

// FaultKey is the key of a failpoint that can inject an error or hold an execution.
type FaultKey struct {
	keyBase
}

// NewFaultKey declares a fault key with the same name and description requirements as NewSwitch.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	declare(name, description, kindFault, opts)
	return FaultKey{keyBase{name: name, description: description}}
}

func (k FaultKey) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindFault}
}

func (k FaultKey) newHandle() *FaultFailpoint {
	return &FaultFailpoint{key: k.registryKey()}
}

// HasCandidates reports whether any registration or rule addresses this key, before checking scope.
func (k FaultKey) HasCandidates(registry *Registry) bool {
	if registry == nil {
		return false
	}
	key := k.registryKey()
	snapshot := registry.snapshot()
	for _, registration := range snapshot.registrations[key] {
		if !registration.entry.isSpent() {
			return true
		}
	}
	return snapshot.rules != nil && len(snapshot.rules.candidates(key)) > 0
}

// Fail returns the configured error, or nil if no error is injected. When no registered failpoint
// applies, the first matching rule decides whether to hold the call and what error to return.
// A rule delay released by a rules update returns nil.
// A wait interrupted by ctx returns ctx.Err().
// A nil Registry has no failpoints or rules.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	err, _ := k.ExecuteWith(ctx, registry, nil, scope...)
	return err
}

// FailWith is Fail with an argument for callbacks configured by CallWith.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	err, _ := k.ExecuteWith(ctx, registry, arg, scope...)
	return err
}

// Execute is Fail that also reports whether a failpoint or rule injected the outcome of the call: an error,
// or nil from Return(nil) or from a callback. Fail returns nil both for no injection and for an injected nil.
// A hold or a pause lets the call go on, so it injects nothing, but an error that releases a held execution
// is the outcome. It returns the error first, as ValueKey.Execute returns the value first.
//
//nolint:revive // the injected outcome comes first, like the value of ValueKey.Execute
func (k FaultKey) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (err error, injected bool) {
	return k.ExecuteWith(ctx, registry, nil, scope...)
}

// ExecuteWith is Execute with an argument for callbacks configured by CallWith.
//
//nolint:revive // see Execute
func (k FaultKey) ExecuteWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) (err error, injected bool) {
	if registry == nil {
		return nil, false
	}
	scope = scopeWithContext(ctx, scope)
	if registry.ctxSource {
		return k.executeFromContext(ctx, arg, scope)
	}
	return k.executeWithScope(ctx, registry, arg, scope)
}

//nolint:revive // see Execute
func (k FaultKey) executeFromContext(ctx context.Context, arg any, scope Scope) (error, bool) {
	for _, r := range contextRegistries(ctx) {
		if !r.Configured() {
			continue
		}
		if err, injected := k.executeWithScope(ctx, r, arg, scope); err != nil || injected {
			return err, injected
		}
	}
	return nil, false
}

func (k FaultKey) failWithScope(ctx context.Context, registry *Registry, arg any, scope Scope) error {
	err, _ := k.executeWithScope(ctx, registry, arg, scope)
	return err
}

//nolint:revive // see Execute
func (k FaultKey) executeWithScope(ctx context.Context, registry *Registry, arg any, scope Scope) (error, bool) {
	key := k.registryKey()
	if value, applies, action, err := executeRegistered[error](ctx, registry, key, arg, scope); applies {
		if action != ActionReturn && action != ActionCall {
			return err, false
		}
		if err != nil {
			// The release of a gate gave the call this error.
			return err, true
		}
		return value, true
	}
	result := registry.fireRule(ctx, key, scope)
	if result.delay > 0 {
		config := actionConfig[error]{
			action:   ActionPause,
			duration: result.delay,
			released: result.released,
		}
		if released, err := config.holdUntilReleased(ctx); released || err != nil {
			return err, false
		}
	}
	return result.err, result.err != nil
}

func executeRegistered[T any](ctx context.Context, registry *Registry, key registryKey, arg any, scope Scope) (T, bool, Action, error) {
	var zero T
	var skip []entry
	for {
		reg := registry.lookup(key, scope, skip)
		if reg == nil {
			return zero, false, ActionNone, nil
		}
		fp, ok := reg.entry.(*Failpoint[T])
		if !ok {
			return zero, false, ActionNone, nil
		}
		value, applies, action, err := fp.execute(ctx, &registry.handlers, arg)
		if applies {
			// A replacement disables the old failpoint after publishing the new registration.
			if action == ActionNone && !slices.Contains(registry.snapshot().registrations[key], reg) {
				continue
			}
			return value, true, action, err
		}
		// Another execution spent the action after lookup selected it, or a When predicate rejected
		// this execution: look for a less specific registration.
		skip = append(skip, reg.entry)
	}
}

// ValueKey is the key of a failpoint that injects a value of type T in place of what the code under test
// computes, and carries every other action of a failpoint: holds, gates, pauses, panics, callbacks, and
// recurrence. Use it when the injected result is not an error. To inject an error, use FaultKey.
//
// A value key exists in the process only. Remote control and rules address keys by name and cannot
// name a type, so they cannot see it, and ListFailpoints does not list it.
type ValueKey[T any] struct {
	keyBase
}

// NewValueKey declares a named value key with the same name and description requirements as
// NewSwitch.
func NewValueKey[T any](name, description string, opts ...KeyOption) ValueKey[T] {
	declare(name, description, kindValue, opts)
	return ValueKey[T]{keyBase{name: name, description: description}}
}

func (k ValueKey[T]) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindValue}
}

func (k ValueKey[T]) newHandle() *Failpoint[T] {
	return &Failpoint[T]{key: k.registryKey()}
}

// Execute returns the value that a failpoint injects, and whether one did. The failpoint registered for
// the scope that is most specific decides, as for FaultKey. A failpoint that holds, gates or pauses the
// execution lets it go on afterwards without a value, as one that is off does, and one that panics
// panics.
//
// An execution that ctx ends while it is held returns false, and the caller sees ctx.Err(). A value
// has no place for the error that releases an execution from a gate, so it is dropped: release the
// gate of a value key with UnblockOne(nil). A nil Registry has no failpoints.
//
// Name the type of what the code computes, so that a pair of results is a struct:
//
//	if injected, ok := FileOpen.Execute(ctx, registry); ok {
//		return injected.File, injected.Err
//	}
func (k ValueKey[T]) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (value T, injected bool) {
	if registry == nil {
		return value, false
	}
	if registry.ctxSource {
		scope := scopeWithContext(ctx, scope)
		for _, r := range contextRegistries(ctx) {
			if !r.Configured() {
				continue
			}
			if value, injected, err := k.executeWithScope(ctx, r, scope); err != nil || injected {
				return value, injected
			}
		}
		return value, false
	}
	value, injected, _ = k.executeWithScope(ctx, registry, scopeWithContext(ctx, scope))
	return value, injected
}

func (k ValueKey[T]) executeWithScope(ctx context.Context, registry *Registry, scope Scope) (T, bool, error) {
	value, applies, action, err := executeRegistered[T](ctx, registry, k.registryKey(), nil, scope)
	if !applies || err != nil || (action != ActionReturn && action != ActionCall) {
		var zero T
		return zero, false, err
	}
	return value, true, nil
}
