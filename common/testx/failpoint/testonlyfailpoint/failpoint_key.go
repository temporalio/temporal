package testonlyfailpoint

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

type coreFaultKey = failpoint.FaultKey

// FaultKey is a [failpoint.FaultKey] whose execution methods require test_dep.
type FaultKey struct{ coreFaultKey }

// NewFaultKey declares a fault key in the core catalog.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return FaultKey{failpoint.NewFaultKey(name, description, opts...)}
}

// Fail returns the error from [failpoint.FaultKey.Fail] when enabled.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	if !Enabled {
		return nil
	}
	return k.coreFaultKey.Fail(ctx, registry, scope...)
}

// FailWith is Fail with an argument for configured callbacks.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if !Enabled {
		return nil
	}
	return k.coreFaultKey.FailWith(ctx, registry, arg, scope...)
}

// Execute is Fail that also reports whether an outcome was injected.
//
//nolint:revive // The injected outcome comes first, as in the core API.
func (k FaultKey) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (err error, injected bool) {
	if !Enabled {
		return nil, false
	}
	return k.coreFaultKey.Execute(ctx, registry, scope...)
}

// ExecuteWith is Execute with an argument for configured callbacks.
//
//nolint:revive // The injected outcome comes first, as in the core API.
func (k FaultKey) ExecuteWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) (err error, injected bool) {
	if !Enabled {
		return nil, false
	}
	return k.coreFaultKey.ExecuteWith(ctx, registry, arg, scope...)
}

type coreValueKey[T any] = failpoint.ValueKey[T]

// ValueKey is a [failpoint.ValueKey] whose execution methods require test_dep.
type ValueKey[T any] struct{ coreValueKey[T] }

// NewValueKey declares a value key in the core catalog.
func NewValueKey[T any](name, description string, opts ...KeyOption) ValueKey[T] {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return ValueKey[T]{failpoint.NewValueKey[T](name, description, opts...)}
}

// Execute reports the injected value, if any, when enabled.
func (k ValueKey[T]) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (value T, injected bool) {
	if !Enabled {
		return value, false
	}
	return k.coreValueKey.Execute(ctx, registry, scope...)
}

type coreSwitch = failpoint.Switch

// Switch is a [failpoint.Switch] whose execution methods require test_dep.
type Switch struct{ coreSwitch }

// NewSwitch declares a switch in the core catalog.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return Switch{failpoint.NewSwitch(name, description, opts...)}
}

// Trip reports whether the switch is on for the scope when enabled.
func (k Switch) Trip(ctx context.Context, registry *Registry, scope ...ScopeValue) bool {
	if !Enabled {
		return false
	}
	return k.coreSwitch.Trip(ctx, registry, scope...)
}
