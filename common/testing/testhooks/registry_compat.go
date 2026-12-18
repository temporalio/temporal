package testhooks

import "go.temporal.io/testx/failpoint"

// RegistryInput accepts both forms during the migration to native failpoint keys.
type RegistryInput interface {
	TestHooks | *failpoint.Registry
}

// RegistryOf returns the registry shared by either form of input.
func RegistryOf[T RegistryInput](input T) *failpoint.Registry {
	switch value := any(input).(type) {
	case TestHooks:
		return value.registry
	case *failpoint.Registry:
		return value
	}
	return nil
}

// RegistryAs adapts a registry to the argument type inferred from a constructor.
func RegistryAs[T RegistryInput](registry *failpoint.Registry) T {
	var zero T
	if _, ok := any(zero).(TestHooks); ok {
		return any(NewTestHooksOn(registry)).(T) //nolint:revive // T is TestHooks in this branch.
	}
	return any(registry).(T) //nolint:revive // T is *failpoint.Registry in this branch.
}
