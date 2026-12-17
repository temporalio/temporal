// Package testonlyfailpoint is a stub with the call shapes failpointlint recognizes.
package testonlyfailpoint

import "context"

const Enabled = false

type TestHooks struct{}

type Key[T any, S any] struct{}

func Get[T any, S any](TestHooks, Key[T, S], S) (T, bool) { var zero T; return zero, false }

func Call[S any](TestHooks, Key[func(), S], S) {}

type Registry struct{}
type ScopeValue string

type FaultKey struct{}

func NewFaultKey(string, string) FaultKey { return FaultKey{} }

func (FaultKey) Fail(context.Context, *Registry, ...ScopeValue) error { return nil }

func (FaultKey) FailWith(context.Context, *Registry, any, ...ScopeValue) error { return nil }

func (FaultKey) Execute(context.Context, *Registry, ...ScopeValue) (error, bool) { return nil, false }

func (FaultKey) ExecuteWith(context.Context, *Registry, any, ...ScopeValue) (error, bool) {
	return nil, false
}

func (FaultKey) FailCtx(context.Context, ...ScopeValue) error { return nil }

func (FaultKey) ExecuteCtx(context.Context, ...ScopeValue) (error, bool) { return nil, false }

type ValueKey[T any] struct{}

func NewValueKey[T any](string, string) ValueKey[T] { return ValueKey[T]{} }

func (ValueKey[T]) Execute(context.Context, *Registry, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

func (ValueKey[T]) ExecuteCtx(context.Context, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

type Switch struct{}

func NewSwitch(string, string) Switch { return Switch{} }

func (Switch) Trip(*Registry, ...ScopeValue) bool { return false }

func (Switch) TripCtx(context.Context, ...ScopeValue) bool { return false }

func DeclareError(_ string, err error) error { return err }
