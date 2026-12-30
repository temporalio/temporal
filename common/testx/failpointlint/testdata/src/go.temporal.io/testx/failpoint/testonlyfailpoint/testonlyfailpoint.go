// Package testonlyfailpoint is a stub with the call shapes failpointlint recognizes.
package testonlyfailpoint

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

const Enabled = false

type Registry = failpoint.Registry
type Dimension = failpoint.Dimension
type ScopeValue = failpoint.ScopeValue
type KeyOption interface{}

var (
	FromCtx      = failpoint.FromCtx
	NewDimension = failpoint.NewDimension
)

type FaultKey struct{}

func NewFaultKey(string, string, ...KeyOption) FaultKey { return FaultKey{} }

func (FaultKey) Fail(context.Context, *Registry, ...ScopeValue) error { return nil }

func (FaultKey) FailWith(context.Context, *Registry, any, ...ScopeValue) error { return nil }

func (FaultKey) Execute(context.Context, *Registry, ...ScopeValue) (error, bool) { return nil, false }

func (FaultKey) ExecuteWith(context.Context, *Registry, any, ...ScopeValue) (error, bool) {
	return nil, false
}

type ValueKey[T any] struct{}

func NewValueKey[T any](string, string, ...KeyOption) ValueKey[T] { return ValueKey[T]{} }

func (ValueKey[T]) Execute(context.Context, *Registry, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

func Call(context.Context, ValueKey[func()], *Registry, ...ScopeValue) {}

type Key[T any, S any] struct{}

func CallLegacy[S any](*Registry, Key[func(), S], S) {}

type Switch struct{}

func NewSwitch(string, string, ...KeyOption) Switch { return Switch{} }

func (Switch) Trip(context.Context, *Registry, ...ScopeValue) bool { return false }

func DeclareError(_ string, err error) error { return err }
