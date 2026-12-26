// Package failpoint is a stub with the call shapes failpointlint recognizes.
package failpoint

import "context"

type Registry struct{}

var FromCtx = &Registry{}

func NewRegistry() *Registry { return &Registry{} }

type Switch struct{}

func NewSwitch(string, string) Switch { return Switch{} }

func (Switch) Trip(context.Context, *Registry) bool { return false }

type FaultKey struct{}

func NewFaultKey(string, string) FaultKey { return FaultKey{} }

type ValueKey[T any] struct{}

func NewValueKey[T any](string, string) ValueKey[T] { return ValueKey[T]{} }

func DeclareError(string, error) error { return nil }

func (FaultKey) Fail(context.Context, *Registry) error { return nil }

func (FaultKey) FailWith(context.Context, *Registry, any) error { return nil }

func (FaultKey) Execute(context.Context, *Registry, ...ScopeValue) (error, bool) {
	return nil, false
}

func (FaultKey) ExecuteWith(context.Context, *Registry, any, ...ScopeValue) (error, bool) {
	return nil, false
}

func (ValueKey[T]) Execute(context.Context, *Registry, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

func (ValueKey[T]) ExecuteWith(context.Context, *Registry, any, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

type Dimension struct {
	name string
}

func NewDimension(name string) Dimension { return Dimension{name: name} }

func (d Dimension) Is[V ~string](value V) ScopeValue {
	return ScopeValue{dimension: d, value: string(value)}
}

type ScopeValue struct {
	dimension Dimension
	value     string
}

type Wrapper struct{}

func NewWrapper(string, string) Wrapper { return Wrapper{} }

func (Wrapper) Wrap[T any](context.Context, *Registry, any, func() (T, error)) (T, error) {
	var zero T
	return zero, nil
}

func (Wrapper) Do(context.Context, *Registry, any, func() error) error { return nil }

type Wrapper2[A, B any] struct{}

func NewWrapper2[A, B any](string, string, func(A) []ScopeValue, func(B) []ScopeValue) Wrapper2[A, B] {
	return Wrapper2[A, B]{}
}

func (Wrapper2[A, B]) Do(context.Context, *Registry, A, B, func() error) error { return nil }

func (Wrapper2[A, B]) Wrap[T any](context.Context, *Registry, A, B, func() (T, error)) (T, error) {
	var zero T
	return zero, nil
}

// Other has methods with the same names but no registry parameter.
type Other struct{}

func (Other) Trip(int) bool { return false }

func (Switch) ForScope(string) Switch { return Switch{} }
