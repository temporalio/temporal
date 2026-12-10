// Package failpoint is a stub with the call shapes failpointlint recognizes.
package failpoint

import "context"

type Registry struct{}

type Switch struct{}

func NewSwitch(string, string) Switch { return Switch{} }

func (Switch) Trip(*Registry) bool { return false }

type Value[T any] struct{}

func (Value[T]) Execute(*Registry) (T, bool) { var zero T; return zero, false }

type FaultKey struct{}

func NewFaultKey(string, string) FaultKey { return FaultKey{} }

func (FaultKey) Fail(context.Context, *Registry) error { return nil }

func (FaultKey) FailWith(context.Context, *Registry, any) error { return nil }

// Other has methods with the same names but no registry parameter.
type Other struct{}

func (Other) Trip(int) bool { return false }

func (Switch) ForScope(string) Switch { return Switch{} }
