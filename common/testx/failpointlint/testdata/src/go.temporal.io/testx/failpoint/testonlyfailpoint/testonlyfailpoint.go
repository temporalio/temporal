// Package testonlyfailpoint is a stub with the call shapes failpointlint recognizes.
package testonlyfailpoint

const Enabled = false

type TestHooks struct{}

type Key[T any, S any] struct{}

func Get[T any, S any](TestHooks, Key[T, S], S) (T, bool) { var zero T; return zero, false }

func Call[S any](TestHooks, Key[func(), S], S) {}
