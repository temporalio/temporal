//go:build !test_dep

package testonlyfailpoint

import "go.temporal.io/testx/failpoint"

// Enabled is false without the test_dep build tag: see Enabled in test_impl.go.
const Enabled = false

// Get gets the value of a test hook. In production mode it always returns the zero value and
// false, which hopefully the compiler will inline and remove the hook as dead code.
//
// Test hooks should be used very sparingly. See the package documentation.
func Get[T any, S any](_ *failpoint.Registry, _ Key[T, S], _ S) (T, bool) {
	var zero T
	return zero, false
}

// Call calls a func() hook if present.
//
// Test hooks should be used very sparingly. See the package documentation.
func Call[S any](_ *failpoint.Registry, _ Key[func(), S], _ S) {}

// Set is only to be used by test code together with the test_dep build tag.
func Set[T any, S any](_ *failpoint.Registry, _ Key[T, S], _ T, _ S) func() {
	//nolint:forbidigo // Setting a hook without test_dep is a test configuration error.
	panic("testonlyfailpoint.Set called but TestHooks are not enabled: use -tags=test_dep when running `go test`")
}

// NewKey returns a key that is ignored in production mode.
func NewKey[T any, S any]() Key[T, S] {
	return Key[T, S]{}
}

// Hook is an empty stub in production mode. NewHook and its methods are only available with -tags=test_dep.
type Hook struct{}

// NewHook requires the test_dep build tag.
func NewHook[T any, S any](_ Key[T, S], _ T) Hook {
	//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
	panic("testonlyfailpoint.NewHook called but TestHooks are not enabled: use -tags=test_dep when running `go test`")
}

// Scope requires the test_dep build tag.
func (h Hook) ScopeOf() any {
	//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
	panic("testonlyfailpoint.Hook used but TestHooks are not enabled: use -tags=test_dep when running `go test`")
}

// Apply requires the test_dep build tag.
func (h Hook) Apply(_ *failpoint.Registry, _ any) func() {
	//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
	panic("testonlyfailpoint.Hook used but TestHooks are not enabled: use -tags=test_dep when running `go test`")
}
