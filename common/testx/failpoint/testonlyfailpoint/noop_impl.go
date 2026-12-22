//go:build !test_dep

package testonlyfailpoint

import "go.temporal.io/testx/failpoint"

// Enabled is false without the test_dep build tag. See Enabled in test_impl.go.
const Enabled = false

// Get looks up the value of a legacy test-only failpoint. Without test_dep it always returns
// the zero value and false, allowing the compiler to remove the call when it is inlined.
//
// Use test-only failpoints sparingly. See the package documentation.
func Get[T any, S any](_ *failpoint.Registry, _ Key[T, S], _ S) (T, bool) {
	var zero T
	return zero, false
}

// CallLegacy does nothing without test_dep. With the tag it invokes the registered callback, if present.
//
// Use test-only failpoints sparingly. See the package documentation.
func CallLegacy[S any](_ *failpoint.Registry, _ Key[func(), S], _ S) {}

// Set requires the test_dep build tag to register a legacy test-only failpoint.
func Set[T any, S any](_ *failpoint.Registry, _ Key[T, S], _ T, _ S) func() {
	//nolint:forbidigo // Setting a test-only failpoint without test_dep is a test configuration error.
	panic("testonlyfailpoint.Set requires test-only failpoints. Run `go test` with -tags=test_dep")
}

// NewKey returns a key that is ignored in production mode.
func NewKey[T any, S any]() Key[T, S] {
	return Key[T, S]{}
}

// Hook is a legacy test-only failpoint registration stub without test_dep. NewHook and the Hook methods
// require the tag.
type Hook struct{}

// NewHook requires the test_dep build tag to bind a legacy test-only failpoint key to a value.
func NewHook[T any, S any](_ Key[T, S], _ T) Hook {
	//nolint:forbidigo // Using a test-only failpoint without test_dep is a test configuration error.
	panic("testonlyfailpoint.NewHook requires test-only failpoints. Run `go test` with -tags=test_dep")
}

// ScopeOf requires the test_dep build tag.
func (h Hook) ScopeOf() any {
	//nolint:forbidigo // Using a test-only failpoint without test_dep is a test configuration error.
	panic("testonlyfailpoint.Hook requires test-only failpoints. Run `go test` with -tags=test_dep")
}

// Apply requires the test_dep build tag.
func (h Hook) Apply(_ *failpoint.Registry, _ any) func() {
	//nolint:forbidigo // Using a test-only failpoint without test_dep is a test configuration error.
	panic("testonlyfailpoint.Hook requires test-only failpoints. Run `go test` with -tags=test_dep")
}

// ApplyWithMatcher requires the test_dep build tag.
func (h Hook) ApplyWithMatcher(registry *Registry, scope any, _ Matcher) func() {
	return h.Apply(registry, scope)
}

func newValueHook[T any, S any](_ ValueKey[T], _ T, _ func(S) Matcher) Hook {
	//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
	panic("testonlyfailpoint.NewValueHook called but TestHooks are not enabled: use -tags=test_dep when running `go test`")
}
