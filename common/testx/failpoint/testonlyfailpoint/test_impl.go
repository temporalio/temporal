//go:build test_dep

package testonlyfailpoint

import (
	"context"
	"sync"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
)

// storeKey identifies the legacy test-only failpoint store in a failpoint.Registry.
type storeKey struct{}

// Enabled is true with the test_dep build tag. Use `if Enabled { ... }` to guard work needed only
// by a test-only failpoint, such as building its scope. The compiler removes the block when
// Enabled is false.
const Enabled = true

type hookKey struct {
	id    keyID
	scope any
}

type hookEntry[T any] struct {
	value T
	_     byte // Each registration has a distinct address even when T has zero size.
}

// hookStore returns the active legacy test-only failpoints shared by callers using the same registry.
func hookStore(registry *failpoint.Registry) *sync.Map {
	return registry.Ext(storeKey{}, func() any { return &sync.Map{} }).(*sync.Map) //nolint:revive
}

// Get looks up the value of a legacy test-only failpoint in the registry.
//
// Use test-only failpoints sparingly. See the package documentation.
func Get[T any, S any](registry *failpoint.Registry, key Key[T, S], scope S) (T, bool) {
	var zero T
	if registry == nil {
		// A nil registry has no registered failpoints.
		return zero, false
	}
	if native, binding, ok := legacyValueKey(key); ok {
		return native.Execute(context.Background(), registry, binding.scope(scope)...)
	}
	if val, ok := hookStore(registry).Load(hookKey{key.id, scope}); ok {
		return val.(*hookEntry[T]).value, true //nolint:revive
	}
	return zero, false
}

// CallLegacy invokes the callback registered for a legacy test-only failpoint, if present.
//
// Use test-only failpoints sparingly. See the package documentation.
func CallLegacy[S any](registry *failpoint.Registry, key Key[func(), S], scope S) {
	if hook, ok := Get(registry, key, scope); ok {
		hook()
	}
}

// Set registers a value for a legacy test-only failpoint in the given scope and returns a cleanup function.
// The registry must be non-nil and the scope must be comparable.
func Set[T any, S any](registry *failpoint.Registry, key Key[T, S], val T, scope S) func() {
	return setLegacyValue(registry, key, val, scope, nil)
}

func setLegacyValue[T any, S any](registry *Registry, key Key[T, S], val T, scope S, matcher *Matcher) func() {
	if native, binding, ok := legacyValueKey(key); ok {
		if matcher != nil {
			return registerValue(registry, native, val, *matcher)
		}
		return registerValue(registry, native, val, binding.matcher(scope))
	}
	data := hookStore(registry)
	mk := hookKey{key.id, scope}
	entry := &hookEntry[T]{value: val}
	data.Store(mk, entry)
	return func() { data.CompareAndDelete(mk, entry) }
}

// keyCounter provides unique IDs for keys.
var keyCounter atomic.Int64

// NewKey returns a new key for a legacy test-only failpoint.
func NewKey[T any, S any]() Key[T, S] {
	return Key[T, S]{id: keyCounter.Add(1)}
}

// Hook bundles a legacy test-only failpoint's key and value for callers that supply the scope at runtime.
type Hook struct {
	scope any
	apply func(*failpoint.Registry, any, *Matcher) func()
}

// ScopeOf returns the zero value of the failpoint's scope type so the caller can select a scope of that type.
func (h Hook) ScopeOf() any { return h.scope }

// Apply registers the test-only failpoint in the given scope and returns its cleanup function.
// The registry must be non-nil.
func (h Hook) Apply(registry *failpoint.Registry, scope any) func() {
	return h.apply(registry, scope, nil)
}

// ApplyWithMatcher registers the hook using a caller-supplied matcher for native values.
// Hooks backed by the legacy store use scope. The registry must be non-nil.
func (h Hook) ApplyWithMatcher(registry *Registry, scope any, matcher Matcher) func() {
	return h.apply(registry, scope, &matcher)
}

// NewHook binds a value to a legacy test-only failpoint key without choosing a scope value.
func NewHook[T any, S any](key Key[T, S], value T) Hook {
	return newScopedHook(func(registry *Registry, scope S, matcher *Matcher) func() {
		return setLegacyValue(registry, key, value, scope, matcher)
	})
}

func newScopedHook[S any](apply func(*Registry, S, *Matcher) func()) Hook {
	var zero S
	return Hook{
		scope: zero,
		apply: func(registry *failpoint.Registry, scope any, matcher *Matcher) func() {
			typedScope, ok := scope.(S)
			if !ok {
				//nolint:forbidigo // A mismatched scope is a test configuration error.
				panic("testonlyfailpoint: scope type mismatch")
			}
			return apply(registry, typedScope, matcher)
		},
	}
}

func newValueHook[T any, S any](key ValueKey[T], value T, matcher func(S) Matcher) Hook {
	return newScopedHook(func(registry *Registry, scope S, override *Matcher) func() {
		if override != nil {
			return registerValue(registry, key, value, *override)
		}
		return registerValue(registry, key, value, matcher(scope))
	})
}
