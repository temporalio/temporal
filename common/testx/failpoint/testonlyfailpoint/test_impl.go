//go:build test_dep

package testonlyfailpoint

import (
	"sync"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
)

// storeKey is the key of the hooks that a failpoint.Registry holds.
type storeKey struct{}

// Enabled is true when test hooks exist, that is with the test_dep build tag. Wrap work that only a
// hook needs, such as building its scope, in `if Enabled { ... }`: the compiler removes the block
// when Enabled is false.
const Enabled = true

type hookKey struct {
	id    keyID
	scope any
}

type hookEntry[T any] struct {
	value T
	_     byte // Each registration has a distinct address even when T has zero size.
}

// hookStore returns the active test hooks shared by all callers using the same registry.
func hookStore(registry *failpoint.Registry) *sync.Map {
	return registry.Ext(storeKey{}, func() any { return &sync.Map{} }).(*sync.Map) //nolint:revive
}

// Get gets the value of a test hook from the registry.
//
// Test hooks should be used sparingly. See the package documentation.
func Get[T any, S any](registry *failpoint.Registry, key Key[T, S], scope S) (T, bool) {
	var zero T
	if registry == nil {
		// A nil registry has no registered hooks.
		return zero, false
	}
	if val, ok := hookStore(registry).Load(hookKey{key.id, scope}); ok {
		return val.(*hookEntry[T]).value, true //nolint:revive
	}
	return zero, false
}

// Call calls a func() hook if present.
//
// Test hooks should be used sparingly. See the package documentation.
func Call[S any](registry *failpoint.Registry, key Key[func(), S], scope S) {
	if hook, ok := Get(registry, key, scope); ok {
		hook()
	}
}

// Set sets a test hook to a value with the given scope and returns a cleanup function to unset it.
// The registry must be non-nil and the scope must be comparable.
func Set[T any, S any](registry *failpoint.Registry, key Key[T, S], val T, scope S) func() {
	data := hookStore(registry)
	mk := hookKey{key.id, scope}
	entry := &hookEntry[T]{value: val}
	data.Store(mk, entry)
	return func() { data.CompareAndDelete(mk, entry) }
}

// keyCounter provides unique IDs for keys.
var keyCounter atomic.Int64

// NewKey returns a new key for a hook.
func NewKey[T any, S any]() Key[T, S] {
	return Key[T, S]{id: keyCounter.Add(1)}
}

// Hook bundles a key and value for callers that supply the scope at runtime.
type Hook struct {
	scope any
	apply func(*failpoint.Registry, any) func()
}

// ScopeOf returns the zero value of the hook's scope type, so that a caller can choose the scope
// to apply the hook in by that type.
func (h Hook) ScopeOf() any { return h.scope }

// Apply registers the hook in the given scope and returns its cleanup function.
// The registry must be non-nil.
func (h Hook) Apply(registry *failpoint.Registry, scope any) func() { return h.apply(registry, scope) }

// NewHook binds a value to a key without choosing a scope value.
func NewHook[T any, S any](key Key[T, S], value T) Hook {
	var zero S

	return Hook{
		scope: zero,
		apply: func(registry *failpoint.Registry, scope any) func() {
			typedScope, ok := scope.(S)
			if !ok {
				//nolint:forbidigo // A mismatched scope is a test configuration error.
				panic("testonlyfailpoint: scope type mismatch")
			}
			return Set(registry, key, value, typedScope)
		},
	}
}
