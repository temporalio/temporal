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

// TestHooks holds the active test hooks of a failpoint.Registry. Create it with [NewTestHooksOn],
// or with [NewTestHooks] for a registry of its own, and use it with [Get] and [Set].
//
// TestHooks are an inherently unclean way of writing tests. They require mixing test-only
// concerns into production code. In general you should prefer other ways of writing tests
// wherever possible, and only use TestHooks sparingly, as a last resort.
type TestHooks struct {
	data *sync.Map
}

// NewTestHooks returns test hooks on a new registry.
func NewTestHooks() TestHooks {
	return NewTestHooksOn(failpoint.NewRegistry())
}

// NewTestHooksOn returns the test hooks of registry. Every TestHooks on the same registry shares
// its hooks, and a nil registry has none.
func NewTestHooksOn(registry *failpoint.Registry) TestHooks {
	if registry == nil {
		return TestHooks{}
	}
	data := registry.Ext(storeKey{}, func() any { return &sync.Map{} }).(*sync.Map) //nolint:revive
	return TestHooks{data: data}
}

// Get gets the value of a test hook from the registry.
//
// TestHooks should be used sparingly, see comment on TestHooks.
func Get[T any, S any](th TestHooks, key Key[T, S], scope S) (T, bool) {
	var zero T
	if th.data == nil {
		// A zero-value TestHooks has no registered hooks.
		return zero, false
	}
	if val, ok := th.data.Load(hookKey{key.id, scope}); ok {
		return val.(*hookEntry[T]).value, true //nolint:revive
	}
	return zero, false
}

// Call calls a func() hook if present.
//
// TestHooks should be used sparingly, see comment on TestHooks.
func Call[S any](th TestHooks, key Key[func(), S], scope S) {
	if hook, ok := Get(th, key, scope); ok {
		hook()
	}
}

// Set sets a test hook to a value with the given scope and returns a cleanup function to unset it.
// The scope must be comparable.
func Set[T any, S any](th TestHooks, key Key[T, S], val T, scope S) func() {
	mk := hookKey{key.id, scope}
	entry := &hookEntry[T]{value: val}
	th.data.Store(mk, entry)
	return func() { th.data.CompareAndDelete(mk, entry) }
}

// keyCounter provides unique IDs for keys.
var keyCounter atomic.Int64

// NewKey returns a new key for a hook.
func NewKey[T any, S any]() Key[T, S] {
	return Key[T, S]{id: keyCounter.Add(1)}
}

// Hook bundles a key and value for callers that supply the scope at runtime.
type Hook struct {
	scopeType ScopeType
	apply     func(TestHooks, any) func()
}

// Scope reports whether the hook uses a value or global scope.
func (h Hook) Scope() ScopeType { return h.scopeType }

// Apply registers the hook in the given scope and returns its cleanup function.
func (h Hook) Apply(th TestHooks, scope any) func() { return h.apply(th, scope) }

// NewHook binds a value to a key without choosing a scope value.
func NewHook[T any, S any](key Key[T, S], value T) Hook {
	var zero S
	scopeType := ScopeValue
	if _, global := any(zero).(globalScope); global {
		scopeType = ScopeGlobal
	}

	return Hook{
		scopeType: scopeType,
		apply: func(th TestHooks, scope any) func() {
			typedScope, ok := scope.(S)
			if !ok {
				//nolint:forbidigo // A mismatched scope is a test configuration error.
				panic("testonlyfailpoint: scope type mismatch")
			}
			return Set(th, key, value, typedScope)
		},
	}
}
