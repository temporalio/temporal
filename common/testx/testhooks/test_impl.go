//go:build test_dep

package testhooks

import (
	"fmt"
	"reflect"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
)

// Key identifies a hook with value type T and scope type S.
type Key[T any, S any] struct {
	failpoint failpoint.HookKey[T]
	dimension failpoint.Dimension
}

// TestHooks holds a registry of active test hooks. Create it with [NewTestHooks]
// and use it with [Get] and [Set].
//
// TestHooks are an inherently unclean way of writing tests. They require mixing test-only
// concerns into production code. In general you should prefer other ways of writing tests
// wherever possible, and only use TestHooks sparingly, as a last resort.
type TestHooks struct {
	registry *failpoint.Registry
}

// NewTestHooks returns an empty registry.
func NewTestHooks() TestHooks {
	return NewTestHooksOn(failpoint.NewRegistry())
}

func NewTestHooksOn(registry *failpoint.Registry) TestHooks {
	return TestHooks{registry: registry}
}

func (th TestHooks) Registry() *failpoint.Registry { return th.registry }

// Get gets the value of a test hook from the registry.
//
// TestHooks should be used sparingly, see comment on TestHooks.
func Get[T any, S any](th TestHooks, key Key[T, S], scope S) (T, bool) {
	var zero T
	if th.registry == nil {
		// A zero-value TestHooks has no registered hooks.
		return zero, false
	}
	if key.dimension == (failpoint.Dimension{}) {
		return key.failpoint.Execute(th.registry)
	}
	return key.failpoint.Execute(th.registry, key.dimension.Is(scopeString(scope)))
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
// The string form of the scope value must identify the scope.
func Set[T any, S any](th TestHooks, key Key[T, S], val T, scope S) func() {
	matcher := failpoint.AnyScope
	if key.dimension != (failpoint.Dimension{}) {
		matcher = key.dimension.Matches(scopeString(scope))
	}
	// Each registration has a distinct address even when T has zero size.
	fp := key.failpoint.NewFailpoint()
	fp.Return(val)
	th.registry.Set(fp, matcher)
	return func() { th.registry.CompareAndDelete(fp, matcher) }
}

func scopeString(scope any) string {
	if value := reflect.ValueOf(scope); value.Kind() == reflect.String {
		return value.String()
	}
	return fmt.Sprintf("%v", scope)
}

// keyCounter provides unique IDs for keys.
var keyCounter atomic.Int64

// NewKey returns a new key for a hook.
func NewKey[T any, S any]() Key[T, S] {
	key := Key[T, S]{failpoint: failpoint.NewHookKey[T](fmt.Sprintf("testhook.%d", keyCounter.Add(1)))}
	if scopeType := reflect.TypeFor[S](); scopeType != reflect.TypeFor[globalScope]() {
		key.dimension = failpoint.NewDimension("testhook." + scopeType.PkgPath() + "/" + scopeType.String())
	}
	return key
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
				panic("testhooks: scope type mismatch")
			}
			return Set(th, key, value, typedScope)
		},
	}
}
