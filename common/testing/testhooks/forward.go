// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/failpoint/testonlyfailpoint.
package testhooks

import (
	"go.temporal.io/testx/failpoint"
	testxhooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// Enabled is true when test hooks exist: wrap work that only a hook needs in `if Enabled { ... }`.
const Enabled = testxhooks.Enabled

// TestHooks is the registry of active test hooks used by the server.
// It should be obtained through Fx and used with [Get] and [Set].
// TODO: Remove TestHooks once callers pass the failpoint registry directly.
type TestHooks struct {
	registry *failpoint.Registry
}

type Key[T any, S any] = testxhooks.Key[T, S]

var GlobalScope = testxhooks.GlobalScope

type Hook struct {
	hook testxhooks.Hook
}

func (h Hook) ScopeOf() any {
	return h.hook.ScopeOf()
}

func (h Hook) Apply(th TestHooks, scope any) func() {
	return h.hook.Apply(th.registry, scope)
}

func NewHook[T any, S any](key Key[T, S], value T) Hook {
	return Hook{hook: testxhooks.NewHook(key, value)}
}

func NewTestHooks() TestHooks {
	if Enabled {
		return NewTestHooksOn(failpoint.NewRegistry())
	}
	return TestHooks{}
}

func NewTestHooksOn(registry *failpoint.Registry) TestHooks {
	return TestHooks{registry: registry}
}

// Get gets the value of a test hook from the registry.
func Get[T any, S any](th TestHooks, key Key[T, S], scope S) (T, bool) {
	return testxhooks.Get(th.registry, key, scope)
}

// CallLegacy calls a func() hook if present.
func CallLegacy[S any](th TestHooks, key Key[func(), S], scope S) {
	testxhooks.CallLegacy(th.registry, key, scope)
}

// Set sets a test hook to a value with the given scope and returns a cleanup function to unset it.
func Set[T any, S any](th TestHooks, key Key[T, S], val T, scope any) func() {
	typedScope, ok := scope.(S)
	if !ok {
		panic("testhooks: scope type mismatch")
	}
	return testxhooks.Set(th.registry, key, val, typedScope)
}
