//go:build test_dep

package testonlyfailpoint

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
)

type scopeID string

var (
	boolKey   = NewKey[bool, scopeID]()
	intKey    = NewKey[int, scopeID]()
	funcKey   = NewKey[func(), scopeID]()
	globalKey = NewGlobalKey[int]()
)

func TestGet(t *testing.T) {
	registry := failpoint.NewRegistry()

	t.Run("returns false for unset key", func(t *testing.T) {
		_, ok := Get(registry, boolKey, scopeID("scope1"))
		require.False(t, ok)
	})

	t.Run("returns set value", func(t *testing.T) {
		cleanup := Set(registry, intKey, 42, scopeID("scope1"))
		defer cleanup()

		v, ok := Get(registry, intKey, scopeID("scope1"))
		require.True(t, ok)
		require.Equal(t, 42, v)
	})

	t.Run("returns a set nil interface value", func(t *testing.T) {
		key := NewKey[error, scopeID]()
		scope := scopeID("scope1")
		t.Cleanup(Set(registry, key, nil, scope))

		value, ok := Get(registry, key, scope)
		require.True(t, ok)
		require.NoError(t, value)
	})

	t.Run("cleanup removes value", func(t *testing.T) {
		cleanup := Set(registry, intKey, 42, scopeID("scope1"))
		cleanup()

		_, ok := Get(registry, intKey, scopeID("scope1"))
		require.False(t, ok)
	})
}

func TestCall(t *testing.T) {
	registry := failpoint.NewRegistry()

	t.Run("does nothing for unset key", func(t *testing.T) {
		Call(registry, funcKey, scopeID("scope1")) // should not panic
	})

	t.Run("calls set function", func(t *testing.T) {
		called := false
		cleanup := Set(registry, funcKey, func() { called = true }, scopeID("scope1"))
		defer cleanup()

		Call(registry, funcKey, scopeID("scope1"))
		require.True(t, called)
	})
}

func TestSet(t *testing.T) {
	registry := failpoint.NewRegistry()

	t.Run("values are isolated by scope", func(t *testing.T) {
		cleanup1 := Set(registry, boolKey, true, scopeID("scope1"))
		defer cleanup1()

		cleanup2 := Set(registry, boolKey, false, scopeID("scope2"))

		v, ok := Get(registry, boolKey, scopeID("scope1"))
		require.True(t, ok)
		require.True(t, v)

		v, ok = Get(registry, boolKey, scopeID("scope2"))
		require.True(t, ok)
		require.False(t, v)

		_, ok = Get(registry, boolKey, scopeID("other"))
		require.False(t, ok)

		// Cleanup only affects the selected scope.
		cleanup2()
		_, ok = Get(registry, boolKey, scopeID("scope2"))
		require.False(t, ok)

		v, ok = Get(registry, boolKey, scopeID("scope1"))
		require.True(t, ok)
		require.True(t, v)
	})

	t.Run("global-scoped keys", func(t *testing.T) {
		cleanup := Set(registry, globalKey, 42, GlobalScope)
		defer cleanup()

		v, ok := Get(registry, globalKey, GlobalScope)
		require.True(t, ok)
		require.Equal(t, 42, v)
	})

	t.Run("overwrites previous value for same scope", func(t *testing.T) {
		cleanup1 := Set(registry, intKey, 1, scopeID("scope1"))
		cleanup2 := Set(registry, intKey, 2, scopeID("scope1"))

		v, ok := Get(registry, intKey, scopeID("scope1"))
		require.True(t, ok)
		require.Equal(t, 2, v)

		cleanup2()
		_, ok = Get(registry, intKey, scopeID("scope1"))
		require.False(t, ok)

		cleanup1() // should not panic
	})

	t.Run("old cleanup leaves the replacement registered", func(t *testing.T) {
		key := NewKey[struct{}, scopeID]()
		scope := scopeID("scope1")
		first := Set(registry, key, struct{}{}, scope)
		second := Set(registry, key, struct{}{}, scope)
		t.Cleanup(second)

		first()
		_, ok := Get(registry, key, scope)
		require.True(t, ok)

		second()
		_, ok = Get(registry, key, scope)
		require.False(t, ok)
	})
}

func TestHookScopes(t *testing.T) {
	t.Parallel()

	registry := failpoint.NewRegistry()

	t.Run("value scope", func(t *testing.T) {
		key := NewKey[int, scopeID]()
		hook := NewHook(key, 42)
		scope := scopeID("scope")
		require.Equal(t, scopeID(""), hook.ScopeOf())
		require.Panics(t, func() { hook.Apply(registry, string(scope)) })

		cleanup := hook.Apply(registry, scope)
		value, ok := Get(registry, key, scope)
		require.True(t, ok)
		require.Equal(t, 42, value)

		cleanup()
		_, ok = Get(registry, key, scope)
		require.False(t, ok)
	})

	t.Run("global scope", func(t *testing.T) {
		key := NewGlobalKey[int]()
		hook := NewHook(key, 42)
		require.Equal(t, GlobalScope, hook.ScopeOf())
		t.Cleanup(hook.Apply(registry, GlobalScope))

		value, ok := Get(registry, key, GlobalScope)
		require.True(t, ok)
		require.Equal(t, 42, value)
	})
}

func TestHooksOnRegistry(t *testing.T) {
	scope := scopeID("scope1")

	t.Run("hooks on the same registry are shared", func(t *testing.T) {
		registry := failpoint.NewRegistry()
		t.Cleanup(Set(registry, intKey, 7, scope))

		value, ok := Get(registry, intKey, scope)
		require.True(t, ok)
		require.Equal(t, 7, value)
	})

	t.Run("hooks on different registries are isolated", func(t *testing.T) {
		t.Cleanup(Set(failpoint.NewRegistry(), intKey, 7, scope))

		_, ok := Get(failpoint.NewRegistry(), intKey, scope)
		require.False(t, ok)
	})

	t.Run("a nil registry has no hooks", func(t *testing.T) {
		value, ok := Get(nil, intKey, scope)
		require.Zero(t, value)
		require.False(t, ok)
		Call(nil, funcKey, scope)
		require.Panics(t, func() { Set(nil, intKey, 7, scope) })
	})
}

func TestEnabled(t *testing.T) {
	require.True(t, Enabled)
}
