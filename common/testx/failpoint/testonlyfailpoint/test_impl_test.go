//go:build test_dep

package testonlyfailpoint

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type scopeID string

var (
	boolKey   = NewKey[bool, scopeID]()
	intKey    = NewKey[int, scopeID]()
	funcKey   = NewKey[func(), scopeID]()
	globalKey = NewGlobalKey[int]()
)

type hooksSuite struct {
	parallelsuite.Suite[*hooksSuite]
}

func TestLegacyFailpointsSuite(t *testing.T) {
	parallelsuite.Run(t, &hooksSuite{})
}

func (s *hooksSuite) TestGet() {
	registry := failpoint.NewRegistry()

	s.RunSequential("returns false for unset key", func(s *hooksSuite) {
		_, ok := Get(registry, boolKey, scopeID("scope1"))
		s.False(ok)
	})

	s.RunSequential("returns set value", func(s *hooksSuite) {
		cleanup := Set(registry, intKey, 42, scopeID("scope1"))
		defer cleanup()

		v, ok := Get(registry, intKey, scopeID("scope1"))
		s.True(ok)
		s.Equal(42, v)
	})

	s.RunSequential("returns a set nil interface value", func(s *hooksSuite) {
		key := NewKey[error, scopeID]()
		scope := scopeID("scope1")
		s.T().Cleanup(Set(registry, key, nil, scope))

		value, ok := Get(registry, key, scope)
		s.True(ok)
		s.NoError(value)
	})

	s.RunSequential("cleanup removes value", func(s *hooksSuite) {
		cleanup := Set(registry, intKey, 42, scopeID("scope1"))
		cleanup()

		_, ok := Get(registry, intKey, scopeID("scope1"))
		s.False(ok)
	})
}

func (s *hooksSuite) TestCallLegacy() {
	registry := failpoint.NewRegistry()

	s.RunSequential("does nothing for unset key", func(s *hooksSuite) {
		CallLegacy(registry, funcKey, scopeID("scope1")) // should not panic
	})

	s.RunSequential("calls set function", func(s *hooksSuite) {
		called := false
		cleanup := Set(registry, funcKey, func() { called = true }, scopeID("scope1"))
		defer cleanup()

		CallLegacy(registry, funcKey, scopeID("scope1"))
		s.True(called)
	})
}

func (s *hooksSuite) TestSet() {
	registry := failpoint.NewRegistry()

	s.RunSequential("values are isolated by scope", func(s *hooksSuite) {
		cleanup1 := Set(registry, boolKey, true, scopeID("scope1"))
		defer cleanup1()

		cleanup2 := Set(registry, boolKey, false, scopeID("scope2"))

		v, ok := Get(registry, boolKey, scopeID("scope1"))
		s.True(ok)
		s.True(v)

		v, ok = Get(registry, boolKey, scopeID("scope2"))
		s.True(ok)
		s.False(v)

		_, ok = Get(registry, boolKey, scopeID("other"))
		s.False(ok)

		// Cleanup only affects the selected scope.
		cleanup2()
		_, ok = Get(registry, boolKey, scopeID("scope2"))
		s.False(ok)

		v, ok = Get(registry, boolKey, scopeID("scope1"))
		s.True(ok)
		s.True(v)
	})

	s.RunSequential("global-scoped keys", func(s *hooksSuite) {
		cleanup := Set(registry, globalKey, 42, GlobalScope)
		defer cleanup()

		v, ok := Get(registry, globalKey, GlobalScope)
		s.True(ok)
		s.Equal(42, v)
	})

	s.RunSequential("overwrites previous value for same scope", func(s *hooksSuite) {
		cleanup1 := Set(registry, intKey, 1, scopeID("scope1"))
		cleanup2 := Set(registry, intKey, 2, scopeID("scope1"))

		v, ok := Get(registry, intKey, scopeID("scope1"))
		s.True(ok)
		s.Equal(2, v)

		cleanup2()
		_, ok = Get(registry, intKey, scopeID("scope1"))
		s.False(ok)

		cleanup1() // should not panic
	})

	s.RunSequential("old cleanup leaves the replacement registered", func(s *hooksSuite) {
		key := NewKey[struct{}, scopeID]()
		scope := scopeID("scope1")
		first := Set(registry, key, struct{}{}, scope)
		second := Set(registry, key, struct{}{}, scope)
		s.T().Cleanup(second)

		first()
		_, ok := Get(registry, key, scope)
		s.True(ok)

		second()
		_, ok = Get(registry, key, scope)
		s.False(ok)
	})
}

func (s *hooksSuite) TestHookScopes() {
	registry := failpoint.NewRegistry()

	s.RunSequential("value scope", func(s *hooksSuite) {
		key := NewKey[int, scopeID]()
		hook := NewHook(key, 42)
		scope := scopeID("scope")
		s.Equal(scopeID(""), hook.ScopeOf())
		s.Panics(func() { hook.Apply(registry, string(scope)) })

		cleanup := hook.Apply(registry, scope)
		value, ok := Get(registry, key, scope)
		s.True(ok)
		s.Equal(42, value)

		cleanup()
		_, ok = Get(registry, key, scope)
		s.False(ok)
	})

	s.RunSequential("global scope", func(s *hooksSuite) {
		key := NewGlobalKey[int]()
		hook := NewHook(key, 42)
		s.Equal(GlobalScope, hook.ScopeOf())
		s.T().Cleanup(hook.Apply(registry, GlobalScope))

		value, ok := Get(registry, key, GlobalScope)
		s.True(ok)
		s.Equal(42, value)
	})
}

func (s *hooksSuite) TestLegacyFailpointsOnRegistry() {
	scope := scopeID("scope1")

	s.Run("failpoints on the same registry are shared", func(s *hooksSuite) {
		registry := failpoint.NewRegistry()
		s.T().Cleanup(Set(registry, intKey, 7, scope))

		value, ok := Get(registry, intKey, scope)
		s.True(ok)
		s.Equal(7, value)
	})

	s.Run("failpoints on different registries are isolated", func(s *hooksSuite) {
		s.T().Cleanup(Set(failpoint.NewRegistry(), intKey, 7, scope))

		_, ok := Get(failpoint.NewRegistry(), intKey, scope)
		s.False(ok)
	})

	s.Run("a nil registry has no failpoints", func(s *hooksSuite) {
		value, ok := Get(nil, intKey, scope)
		s.Zero(value)
		s.False(ok)
		CallLegacy(nil, funcKey, scope)
		s.Panics(func() { Set(nil, intKey, 7, scope) })
	})
}

func (s *hooksSuite) TestEnabled() {
	s.True(Enabled)
}
