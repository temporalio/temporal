//go:build test_dep

package testhooks

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type hooksSuite struct {
	parallelsuite.Suite[*hooksSuite]
}

func TestHooksSuite(t *testing.T) {
	parallelsuite.Run(t, &hooksSuite{})
}

type scopeID string

var (
	boolKey   = NewKey[bool, scopeID]()
	intKey    = NewKey[int, scopeID]()
	funcKey   = NewKey[func(), scopeID]()
	globalKey = NewGlobalKey[int]()
)

func (s *hooksSuite) TestGet() {
	th := NewTestHooks()

	s.RunSequential("returns false for unset key", func(s *hooksSuite) {
		_, ok := Get(th, boolKey, scopeID("scope1"))
		s.False(ok)
	})

	s.RunSequential("returns set value", func(s *hooksSuite) {
		cleanup := Set(th, intKey, 42, scopeID("scope1"))
		defer cleanup()

		v, ok := Get(th, intKey, scopeID("scope1"))
		s.True(ok)
		s.Equal(42, v)
	})

	s.RunSequential("returns a set nil interface value", func(s *hooksSuite) {
		key := NewKey[error, scopeID]()
		scope := scopeID("scope1")
		s.T().Cleanup(Set(th, key, nil, scope))

		value, ok := Get(th, key, scope)
		s.True(ok)
		s.NoError(value)
	})

	s.RunSequential("cleanup removes value", func(s *hooksSuite) {
		cleanup := Set(th, intKey, 42, scopeID("scope1"))
		cleanup()

		_, ok := Get(th, intKey, scopeID("scope1"))
		s.False(ok)
	})
}

func (s *hooksSuite) TestCall() {
	th := NewTestHooks()

	s.RunSequential("does nothing for unset key", func(s *hooksSuite) {
		Call(th, funcKey, scopeID("scope1")) // should not panic
	})

	s.RunSequential("calls set function", func(s *hooksSuite) {
		called := false
		cleanup := Set(th, funcKey, func() { called = true }, scopeID("scope1"))
		defer cleanup()

		Call(th, funcKey, scopeID("scope1"))
		s.True(called)
	})
}

func (s *hooksSuite) TestSet() {
	th := NewTestHooks()

	s.RunSequential("values are isolated by scope", func(s *hooksSuite) {
		cleanup1 := Set(th, boolKey, true, scopeID("scope1"))
		defer cleanup1()

		cleanup2 := Set(th, boolKey, false, scopeID("scope2"))

		v, ok := Get(th, boolKey, scopeID("scope1"))
		s.True(ok)
		s.True(v)

		v, ok = Get(th, boolKey, scopeID("scope2"))
		s.True(ok)
		s.False(v)

		_, ok = Get(th, boolKey, scopeID("other"))
		s.False(ok)

		// Cleanup only affects the selected scope.
		cleanup2()
		_, ok = Get(th, boolKey, scopeID("scope2"))
		s.False(ok)

		v, ok = Get(th, boolKey, scopeID("scope1"))
		s.True(ok)
		s.True(v)
	})

	s.RunSequential("global-scoped keys", func(s *hooksSuite) {
		cleanup := Set(th, globalKey, 42, GlobalScope)
		defer cleanup()

		v, ok := Get(th, globalKey, GlobalScope)
		s.True(ok)
		s.Equal(42, v)
	})

	s.RunSequential("overwrites previous value for same scope", func(s *hooksSuite) {
		cleanup1 := Set(th, intKey, 1, scopeID("scope1"))
		cleanup2 := Set(th, intKey, 2, scopeID("scope1"))

		v, ok := Get(th, intKey, scopeID("scope1"))
		s.True(ok)
		s.Equal(2, v)

		cleanup2()
		_, ok = Get(th, intKey, scopeID("scope1"))
		s.False(ok)

		cleanup1() // should not panic
	})

	s.RunSequential("old cleanup leaves the replacement registered", func(s *hooksSuite) {
		key := NewKey[struct{}, scopeID]()
		scope := scopeID("scope1")
		first := Set(th, key, struct{}{}, scope)
		second := Set(th, key, struct{}{}, scope)
		s.T().Cleanup(second)

		first()
		_, ok := Get(th, key, scope)
		s.True(ok)

		second()
		_, ok = Get(th, key, scope)
		s.False(ok)
	})
}

func (s *hooksSuite) TestHookScopes() {
	hooks := NewTestHooks()

	s.Run("value scope", func(s *hooksSuite) {
		key := NewKey[int, scopeID]()
		hook := NewHook(key, 42)
		scope := scopeID("scope")
		s.Equal(ScopeValue, hook.Scope())
		s.Panics(func() { hook.Apply(hooks, string(scope)) })

		cleanup := hook.Apply(hooks, scope)
		value, ok := Get(hooks, key, scope)
		s.True(ok)
		s.Equal(42, value)

		cleanup()
		_, ok = Get(hooks, key, scope)
		s.False(ok)
	})

	s.Run("global scope", func(s *hooksSuite) {
		key := NewGlobalKey[int]()
		hook := NewHook(key, 42)
		s.Equal(ScopeGlobal, hook.Scope())
		s.T().Cleanup(hook.Apply(hooks, GlobalScope))

		value, ok := Get(hooks, key, GlobalScope)
		s.True(ok)
		s.Equal(42, value)
	})
}
