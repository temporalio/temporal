//go:build !test_dep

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

func (s *hooksSuite) TestHooksDisabled() {
	hooks := NewTestHooks()
	key := NewKey[int, string]()
	value, ok := Get(hooks, key, "scope")
	s.Zero(value)
	s.False(ok)
	s.Panics(func() { Set(hooks, key, 42, "scope") })
}

func (s *hooksSuite) TestHookDisabled() {
	var hook Hook
	s.Panics(func() { NewHook(NewGlobalKey[int](), 42) })
	s.Panics(func() { hook.Scope() })
	s.Panics(func() { hook.Apply(NewTestHooks(), GlobalScope) })
}
