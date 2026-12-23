//go:build !test_dep

package testonlyfailpoint

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type hooksSuite struct {
	parallelsuite.Suite[*hooksSuite]
}

func TestLegacyFailpointsSuite(t *testing.T) {
	parallelsuite.Run(t, &hooksSuite{})
}

func (s *hooksSuite) TestLegacyFailpointsDisabled() {
	registry := failpoint.NewRegistry()
	key := NewKey[int, string]()
	value, ok := Get(registry, key, "scope")
	s.Zero(value)
	s.False(ok)
	CallLegacy(registry, NewKey[func(), string](), "scope")
	s.Panics(func() { Set(registry, key, 42, "scope") })
}

func (s *hooksSuite) TestHookDisabled() {
	var hook Hook
	s.Panics(func() { NewHook(NewGlobalKey[int](), 42) })
	s.Panics(func() { hook.ScopeOf() })
	s.Panics(func() { hook.Apply(nil, GlobalScope) })
}

func (s *hooksSuite) TestEnabled() {
	s.False(Enabled)
}
