//go:build !test_dep

package testonlyfailpoint

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

var configuredCall = failpoint.NewValueKey[func()]("testonly.configured.call", "Inject a configured callback.")

type callNoopSuite struct {
	parallelsuite.Suite[*callNoopSuite]
}

func TestCallNoop(t *testing.T) {
	parallelsuite.Run(t, &callNoopSuite{})
}

func (s *callNoopSuite) TestArmedCallback() {
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(configuredCall)
	calls := 0
	fp.Return(func() { calls++ })
	registry.Set(fp, AnyScope)

	Call(s.Context(), ValueKey[func()]{configuredCall}, registry)
	s.Zero(calls)
	s.Zero(fp.TotalFires())
}

func (s *callNoopSuite) TestNilCallback() {
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(configuredCall)
	fp.Return(nil)
	registry.Set(fp, AnyScope)

	Call(s.Context(), ValueKey[func()]{configuredCall}, registry)
	s.Zero(fp.TotalFires())
}
