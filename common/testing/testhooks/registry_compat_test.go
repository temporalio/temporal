package testhooks_test

import (
	"testing"

	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/testx/failpoint"
)

type RegistryCompatSuite struct {
	parallelsuite.Suite[*RegistryCompatSuite]
}

func TestRegistryCompatSuite(t *testing.T) {
	parallelsuite.Run(t, &RegistryCompatSuite{})
}

func (s *RegistryCompatSuite) TestRegistryOf() {
	registry := failpoint.NewRegistry()
	s.Same(registry, testhooks.RegistryOf(registry))
	s.Same(registry, testhooks.RegistryOf(testhooks.NewTestHooksOn(registry)))
	s.Nil(testhooks.RegistryOf((*failpoint.Registry)(nil)))
	s.Nil(testhooks.RegistryOf(testhooks.NewTestHooksOn(nil)))
}
