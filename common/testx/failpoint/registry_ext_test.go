//go:build test_dep

package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type extKey struct{}

type registryExtSuite struct {
	parallelsuite.Suite[*registryExtSuite]
}

func TestRegistryExtSuite(t *testing.T) {
	parallelsuite.Run(t, &registryExtSuite{})
}

func (s *registryExtSuite) TestRegistryExt() {
	registry := failpoint.NewRegistry()
	inits := 0
	create := func() any {
		inits++
		return &struct{ n int }{}
	}

	first := registry.Ext(extKey{}, create)
	s.Same(first, registry.Ext(extKey{}, create))
	s.Equal(1, inits)
	s.NotSame(first, failpoint.NewRegistry().Ext(extKey{}, create))
}

func (s *registryExtSuite) TestRegistryExtKeepsANilValue() {
	registry := failpoint.NewRegistry()
	inits := 0
	create := func() any {
		inits++
		return nil
	}

	s.Nil(registry.Ext(extKey{}, create))
	s.Nil(registry.Ext(extKey{}, create))
	s.Equal(1, inits)
}
