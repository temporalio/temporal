//go:build test_dep

package failpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
)

type extKey struct{}

func TestRegistryExt(t *testing.T) {
	registry := failpoint.NewRegistry()
	inits := 0
	create := func() any {
		inits++
		return &struct{ n int }{}
	}

	first := registry.Ext(extKey{}, create)
	require.Same(t, first, registry.Ext(extKey{}, create))
	require.Equal(t, 1, inits)
	require.NotSame(t, first, failpoint.NewRegistry().Ext(extKey{}, create))
}

func TestRegistryExtKeepsANilValue(t *testing.T) {
	registry := failpoint.NewRegistry()
	inits := 0
	create := func() any {
		inits++
		return nil
	}

	require.Nil(t, registry.Ext(extKey{}, create))
	require.Nil(t, registry.Ext(extKey{}, create))
	require.Equal(t, 1, inits)
}
