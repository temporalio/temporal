//go:build test_dep

package testonlyfailpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func TestValueHookUsesTypedScopeAndCleansUp(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	scope := namespaceID("selected")
	hook := testonlyfailpoint.NewValueHook(valueKey, 42, namespaceIDDimension.Matches[namespaceID])
	require.Equal(t, namespaceID(""), hook.ScopeOf())
	require.Panics(t, func() { hook.Apply(registry, string(scope)) })
	remove := hook.Apply(registry, scope)
	t.Cleanup(remove)

	value, found := valueKey.Execute(t.Context(), registry, namespaceIDDimension.Is(scope))
	require.True(t, found)
	require.Equal(t, 42, value)
	remove()
	_, found = valueKey.Execute(t.Context(), registry, namespaceIDDimension.Is(scope))
	require.False(t, found)
}
