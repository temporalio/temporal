//go:build !test_dep

package testonlyfailpoint

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
)

func TestHooksDisabled(t *testing.T) {
	t.Parallel()

	registry := failpoint.NewRegistry()
	key := NewKey[int, string]()
	value, ok := Get(registry, key, "scope")
	require.Zero(t, value)
	require.False(t, ok)
	Call(registry, NewKey[func(), string](), "scope")
	require.Panics(t, func() { Set(registry, key, 42, "scope") })
}

func TestHookDisabled(t *testing.T) {
	t.Parallel()

	var hook Hook
	require.Panics(t, func() { NewHook(NewGlobalKey[int](), 42) })
	require.Panics(t, func() { hook.ScopeOf() })
	require.Panics(t, func() { hook.Apply(nil, GlobalScope) })
}

func TestEnabled(t *testing.T) { //nolint:parallelsuitelint // Enabled is a package variable that no other test changes
	require.False(t, Enabled)
}
