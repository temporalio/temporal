//go:build !test_dep

package testonlyfailpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func TestValueHookRequiresTestDep(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	require.Panics(t, func() {
		testonlyfailpoint.NewValueHook(valueKey, 42, testonlyfailpoint.GlobalMatcher)
	})
}
