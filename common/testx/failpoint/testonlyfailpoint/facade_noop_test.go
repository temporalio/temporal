//go:build !test_dep

package testonlyfailpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func TestValueHookRequiresTestDep(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	require.PanicsWithValue(t,
		"testonlyfailpoint.NewValueHook called but TestHooks are not enabled: use -tags=test_dep when running `go test`",
		func() {
			var key testonlyfailpoint.ValueKey[int]
			testonlyfailpoint.NewValueHook(key, 42, testonlyfailpoint.GlobalMatcher)
		},
	)
}
