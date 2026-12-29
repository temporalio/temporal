package workercontroller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

// Nothing runs in history unless configured: the test providers must be enabled by the tests that use them.
func TestInProcessComputeProvidersDefaultsToNone(t *testing.T) {
	get := func(v any) []string {
		client := dynamicconfig.StaticClient{}
		if v != nil {
			client[InProcessComputeProviders.Key()] = v
		}
		return InProcessComputeProviders.Get(dynamicconfig.NewCollection(client, log.NewNoopLogger()))("ns")
	}
	require.Empty(t, get(nil), "unset runs nothing in history")
	require.Equal(t, []string{"subprocess"}, get([]any{"subprocess"}), "a file value arrives as []any")
}

// The validation interval follows the workflow's setting, with its 1-minute floor.
func TestValidationIntervalFn(t *testing.T) {
	for _, tc := range []struct {
		seconds any
		want    time.Duration
	}{
		{nil, 6 * time.Hour},
		{3600, time.Hour},
		{10, time.Minute},
	} {
		settings := dynamicconfig.StaticClient{}
		if tc.seconds != nil {
			settings[wciconfig.WorkerControllerPeriodicValidationIntervalSeconds.Key()] = tc.seconds
		}
		require.Equal(t, tc.want, validationIntervalFn(dynamicconfig.NewCollection(settings, log.NewNoopLogger()))())
	}
}
