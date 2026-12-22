//go:build test_dep

package workerdeployment

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestGetSyncBatchSize(t *testing.T) {
	t.Parallel()
	registry := failpointtest.NewRegistry(t)
	client := &ClientImpl{failpointRegistry: registry}

	t.Run("positive override", func(t *testing.T) {
		legacy := testhooks.NewHook(testhooks.TaskQueuesInDeploymentSyncBatchSize, 1)
		t.Cleanup(legacy.Apply(registry, testhooks.GlobalScope))

		require.EqualValues(t, 1, client.getSyncBatchSize())
	})
	require.EqualValues(t, 25, client.getSyncBatchSize())

	t.Run("zero override uses default", func(t *testing.T) {
		legacy := testhooks.NewHook(testhooks.TaskQueuesInDeploymentSyncBatchSize, 0)
		t.Cleanup(legacy.Apply(registry, testhooks.GlobalScope))
		handle := registry.Get(TaskQueuesInDeploymentSyncBatchSize, failpoint.AnyScope)
		require.NotNil(t, handle)

		require.EqualValues(t, 25, client.getSyncBatchSize())
		require.EqualValues(t, 1, handle.TotalFires())
	})
}
