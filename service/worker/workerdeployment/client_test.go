//go:build test_dep

package workerdeployment

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestGetSyncBatchSize(t *testing.T) {
	t.Parallel()
	registry := failpointtest.NewRegistry(t)
	client := &ClientImpl{failpointRegistry: registry}

	t.Run("positive override", func(t *testing.T) {
		handle := failpoint.New(TaskQueuesInDeploymentSyncBatchSize)
		handle.Return(1)
		t.Cleanup(registry.Set(handle, failpoint.AnyScope))

		require.EqualValues(t, 1, client.getSyncBatchSize())
	})
	require.EqualValues(t, 25, client.getSyncBatchSize())

	t.Run("zero override uses default", func(t *testing.T) {
		handle := failpoint.New(TaskQueuesInDeploymentSyncBatchSize)
		handle.Return(0)
		t.Cleanup(registry.Set(handle, failpoint.AnyScope))

		require.EqualValues(t, 25, client.getSyncBatchSize())
		require.EqualValues(t, 1, handle.TotalFires())
	})
}
