package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/tests/testcore"
)

// TestWorkerHeartbeatDescribeWorker verifies that heartbeat updates remain
// available through DescribeWorker with and without durable heartbeats.
func TestWorkerHeartbeatDescribeWorker(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		enabled  bool
		groupKey string
	}{
		{name: "durable heartbeats enabled", enabled: true, groupKey: "group"},
		{name: "durable heartbeats disabled", groupKey: "group"},
		{name: "missing grouping key", enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t,
				testcore.WithDedicatedCluster(),
				testcore.WithWorkerService("delete namespace workflow"),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
				testcore.WithDynamicConfig(chasmworker.EnableDurableWorkerHeartbeats, tc.enabled),
				testcore.WithDynamicConfig(chasmworker.MinWorkerHeartbeatTimeout, time.Minute),
			)
			heartbeat := &workerpb.WorkerHeartbeat{
				WorkerInstanceKey: "worker",
				WorkerIdentity:    "initial-identity",
				TaskQueue:         "worker-heartbeats",
				HostInfo:          &workerpb.WorkerHostInfo{WorkerGroupingKey: tc.groupKey},
			}
			request := &workflowservice.RecordWorkerHeartbeatRequest{
				Namespace:       env.Namespace().String(),
				WorkerHeartbeat: []*workerpb.WorkerHeartbeat{heartbeat},
			}
			_, err := env.FrontendClient().RecordWorkerHeartbeat(t.Context(), request)
			require.NoError(t, err)

			// A later heartbeat updates the worker information returned by DescribeWorker.
			heartbeat.WorkerIdentity = "updated-identity"
			_, err = env.FrontendClient().RecordWorkerHeartbeat(t.Context(), request)
			require.NoError(t, err)
			response, err := env.FrontendClient().DescribeWorker(t.Context(), &workflowservice.DescribeWorkerRequest{
				Namespace: env.Namespace().String(), WorkerInstanceKey: heartbeat.WorkerInstanceKey,
			})
			require.NoError(t, err)
			require.Equal(t, heartbeat.WorkerIdentity, response.GetWorkerInfo().GetWorkerHeartbeat().GetWorkerIdentity())
			require.Equal(t, heartbeat.TaskQueue, response.GetWorkerInfo().GetWorkerHeartbeat().GetTaskQueue())
		})
	}
}
