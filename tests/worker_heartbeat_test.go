package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
)

type workerHeartbeatRecoverySuite struct {
	parallelsuite.Suite[*workerHeartbeatRecoverySuite]
}

func TestWorkerHeartbeatRecovery(t *testing.T) {
	parallelsuite.Run(t, &workerHeartbeatRecoverySuite{})
}

func (s *workerHeartbeatRecoverySuite) TestBindingSizeLimit() {
	t := s.T()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(chasmworker.EnableDurableWorkerHeartbeats, true),
		testcore.WithDynamicConfig(dynamicconfig.MutableStateSizeLimitError, 200*1024),
	)
	tv := env.Tv()
	token := &tokenspb.Task{
		NamespaceId: env.NamespaceID().String(), WorkflowId: tv.WorkflowID(), RunId: tv.RunID(),
		ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType().GetName(), Attempt: 1,
	}
	var bindings []*workerpb.TaskBinding
	for eventID := int64(1); eventID <= 2200; eventID++ {
		token.ScheduledEventId = eventID
		raw, err := token.Marshal()
		require.NoError(t, err)
		bindings = append(bindings, &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: raw})
	}
	send := func(version int64, ack []byte, adds []*workerpb.TaskBinding) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
		return env.FrontendClient().RecordWorkerHeartbeat(t.Context(), &workflowservice.RecordWorkerHeartbeatRequest{
			Namespace: env.Namespace().String(), ResourceId: tv.WorkflowID(),
			Version: &workerpb.HeartbeatVersion{CurrentVersion: version, LastAckToken: ack},
			WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
				WorkerInstanceKey: tv.WorkerInstanceKey(), TaskQueue: tv.TaskQueue().GetName(),
				ActivityInfo: &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
					Delta: &workerpb.TaskBindingDelta{Bindings: adds},
				}},
			}},
		})
	}
	first, err := send(1, nil, bindings[:1])
	require.NoError(t, err)
	require.NotEmpty(t, first.GetAckToken())
	rejected, err := send(2, first.GetAckToken(), bindings[1:])
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	require.Empty(t, rejected.GetAckToken())

	// The rejected write must leave both the original ACK and room for a smaller retry.
	replay, err := send(1, nil, bindings[:1])
	require.NoError(t, err)
	require.Equal(t, first.GetAckToken(), replay.GetAckToken())
	next, err := send(2, first.GetAckToken(), bindings[1:2])
	require.NoError(t, err)
	require.NotEmpty(t, next.GetAckToken())
	require.NotEqual(t, first.GetAckToken(), next.GetAckToken())
}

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
