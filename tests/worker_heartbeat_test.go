package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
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

func (s *workerHeartbeatRecoverySuite) TestExpiryRecoversActivity() {
	t := s.T()
	const lease = 2 * time.Second
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(chasmworker.EnableDurableWorkerHeartbeats, true),
		testcore.WithDynamicConfig(chasmworker.MinWorkerHeartbeatTimeout, lease),
	)
	ctx := s.Context()
	tv := env.Tv()
	namespace := env.Namespace().String()
	frontend := env.FrontendClient()
	started, err := frontend.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    namespace,
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
		RequestId:    tv.Any().String(),
	})
	require.NoError(t, err)
	poller := env.TaskPoller()
	_, err = poller.PollAndHandleWorkflowTask(tv, func(_ *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:          tv.ActivityID(),
					ActivityType:        tv.ActivityType(),
					TaskQueue:           tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(5 * time.Minute),
					RetryPolicy: &commonpb.RetryPolicy{
						InitialInterval: durationpb.New(time.Second),
						MaximumAttempts: 2,
					},
				},
			},
		}}}, nil
	}, taskpoller.WithContext(ctx))
	require.NoError(t, err)

	firstWorker := tv.WorkerInstanceKey()
	secondWorker := tv.WorkerIdentity()
	pollActivity := func(worker string, timeout time.Duration) *workflowservice.PollActivityTaskQueueResponse {
		t.Helper()
		pollCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		response, err := frontend.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace:         namespace,
			TaskQueue:         tv.TaskQueue(),
			Identity:          worker,
			WorkerInstanceKey: worker,
		})
		require.NoError(t, err)
		require.NotEmpty(t, response.GetTaskToken())
		return response
	}

	first := pollActivity(firstWorker, 25*time.Second)
	require.EqualValues(t, 1, first.GetAttempt())
	groupKey := tv.WorkflowID()
	heartbeat, err := frontend.RecordWorkerHeartbeat(ctx, &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:        namespace,
		Identity:         firstWorker,
		ResourceId:       groupKey,
		Version:          &workerpb.HeartbeatVersion{CurrentVersion: 1},
		HeartbeatTimeout: durationpb.New(lease),
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
			WorkerInstanceKey: firstWorker,
			WorkerIdentity:    firstWorker,
			TaskQueue:         tv.TaskQueue().GetName(),
			ActivityInfo: &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
				Delta: &workerpb.TaskBindingDelta{Bindings: []*workerpb.TaskBinding{{
					Operation: workerpb.TaskBinding_OPERATION_ADD,
					TaskToken: first.GetTaskToken(),
				}}},
			}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, heartbeat.GetStatus())
	require.NotEmpty(t, heartbeat.GetAckToken())

	// The first worker sends no further heartbeats and leaves its attempt running.
	// The second worker must get the retry well before the five-minute StartToClose.
	second := pollActivity(secondWorker, 45*time.Second)
	require.EqualValues(t, 2, second.GetAttempt())
	require.Equal(t, tv.ActivityID(), second.GetActivityId())
	require.Equal(t, started.GetRunId(), second.GetWorkflowExecution().GetRunId())

	state, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: namespace,
		Execution: &commonpb.WorkflowExecution{WorkflowId: groupKey},
		Archetype: chasmworker.Archetype,
	})
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, state.GetDatabaseMutableState().GetExecutionState().GetStatus())
	_, err = frontend.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: namespace,
		Identity:  secondWorker,
		TaskToken: second.GetTaskToken(),
	})
	require.NoError(t, err)
	_, err = poller.PollAndHandleWorkflowTask(tv, taskpoller.CompleteWorkflowHandler, taskpoller.WithContext(ctx))
	require.NoError(t, err)
	require.NoError(t, env.SdkClient().GetWorkflow(ctx, tv.WorkflowID(), started.GetRunId()).Get(ctx, nil))
}
