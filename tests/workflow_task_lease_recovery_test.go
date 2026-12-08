package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestLeasedWorkflowTaskRecoversFromLivenessLoss(t *testing.T) {
	t.Parallel()
	const (
		taskTimeout  = time.Second
		leaseTimeout = 4 * time.Second
		hardCap      = 8 * time.Second
	)
	for _, tc := range []struct {
		name        string
		lookupError error
		cold        bool
		waitForCap  bool
	}{
		{name: "worker stops heartbeating"},
		{name: "matching loses registry entry", lookupError: serviceerror.NewNotFound("worker registry entry lost")},
		{name: "matching unavailable", lookupError: serviceerror.NewUnavailable("worker registry unavailable"), waitForCap: true},
		{name: "matching lookup times out", lookupError: serviceerror.NewDeadlineExceeded("worker registry lookup timed out"), waitForCap: true},
		{name: "cold matching never hears from worker", cold: true, waitForCap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gracePeriod := time.Duration(0)
			if tc.cold {
				gracePeriod = time.Minute
			}
			env := testcore.NewEnv(t,
				testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, true),
				testcore.WithDynamicConfig(dynamicconfig.MatchingWorkflowTaskLeaseTimeout, leaseTimeout),
				testcore.WithDynamicConfig(dynamicconfig.MatchingWorkerRegistryLeaseStartupGracePeriod, gracePeriod),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowTaskMaxLeaseDuration, hardCap),
				testcore.WithDynamicConfig(dynamicconfig.HistoryTaskDLQEnabled, true),
				testcore.WithDynamicConfig(dynamicconfig.HistoryTaskDLQUnexpectedErrorAttempts, 1),
			)
			tv, ctx, client := env.Tv(), env.Context(), env.FrontendClient()
			ns := env.Namespace().String()
			heartbeatSent := time.Now()
			if !tc.cold {
				_, err := client.RecordWorkerHeartbeat(ctx, &workflowservice.RecordWorkerHeartbeatRequest{
					Namespace: ns,
					WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
						WorkerInstanceKey: tv.WorkerInstanceKey(),
						TaskQueue:         tv.TaskQueue().GetName(),
					}},
				})
				require.NoError(t, err)
			}
			if tc.lookupError != nil {
				env.InjectRequestFault(func(req any) error {
					if lookup, ok := req.(*matchingservice.DescribeWorkerRequest); ok &&
						lookup.GetCheckWorkflowTaskLease() &&
						lookup.GetRequest().GetWorkerInstanceKey() == tv.WorkerInstanceKey() {
						return tc.lookupError
					}
					return nil
				})
			}
			_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
				WorkflowTaskTimeout: durationpb.New(taskTimeout),
			})
			require.NoError(t, err)
			leased, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
				WorkerInstanceKey: tv.WorkerInstanceKey(), WorkerControlTaskQueue: tv.ControlQueueName(ns),
				Capabilities: &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: true},
			})
			require.NoError(t, err)
			require.True(t, leased.GetWorkflowTaskLeaseEnabled())
			require.NotNil(t, leased.GetWorkflowTaskLeaseDeadline())

			replacementIdentity := tv.Any().String()
			replacement, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: replacementIdentity,
			})
			require.NoError(t, err)
			require.NotEmpty(t, replacement.GetTaskToken())
			require.False(t, replacement.GetWorkflowTaskLeaseEnabled())
			require.Nil(t, replacement.GetWorkflowTaskLeaseDeadline())
			timedOut := historyrequire.New(t).RequireHistoryEvent(replacement.GetHistory().GetEvents(), enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT)
			require.Equal(t, leased.GetStartedEventId(), timedOut.GetWorkflowTaskTimedOutEventAttributes().GetStartedEventId())
			timedOutAt := timedOut.GetEventTime().AsTime()
			if tc.waitForCap {
				require.False(t, timedOutAt.Before(leased.GetWorkflowTaskLeaseDeadline().AsTime()))
			} else {
				require.True(t, timedOutAt.Before(leased.GetWorkflowTaskLeaseDeadline().AsTime()))
				if tc.lookupError == nil {
					require.False(t, timedOutAt.Before(heartbeatSent.Add(leaseTimeout)))
					// Lease expiry does not evict the worker from the registry.
					worker, err := client.DescribeWorker(ctx, &workflowservice.DescribeWorkerRequest{
						Namespace: ns, WorkerInstanceKey: tv.WorkerInstanceKey(),
					})
					require.NoError(t, err)
					require.Equal(t, tv.WorkerInstanceKey(), worker.GetWorkerInfo().GetWorkerHeartbeat().GetWorkerInstanceKey())
				}
			}

			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: leased.GetTaskToken(), Identity: tv.WorkerIdentity(),
			})
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: replacement.GetTaskToken(), Identity: replacementIdentity,
				Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
					},
				}},
			})
			require.NoError(t, err)
			history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: ns, Execution: leased.GetWorkflowExecution(),
			})
			require.NoError(t, err)
			historyrequire.New(t).RequireHistoryEvent(history.GetHistory().GetEvents(), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
		})
	}
}
