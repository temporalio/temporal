package tests

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkflowTaskLeaseLookupCoalescesAcrossShards(t *testing.T) {
	t.Parallel()
	const shardCount int32 = 2
	const hardCap = 8 * time.Second
	env := testcore.NewEnv(t,
		testcore.WithHistoryShardCount(shardCount),
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingWorkflowTaskLeaseTimeout, time.Minute),
		testcore.WithDynamicConfig(dynamicconfig.WorkflowTaskLeaseCacheTTL, time.Duration(0)),
		testcore.WithDynamicConfig(dynamicconfig.WorkflowTaskMaxLeaseDuration, hardCap),
	)
	tv, ctx, client := env.Tv(), env.Context(), env.FrontendClient()
	ns, nsID := env.Namespace().String(), env.NamespaceID().String()
	require.Equal(t, 1, env.GetTestClusterConfig().HistoryConfig.NumHistoryHosts)

	firstID := tv.WorkflowID()
	firstShard := common.WorkflowIDToHistoryShard(nsID, firstID, shardCount)
	var secondID string
	for i := range 64 {
		candidate := tv.WithWorkflowIDNumber(i).WorkflowID()
		if common.WorkflowIDToHistoryShard(nsID, candidate, shardCount) != firstShard {
			secondID = candidate
			break
		}
	}
	require.NotEmpty(t, secondID, "could not find a Workflow ID on the other shard")

	joined := make(chan struct{}, 2)
	env.InjectHook(testhooks.NewHook(testhooks.HistoryWorkflowTaskLeaseLookupJoined, func() {
		select {
		case joined <- struct{}{}:
		default:
		}
	}))
	var matchingCalls atomic.Int32
	var liveReplies atomic.Int32
	releaseMatching := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseMatching) })
	defer release()
	faults := env.GetTestCluster().Host().GetGRPCFaultGenerator()
	t.Cleanup(faults.RegisterResponseCallback(grpcfaults.Scope{NamespaceID: env.NamespaceID()}, func(ctx context.Context, _ string, req, resp any, err error) *grpcfaults.Outcome {
		lookup, ok := req.(*matchingservice.DescribeWorkerRequest)
		if !ok || !lookup.GetCheckWorkflowTaskLease() || lookup.GetRequest().GetWorkerInstanceKey() != tv.WorkerInstanceKey() {
			return nil
		}
		matchingCalls.Add(1)
		select {
		case <-ctx.Done():
			return &grpcfaults.Outcome{Error: ctx.Err()}
		case <-releaseMatching:
			if reply, ok := resp.(*matchingservice.DescribeWorkerResponse); err == nil &&
				ok && reply.GetWorkerLeaseExpiration().AsTime().After(time.Now()) {
				liveReplies.Add(1)
			}
			return nil
		}
	}))

	_, err := client.RecordWorkerHeartbeat(ctx, &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace: ns,
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
			WorkerInstanceKey: tv.WorkerInstanceKey(),
			TaskQueue:         tv.TaskQueue().GetName(),
		}},
	})
	require.NoError(t, err)
	capture := env.StartNamespaceMetricCapture()
	for _, workflowID := range []string{firstID, secondID} {
		_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: workflowID, WorkflowType: tv.WorkflowType(),
			TaskQueue: tv.TaskQueue(), RequestId: tv.Any().RunID(),
			WorkflowTaskTimeout: durationpb.New(time.Second),
		})
		require.NoError(t, err)
	}
	leased := make(map[string]*workflowservice.PollWorkflowTaskQueueResponse, 2)
	for range 2 {
		task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
			WorkerInstanceKey: tv.WorkerInstanceKey(), WorkerControlTaskQueue: tv.ControlQueueName(ns),
			Capabilities: &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: true},
		})
		require.NoError(t, err)
		require.True(t, task.GetWorkflowTaskLeaseEnabled())
		require.NotNil(t, task.GetWorkflowTaskLeaseDeadline())
		leased[task.GetWorkflowExecution().GetWorkflowId()] = task
	}
	require.Contains(t, leased, firstID)
	require.Contains(t, leased, secondID)
	await.Rcv(t, joined)
	await.Rcv(t, joined)
	release()

	// A task request is recorded after its timeout check returns, so both
	// checks must have processed the shared reply before asserting the RPC count.
	await.RequireTrue(t, func() bool {
		checks := 0
		for _, recording := range capture.Metric(metrics.TaskRequests.Name()) {
			if recording.Tags[metrics.OperationTagName] == metrics.TaskTypeTimerActiveTaskWorkflowTaskTimeout {
				checks++
			}
		}
		return checks >= 2
	}, 4*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, matchingCalls.Load())
	require.EqualValues(t, 1, liveReplies.Load())
	for _, task := range leased {
		history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: task.GetWorkflowExecution(),
		})
		require.NoError(t, err)
		for _, event := range history.GetHistory().GetEvents() {
			require.NotEqual(t, enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, event.GetEventType())
		}
	}

	// Matching's heartbeat is still live when the two hard deadlines expire.
	for range 2 {
		replacement, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		workflowID := replacement.GetWorkflowExecution().GetWorkflowId()
		require.Contains(t, leased, workflowID)
		original := leased[workflowID]
		delete(leased, workflowID)
		timedOut := historyrequire.New(t).RequireHistoryEvent(replacement.GetHistory().GetEvents(), enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT)
		require.Equal(t, original.GetStartedEventId(), timedOut.GetWorkflowTaskTimedOutEventAttributes().GetStartedEventId())
		require.False(t, timedOut.GetEventTime().AsTime().Before(original.GetWorkflowTaskLeaseDeadline().AsTime()))
	}
}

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
