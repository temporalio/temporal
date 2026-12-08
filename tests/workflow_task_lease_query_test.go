package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkflowTaskLeaseNegotiatedOnPoll(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		requested          bool
		heartbeats         bool
		commands           bool
		disableLeases      bool
		disableSpeculation bool
		wantLease          bool
	}{
		{name: "requested", requested: true, heartbeats: true, commands: true, wantLease: true},
		{name: "not requested", heartbeats: true, commands: true},
		{name: "worker heartbeats disabled", requested: true, commands: true},
		{name: "worker commands disabled", requested: true, heartbeats: true},
		{name: "leases disabled for namespace", requested: true, heartbeats: true, commands: true, disableLeases: true},
		{name: "speculation disabled for namespace", requested: true, heartbeats: true, commands: true, disableSpeculation: true, wantLease: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t,
				testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, tc.heartbeats),
				testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, tc.commands),
			)
			if tc.disableLeases {
				env.OverrideDynamicConfig(dynamicconfig.WorkflowTaskLeasesEnabled, false)
			}
			if tc.disableSpeculation {
				env.OverrideDynamicConfig(dynamicconfig.SpeculativeExecutionEnabled, false)
			}
			leaseDuration := 12 * time.Second
			env.OverrideDynamicConfig(dynamicconfig.WorkflowTaskMaxLeaseDuration, leaseDuration)
			tv, ctx, client := env.Tv(), env.Context(), env.FrontendClient()
			ns := env.Namespace().String()
			_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
			})
			require.NoError(t, err)
			task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
				WorkerInstanceKey: tv.WorkerInstanceKey(), WorkerControlTaskQueue: tv.ControlQueueName(ns),
				Capabilities: &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: tc.requested},
			})
			require.NoError(t, err)
			require.NotEmpty(t, task.GetTaskToken())
			require.Equal(t, tc.wantLease, task.GetWorkflowTaskLeaseEnabled())
			if tc.wantLease {
				protorequire.ProtoEqual(t, timestamppb.New(task.GetStartedTime().AsTime().Add(leaseDuration)), task.GetWorkflowTaskLeaseDeadline())
			} else {
				require.Nil(t, task.GetWorkflowTaskLeaseDeadline())
			}
			require.Equal(t, tc.disableSpeculation, task.GetSpeculativeExecutionDisabled())
			require.True(t, task.GetSupportsDeferredCancellations())
			require.True(t, task.GetSupportsDeferredUpdates())
		})
	}
}

func TestWorkflowTaskFeatureConfigOnInlineSuccessor(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, true),
	)
	leaseDuration := time.Minute
	env.OverrideDynamicConfig(dynamicconfig.WorkflowTaskMaxLeaseDuration, leaseDuration)
	tv, ctx, client := env.Tv(), env.Context(), env.FrontendClient()
	ns := env.Namespace().String()
	_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
		TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
	})
	require.NoError(t, err)
	task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
		WorkerInstanceKey: tv.WorkerInstanceKey(), WorkerControlTaskQueue: tv.ControlQueueName(ns),
		Capabilities: &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: true},
	})
	require.NoError(t, err)
	require.True(t, task.GetWorkflowTaskLeaseEnabled())
	require.False(t, task.GetSpeculativeExecutionDisabled())

	format := enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS
	complete := func(token []byte) *workflowservice.PollWorkflowTaskQueueResponse {
		t.Helper()
		completed, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: token, Identity: tv.WorkerIdentity(),
			ForceCreateNewWorkflowTask: true, ReturnNewWorkflowTask: true, WorkflowHistoryFormat: format,
			ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
		})
		require.NoError(t, err)
		next := completed.GetWorkflowTask()
		require.NotEmpty(t, next.GetTaskToken())
		return next
	}
	inline := complete(task.GetTaskToken())
	require.True(t, inline.GetWorkflowTaskLeaseEnabled())
	protorequire.ProtoEqual(t, timestamppb.New(inline.GetStartedTime().AsTime().Add(leaseDuration)), inline.GetWorkflowTaskLeaseDeadline())

	env.OverrideDynamicConfig(dynamicconfig.WorkflowTaskLeasesEnabled, false)
	env.OverrideDynamicConfig(dynamicconfig.SpeculativeExecutionEnabled, false)
	next := complete(inline.GetTaskToken())
	require.False(t, next.GetWorkflowTaskLeaseEnabled())
	require.Nil(t, next.GetWorkflowTaskLeaseDeadline())
	require.True(t, next.GetSpeculativeExecutionDisabled())
	require.True(t, next.GetSupportsDeferredCancellations())
	require.True(t, next.GetSupportsDeferredUpdates())
	require.Equal(t, format, next.GetWorkflowHistoryFormat())
}

func TestSpeculativeExecutionConfigOnEagerStart(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.SpeculativeExecutionEnabled, false),
	)
	tv := env.Tv()
	started, err := env.FrontendClient().StartWorkflowExecution(env.Context(), &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
		TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(), RequestEagerExecution: true,
	})
	require.NoError(t, err)
	task := started.GetEagerWorkflowTask()
	require.NotEmpty(t, task.GetTaskToken())
	require.Nil(t, task.GetWorkflowTaskLeaseDeadline())
	require.True(t, task.GetSpeculativeExecutionDisabled())
	require.True(t, task.GetSupportsDeferredCancellations())
	require.True(t, task.GetSupportsDeferredUpdates())
}

func TestBufferedQueryNotifiesLeasedWorkflowTask(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, true),
	)
	tv := env.Tv()
	ctx := env.Context()
	client := env.FrontendClient()
	namespace := env.Namespace().String()
	controlQueue := tv.ControlQueueName(namespace)

	start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           namespace,
		WorkflowId:          tv.WorkflowID(),
		WorkflowType:        tv.WorkflowType(),
		TaskQueue:           tv.TaskQueue(),
		RequestId:           tv.RequestID(),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
	})
	require.NoError(t, err)
	execution := tv.WithRunID(start.GetRunId()).WorkflowExecution()
	task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace:              namespace,
		TaskQueue:              tv.TaskQueue(),
		Identity:               tv.WorkerIdentity(),
		WorkerInstanceKey:      tv.WorkerInstanceKey(),
		WorkerControlTaskQueue: controlQueue,
		Capabilities:           &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: true},
	})
	require.NoError(t, err)
	require.True(t, task.GetWorkflowTaskLeaseEnabled())

	type queryOutcome struct {
		response *workflowservice.QueryWorkflowResponse
		err      error
	}
	query := &querypb.WorkflowQuery{QueryType: tv.QueryType()}
	queryDone := make(chan queryOutcome, 1)
	go func() {
		response, err := client.QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{
			Namespace: namespace, Execution: execution, Query: query,
		})
		queryDone <- queryOutcome{response, err}
	}()

	// Receiving the notification proves the server buffered the Query before the WFT completes.
	var controlTask *workflowservice.PollNexusTaskQueueResponse
	await.Require(ctx, t, func(t *await.T) {
		var err error
		controlTask, err = client.PollNexusTaskQueue(t.Context(), &workflowservice.PollNexusTaskQueueRequest{
			Namespace: namespace,
			TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueue, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
			Identity:  tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.NotEmpty(t, controlTask.GetTaskToken())
	}, 20*time.Second, 100*time.Millisecond)
	var command workerservicepb.ExecuteCommandsRequest
	require.NoError(t, payload.Decode(controlTask.GetRequest().GetStartOperation().GetPayload(), &command))
	protorequire.ProtoEqual(t, &workerservicepb.ExecuteCommandsRequest{Commands: []*workerpb.WorkerCommand{{
		Type: &workerpb.WorkerCommand_WorkflowTaskNotification{WorkflowTaskNotification: &workerpb.WorkflowTaskNotification{
			TaskToken: task.GetTaskToken(),
			Reason:    workerpb.WorkflowTaskNotification_REASON_EXTERNAL_WORK_PENDING,
		}},
	}}}, &command)
	_, err = client.RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{
		Namespace: namespace,
		TaskToken: controlTask.GetTaskToken(),
		Identity:  tv.WorkerIdentity(),
		Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{}},
		}}},
	})
	require.NoError(t, err)

	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace:                      namespace,
		TaskToken:                      task.GetTaskToken(),
		Identity:                       tv.WorkerIdentity(),
		WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
		ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
	})
	require.NoError(t, err)
	queryTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: namespace, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, query, queryTask.GetQuery())
	result := payloads.EncodeString("committed state")
	_, err = client.RespondQueryTaskCompleted(ctx, &workflowservice.RespondQueryTaskCompletedRequest{
		Namespace: namespace, TaskToken: queryTask.GetTaskToken(),
		CompletedType: enumspb.QUERY_RESULT_TYPE_ANSWERED, QueryResult: result,
	})
	require.NoError(t, err)
	outcome := await.Rcv(t, queryDone)
	require.NoError(t, outcome.err)
	protorequire.ProtoEqual(t, result, outcome.response.GetQueryResult())

	response, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: namespace, Execution: execution,
	})
	require.NoError(t, err)
	historyrequire.New(t).EqualHistoryEvents(`
 1 WorkflowExecutionStarted
 2 WorkflowTaskScheduled
 3 WorkflowTaskStarted
 4 WorkflowTaskCompleted`, response.GetHistory().GetEvents())
}

type deferredWorkflowTaskOutcome int

const (
	completeOnOriginalShard deferredWorkflowTaskOutcome = iota
	timeOutAfterShardReload
	completeAfterShardReload
	completeWithLostHistoryResponse
	workerRejoinsBeforeShardReload
	workerRejoinsAfterShardReload
	workerRejoinsWithLostHeartbeatResponse
)

func TestLeasedWorkflowTaskTimeoutSurvivesShardReload(t *testing.T) {
	t.Parallel()
	testDeferredWorkflowTaskTimeout(t, timeOutAfterShardReload)
}

func TestCompletedLeasedWorkflowTaskDoesNotHoldTimerQueue(t *testing.T) {
	t.Parallel()
	testDeferredWorkflowTaskTimeout(t, completeOnOriginalShard)
}

func TestCompletedLeasedWorkflowTaskReclaimsTimerAfterShardReload(t *testing.T) {
	t.Parallel()
	testDeferredWorkflowTaskTimeout(t, completeAfterShardReload)
}

func TestCompletedLeasedWorkflowTaskReclaimsTimerAfterLostHistoryResponse(t *testing.T) {
	t.Parallel()
	testDeferredWorkflowTaskTimeout(t, completeWithLostHistoryResponse)
}

func TestLeasedWorkflowTaskSurvivesColdMatchingAndShardReload(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		outcome deferredWorkflowTaskOutcome
	}{
		{"worker heartbeats before History rechecks", workerRejoinsBeforeShardReload},
		{"History rechecks before worker heartbeats", workerRejoinsAfterShardReload},
		{"worker heartbeat succeeds but response is lost", workerRejoinsWithLostHeartbeatResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testDeferredWorkflowTaskTimeout(t, tc.outcome)
		})
	}
}

func testDeferredWorkflowTaskTimeout(t *testing.T, outcome deferredWorkflowTaskOutcome) {
	t.Helper()
	maxLease := time.Minute
	if outcome == timeOutAfterShardReload {
		maxLease = 6 * time.Second
	}
	env := testcore.NewEnv(t,
		testcore.WithDedicatedCluster(),
		testcore.WithDynamicConfig(dynamicconfig.AcquireShardInterval, time.Second),
		testcore.WithDynamicConfig(dynamicconfig.AdminEnableListHistoryTasks, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableBestEffortDeleteTasksOnWorkflowUpdate, false),
		testcore.WithDynamicConfig(dynamicconfig.TimerProcessorUpdateAckInterval, time.Second),
		testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkerCommandsEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkflowTaskMaxLeaseDuration, maxLease),
	)
	tv := env.Tv()
	ctx, client := env.Context(), env.FrontendClient()
	ns := env.Namespace().String()
	lookupWorkerLease := func() *matchingservice.DescribeWorkerResponse {
		t.Helper()
		lookup, err := env.GetTestCluster().MatchingClient().DescribeWorker(ctx, &matchingservice.DescribeWorkerRequest{
			NamespaceId:            env.NamespaceID().String(),
			Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: tv.WorkerInstanceKey()},
			CheckWorkflowTaskLease: true,
		})
		require.NoError(t, err)
		return lookup
	}
	heartbeat := func() {
		t.Helper()
		lostResponse := outcome == workerRejoinsWithLostHeartbeatResponse
		if lostResponse {
			env.InjectResponseFault(func(req, _ any, err error) error {
				if _, ok := req.(*workflowservice.RecordWorkerHeartbeatRequest); ok && err == nil {
					return serviceerror.NewCanceled("lost worker heartbeat response")
				}
				return nil
			})
		}
		_, err := client.RecordWorkerHeartbeat(ctx, &workflowservice.RecordWorkerHeartbeatRequest{
			Namespace: ns,
			WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
				WorkerInstanceKey: tv.WorkerInstanceKey(),
				TaskQueue:         tv.TaskQueue().GetName(),
			}},
		})
		if lostResponse {
			require.ErrorAs(t, err, new(*serviceerror.Canceled))
		} else {
			require.NoError(t, err)
		}
	}
	coldMatching := outcome == workerRejoinsBeforeShardReload || outcome == workerRejoinsAfterShardReload ||
		outcome == workerRejoinsWithLostHeartbeatResponse
	if coldMatching {
		// Withhold the heartbeat so the real startup recovery path sees an empty registry.
		lookup := lookupWorkerLease()
		require.NotNil(t, lookup.GetWorkerLeaseRecoveryDeadline())
		require.Nil(t, lookup.GetWorkerLeaseExpiration())
	} else {
		heartbeat()
	}
	capture := env.StartNamespaceMetricCapture()
	_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          tv.WorkflowID(),
		WorkflowType:        tv.WorkflowType(),
		TaskQueue:           tv.TaskQueue(),
		RequestId:           tv.RequestID(),
		WorkflowTaskTimeout: durationpb.New(time.Second),
	})
	require.NoError(t, err)
	poll := &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace:              ns,
		TaskQueue:              tv.TaskQueue(),
		Identity:               tv.WorkerIdentity(),
		WorkerInstanceKey:      tv.WorkerInstanceKey(),
		WorkerControlTaskQueue: tv.ControlQueueName(ns),
		Capabilities:           &workflowservice.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowTaskLeases: true},
	}
	task, err := client.PollWorkflowTaskQueue(ctx, poll)
	require.NoError(t, err)
	require.True(t, task.GetWorkflowTaskLeaseEnabled())

	shardID := common.WorkflowIDToHistoryShard(env.NamespaceID().String(), tv.WorkflowID(), env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)
	timerRange := &historyspb.TaskRange{
		InclusiveMinTaskKey: &historyspb.TaskKey{FireTime: timestamppb.New(task.GetStartedTime().AsTime().Truncate(time.Second))},
		ExclusiveMaxTaskKey: &historyspb.TaskKey{FireTime: timestamppb.New(task.GetStartedTime().AsTime().Add(10 * time.Minute))},
	}
	timerIDs := func(ctx context.Context) ([]int64, error) {
		var ids []int64
		req := &adminservice.ListHistoryTasksRequest{
			ShardId: shardID, Category: int32(tasks.CategoryIDTimer), TaskRange: timerRange, BatchSize: 100,
		}
		for {
			resp, err := env.AdminClient().ListHistoryTasks(ctx, req)
			if err != nil {
				return nil, err
			}
			for _, timer := range resp.GetTasks() {
				if timer.GetWorkflowId() == tv.WorkflowID() && timer.GetTaskType() == enumsspb.TASK_TYPE_WORKFLOW_TASK_TIMEOUT {
					ids = append(ids, timer.GetTaskId())
				}
			}
			req.NextPageToken = resp.GetNextPageToken()
			if len(req.NextPageToken) == 0 {
				return ids, nil
			}
		}
	}
	original, err := timerIDs(ctx)
	require.NoError(t, err)
	require.Len(t, original, 1)

	timeoutChecks := func() int {
		var checks int
		for _, recording := range capture.Metric(metrics.TaskRequests.Name()) {
			if recording.Tags[metrics.OperationTagName] == metrics.TaskTypeTimerActiveTaskWorkflowTaskTimeout {
				checks++
			}
		}
		return checks
	}
	// The task-request metric is emitted after the timeout executor checks the lease.
	await.RequireTrue(t, func() bool { return timeoutChecks() > 0 }, 4*time.Second, 20*time.Millisecond)
	afterCheck, err := timerIDs(ctx)
	require.NoError(t, err)
	require.Equal(t, original, afterCheck)

	if outcome == workerRejoinsBeforeShardReload {
		heartbeat()
	}
	if outcome == timeOutAfterShardReload || outcome == completeAfterShardReload || coldMatching {
		beforeReload := timeoutChecks()
		env.CloseShard(env.NamespaceID().String(), tv.WorkflowID())
		if outcome != timeOutAfterShardReload {
			// A check now must come from reloading
			// the original timeout, not from the old in-memory deferral waking up.
			await.RequireTrue(t, func() bool { return timeoutChecks() > beforeReload }, 10*time.Second, 20*time.Millisecond)
			afterReload, err := timerIDs(ctx)
			require.NoError(t, err)
			require.Equal(t, original, afterReload)
		}
	}
	if outcome == workerRejoinsAfterShardReload || outcome == workerRejoinsWithLostHeartbeatResponse {
		heartbeat()
	}
	if coldMatching {
		lookup := lookupWorkerLease()
		require.Nil(t, lookup.GetWorkerLeaseRecoveryDeadline())
		require.NotNil(t, lookup.GetWorkerLeaseExpiration())
	}

	if outcome != timeOutAfterShardReload {
		if outcome == completeWithLostHistoryResponse {
			env.InjectResponseFault(func(req, _ any, err error) error {
				if _, ok := req.(*historyservice.RespondWorkflowTaskCompletedRequest); ok && err == nil {
					return serviceerror.NewUnavailable("lost History completion response")
				}
				return nil
			})
		}
		request := &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: ns, TaskToken: task.GetTaskToken(), Identity: tv.WorkerIdentity(),
		}
		_, err := client.RespondWorkflowTaskCompleted(ctx, request)
		if outcome == completeWithLostHistoryResponse {
			require.Error(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, request)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
		} else {
			require.NoError(t, err)
		}
		// The queue must reclaim the original row well before its deferred deadline.
		await.Require(ctx, t, func(t *await.T) {
			ids, err := timerIDs(t.Context())
			require.NoError(t, err)
			require.Empty(t, ids)
		}, 8*time.Second, 50*time.Millisecond)
		if outcome == completeAfterShardReload || outcome == completeWithLostHistoryResponse || coldMatching {
			response, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: ns, Execution: task.GetWorkflowExecution(),
			})
			require.NoError(t, err)
			historyrequire.New(t).EqualHistoryEvents(`
 1 WorkflowExecutionStarted
 2 WorkflowTaskScheduled
 3 WorkflowTaskStarted
 4 WorkflowTaskCompleted {"StartedEventId": 3}`, response.GetHistory().GetEvents())
		}
		return
	}

	pollCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	retry, err := client.PollWorkflowTaskQueue(pollCtx, poll)
	require.NoError(t, err)
	require.NotEmpty(t, retry.GetTaskToken())
	timedOut := historyrequire.New(t).RequireHistoryEvent(retry.GetHistory().GetEvents(), enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT)
	require.Equal(t, task.GetStartedEventId(), timedOut.GetWorkflowTaskTimedOutEventAttributes().GetStartedEventId())
	require.GreaterOrEqual(t, timedOut.GetEventTime().AsTime().Sub(task.GetStartedTime().AsTime()), maxLease)
}
