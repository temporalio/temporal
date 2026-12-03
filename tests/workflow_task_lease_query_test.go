package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	querypb "go.temporal.io/api/query/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestBufferedQueryNotifiesLeasedWorkflowTask(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t)
	tv := env.Tv()
	ctx := env.Context()
	client := env.FrontendClient()
	namespace := env.Namespace().String()
	controlQueue := tv.ControlQueueName(namespace)

	start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:            namespace,
		WorkflowId:           tv.WorkflowID(),
		WorkflowType:         tv.WorkflowType(),
		TaskQueue:            tv.TaskQueue(),
		RequestId:            tv.RequestID(),
		UseWorkflowTaskLease: true,
		WorkflowTaskTimeout:  durationpb.New(time.Minute),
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
