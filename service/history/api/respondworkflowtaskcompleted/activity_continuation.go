package respondworkflowtaskcompleted

import (
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/recordactivitytaskstarted"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
)

func (handler *WorkflowTaskCompletedHandler) InvokeActivityContinuation(
	ctx context.Context,
	req *historyservice.RespondActivityTaskCompletedWithStartRequest,
) (*historyservice.RespondActivityTaskCompletedWithStartResponse, error) {
	r := req.GetCompleteRequest()
	if r.GetWorkflowTime() == nil || r.GetWorkflowTime().CheckValid() != nil ||
		r.GetPreviousWorkflowTaskStartedEventId() <= 0 ||
		r.GetExpectedNextEventId() <= r.GetPreviousWorkflowTaskStartedEventId() ||
		r.GetHistorySizeBytes() < 0 {
		return nil, serviceerror.NewInvalidArgument("Invalid Activity continuation fence")
	}
	for _, cmd := range r.GetCommands() {
		switch cmd.GetCommandType() {
		case enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, enumspb.COMMAND_TYPE_START_TIMER,
			enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
		default:
			return nil, serviceerror.NewFailedPrecondition("Command requires a polled Workflow Task")
		}
	}
	if usesLocalExecution(historyi.WorkflowTaskCompletionPayload{Commands: r.GetCommands()}, r.GetSdkMetadata()) {
		return nil, serviceerror.NewFailedPrecondition("Local Execution requires a polled Workflow Task")
	}
	response, err := handler.invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: req.GetNamespaceId(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:         r.GetTaskToken(),
			Identity:          r.GetIdentity(),
			Namespace:         r.GetNamespace(),
			Commands:          r.GetCommands(),
			SdkMetadata:       r.GetSdkMetadata(),
			DeploymentOptions: r.GetDeploymentOptions(),
			Capabilities:      &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{ActivityCompletionWithStart: true},
		},
	}, r)
	if err != nil {
		return nil, err
	}
	return &historyservice.RespondActivityTaskCompletedWithStartResponse{
		Response: &workflowservice.RespondActivityTaskCompletedWithStartResponse{ActivityTasks: response.ActivityTasks},
	}, nil
}

func (handler *WorkflowTaskCompletedHandler) checkContinuation(
	ctx context.Context,
	lease api.WorkflowLease,
	token *tokenspb.Task,
	req *workflowservice.RespondActivityTaskCompletedWithStartRequest,
) (*persistencespb.ActivityInfo, error) {
	ms := lease.GetMutableState()
	if token.GetRunId() == "" || token.GetScheduledEventId() <= 0 || len(token.GetComponentRef()) != 0 {
		return nil, serviceerror.NewFailedPrecondition("Activity does not belong to a Workflow continuation")
	}
	ai, ok := ms.GetActivityInfo(token.GetScheduledEventId())
	if !ok || api.IsActivityTaskNotFoundForToken(token, ai, nil) {
		return nil, consts.ErrActivityTaskNotFound
	}
	if !recordactivitytaskstarted.ContinuationEligible(handler.shardContext, ms, lease.GetContext().UpdateRegistry(ctx)) ||
		ms.GetNextEventID() != req.GetExpectedNextEventId() ||
		ms.GetCurrentVersion() != req.GetHistoryVersion() ||
		ms.GetHistorySize() != req.GetHistorySizeBytes() ||
		ms.GetLastCompletedWorkflowTaskStartedEventId() != req.GetPreviousWorkflowTaskStartedEventId() ||
		(ai.GetStartedIdentity() != "" && ai.GetStartedIdentity() != req.GetIdentity()) ||
		ai.GetCancelRequested() || ai.GetPaused() ||
		req.GetDeploymentOptions().GetWorkerVersioningMode() == enumspb.WORKER_VERSIONING_MODE_VERSIONED {
		return nil, serviceerror.NewFailedPrecondition("Workflow is no longer at the offered continuation")
	}
	t := req.GetWorkflowTime().AsTime()
	if t.Before(ai.GetStartedTime().AsTime()) || t.After(handler.timeSource.Now().Add(time.Second)) {
		return nil, serviceerror.NewFailedPrecondition("Activity continuation clock does not match the server")
	}
	if limit := handler.config.BlobSizeLimitError(ms.GetNamespaceEntry().Name().String()); req.GetResult().Size() > limit {
		return nil, serviceerror.NewFailedPrecondition("Activity result exceeds the size limit")
	}
	return ai, nil
}

func (handler *WorkflowTaskCompletedHandler) startContinuation(
	ms historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	req *workflowservice.RespondActivityTaskCompletedWithStartRequest,
) (*historyi.WorkflowTaskInfo, error) {
	completed, err := ms.AddActivityTaskCompletedEvent(ai.GetScheduledEventId(), ai.GetStartedEventId(),
		&workflowservice.RespondActivityTaskCompletedRequest{Identity: req.GetIdentity(), Result: req.GetResult()})
	if err != nil {
		return nil, err
	}
	t := req.GetWorkflowTime().AsTime()
	completed.EventTime = req.GetWorkflowTime()
	var task *historyi.WorkflowTaskInfo
	err = ms.WithLocalExecutionHistoryEvents(t, func() error {
		task, err = ms.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
		if err != nil {
			return err
		}
		var started *historypb.HistoryEvent
		started, task, err = ms.AddWorkflowTaskStartedEvent(
			task.ScheduledEventID, ai.GetRequestId(), task.TaskQueue, req.GetIdentity(), nil, nil, nil, false, nil, -1,
		)
		if err != nil {
			return err
		}
		if started == nil || started.GetWorkflowTaskStartedEventAttributes().GetSuggestContinueAsNew() {
			return serviceerror.NewFailedPrecondition("Workflow requires a polled Workflow Task")
		}
		attrs := started.GetWorkflowTaskStartedEventAttributes()
		attrs.HistorySizeBytes = req.GetHistorySizeBytes()
		attrs.LocalTimersAndActivities = false
		task.LocalTimersAndActivities = false
		return nil
	})
	return task, err
}

func (handler *WorkflowTaskCompletedHandler) recordContinuationMetrics(
	ms historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	workflowType string,
) {
	workflow.RecordActivityCompletionMetrics(handler.shardContext, ms.GetNamespaceEntry().Name(), ai.GetTaskQueue(), workflow.ActivityCompletionMetrics{
		AttemptStartedTime: ai.GetStartedTime().AsTime(),
		FirstScheduledTime: ai.GetFirstScheduledTime().AsTime(),
		Status:             workflow.ActivityStatusSucceeded,
		Closed:             true,
	}, metrics.OperationTag(metrics.HistoryRespondActivityTaskCompletedScope),
		metrics.NamespaceTag(ms.GetNamespaceEntry().Name().String()),
		metrics.WorkflowTypeTag(workflowType), metrics.ActivityTypeTag(ai.GetActivityType().GetName()))
}
