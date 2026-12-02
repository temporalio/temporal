package updateactivityoptions

import (
	"context"
	"strings"

	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/activityoptions"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
)

func Invoke(
	ctx context.Context,
	request *historyservice.UpdateActivityOptionsRequest,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) (resp *historyservice.UpdateActivityOptionsResponse, retError error) {
	updateRequest := request.GetUpdateRequest()

	mask := updateRequest.GetUpdateMask()
	if mask != nil && updateRequest.RestoreOriginal {
		updateFields := util.ParseFieldMask(mask)
		if len(updateFields) != 0 {
			return nil, serviceerror.NewInvalidArgument("Both UpdateMask and RestoreOriginal are provided")
		}
	}

	validator := api.NewCommandAttrValidator(
		shardContext.GetNamespaceRegistry(),
		shardContext.GetConfig(),
		nil,
	)

	var response *historyservice.UpdateActivityOptionsResponse
	var activityMetrics []workflow.ActivityMetricsInfo

	err := api.GetAndUpdateWorkflowWithNew(
		ctx,
		nil,
		definition.NewWorkflowKey(
			request.NamespaceId,
			updateRequest.GetExecution().GetWorkflowId(),
			updateRequest.GetExecution().GetRunId(),
		),
		func(workflowLease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			mutableState := workflowLease.GetMutableState()
			var updatedActivities []*persistencespb.ActivityInfo
			var err error
			if updateRequest.RestoreOriginal {
				response, updatedActivities, err = restoreOriginalOptionsWithMetadata(ctx, mutableState, updateRequest, request.GetRequestId())
			} else {
				response, updatedActivities, err = processActivityOptionsRequestWithMetadata(
					validator,
					mutableState,
					updateRequest,
					request.GetNamespaceId(),
					request.GetRequestId(),
				)
			}

			if err != nil {
				return nil, err
			}
			for _, activityInfo := range updatedActivities {
				wf, _, err := mutableState.ChasmWorkflowForActivity(ctx, activityInfo.GetScheduledEventId())
				if err != nil {
					return nil, err
				}
				if wf == nil {
					activityMetrics = append(activityMetrics, workflow.NewActivityMetricsInfo(mutableState, activityInfo))
				}
			}
			return &api.UpdateWorkflowAction{
				Noop:               false,
				CreateWorkflowTask: false,
			}, nil
		},
		nil,
		shardContext,
		workflowConsistencyChecker,
	)

	if err != nil {
		return nil, err
	}

	for _, info := range activityMetrics {
		metrics.ActivityUpdateOptions.With(info.MetricsHandler(shardContext, metrics.ActivityUpdateOptionsScope)).Record(1)
	}

	logger := shardContext.GetLogger()
	if updateRequest.RestoreOriginal {
		logger.Info("updateactivityoptions: activity options restored to original",
			tag.WorkflowNamespaceID(request.GetNamespaceId()),
			tag.WorkflowID(updateRequest.GetExecution().GetWorkflowId()),
			tag.WorkflowRunID(updateRequest.GetExecution().GetRunId()),
		)
	} else if mask := updateRequest.GetUpdateMask(); mask != nil {
		updatedFields := util.ParseFieldMask(mask)
		fields := make([]string, 0, len(updatedFields))
		for f := range updatedFields {
			fields = append(fields, f)
		}
		logger.Info("updateactivityoptions: activity options updated",
			tag.WorkflowNamespaceID(request.GetNamespaceId()),
			tag.WorkflowID(updateRequest.GetExecution().GetWorkflowId()),
			tag.WorkflowRunID(updateRequest.GetExecution().GetRunId()),
			tag.NewStringTag("updated_fields", strings.Join(fields, ",")),
		)
	}

	return response, err
}

func processActivityOptionsRequest(
	validator *api.CommandAttrValidator,
	mutableState historyi.MutableState,
	updateRequest *workflowservice.UpdateActivityOptionsRequest,
	namespaceID string,
) (*historyservice.UpdateActivityOptionsResponse, []*persistencespb.ActivityInfo, error) {
	return processActivityOptionsRequestWithMetadata(validator, mutableState, updateRequest, namespaceID, "")
}

func processActivityOptionsRequestWithMetadata(
	validator *api.CommandAttrValidator,
	mutableState historyi.MutableState,
	updateRequest *workflowservice.UpdateActivityOptionsRequest,
	namespaceID, requestID string,
) (*historyservice.UpdateActivityOptionsResponse, []*persistencespb.ActivityInfo, error) {
	if !mutableState.IsWorkflowExecutionRunning() {
		return nil, nil, consts.ErrWorkflowCompleted
	}
	mergeFrom := updateRequest.GetActivityOptions()
	if mergeFrom == nil {
		return nil, nil, serviceerror.NewInvalidArgument("ActivityOptions are not provided")
	}

	activityIDs := getActivityIDs(updateRequest, mutableState)

	if len(activityIDs) == 0 {
		return nil, nil, consts.ErrActivityNotFound
	}

	mask := updateRequest.GetUpdateMask()
	if mask == nil {
		return nil, nil, serviceerror.NewInvalidArgument("UpdateMask is not provided")
	}

	updateFields := util.ParseFieldMask(mask)

	var adjustedOptions *activitypb.ActivityOptions
	updatedActivities := make([]*persistencespb.ActivityInfo, 0, len(activityIDs))
	var err error
	for _, activityId := range activityIDs {
		ai, activityFound := mutableState.GetActivityByActivityID(activityId)

		if !activityFound {
			return nil, nil, consts.ErrActivityNotFound
		}
		wf, wfCtx, ownerErr := mutableState.ChasmWorkflowForActivity(context.Background(), ai.GetScheduledEventId())
		if ownerErr != nil {
			return nil, nil, ownerErr
		}
		if wf != nil {
			adjustedOptions, err = wf.UpdateActivityOptions(wfCtx, ai.GetScheduledEventId(), &workflowservice.UpdateActivityExecutionOptionsRequest{
				Namespace:       updateRequest.GetNamespace(),
				ActivityId:      activityId,
				Identity:        updateRequest.GetIdentity(),
				RequestId:       requestID,
				ActivityOptions: mergeFrom,
				UpdateMask:      mask,
				RestoreOriginal: updateRequest.GetRestoreOriginal(),
			})
			if err != nil {
				return nil, nil, err
			}
			updatedActivities = append(updatedActivities, ai)
			continue
		}
		if util.FieldMaskHasPathOrSubPath(updateFields, "handoffOptions") && mergeFrom.GetHandoffOptions() != nil {
			return nil, nil, serviceerror.NewInvalidArgument("cannot add handoff options to a legacy activity")
		}
		if _, ok := updateFields["startDelay"]; ok {
			return nil, nil, serviceerror.NewInvalidArgument("start delay updates are not supported for legacy activities")
		}

		if adjustedOptions, err = processActivityOptionsUpdate(validator, mutableState, namespaceID, ai, mergeFrom, updateFields); err != nil {
			return nil, nil, err
		}
		updatedActivities = append(updatedActivities, ai)
	}

	// fill the response
	response := &historyservice.UpdateActivityOptionsResponse{
		ActivityOptions: adjustedOptions,
	}
	return response, updatedActivities, nil
}

func processActivityOptionsUpdate(
	validator *api.CommandAttrValidator,
	mutableState historyi.MutableState,
	namespaceID string,
	ai *persistencespb.ActivityInfo,
	mergeFrom *activitypb.ActivityOptions,
	updateFields map[string]struct{},
) (*activitypb.ActivityOptions, error) {

	mergeInto := &activitypb.ActivityOptions{
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: ai.TaskQueue,
		},
		ScheduleToCloseTimeout: ai.ScheduleToCloseTimeout,
		ScheduleToStartTimeout: ai.ScheduleToStartTimeout,
		StartToCloseTimeout:    ai.StartToCloseTimeout,
		HeartbeatTimeout:       ai.HeartbeatTimeout,
		Priority:               common.CloneProto(ai.Priority),
		RetryPolicy: &commonpb.RetryPolicy{
			BackoffCoefficient: ai.RetryBackoffCoefficient,
			InitialInterval:    ai.RetryInitialInterval,
			MaximumInterval:    ai.RetryMaximumInterval,
			MaximumAttempts:    ai.RetryMaximumAttempts,
		},
	}

	// update activity options
	if err := activityoptions.MergeActivityOptions(mergeInto, mergeFrom, updateFields); err != nil {
		return nil, err
	}

	if util.FieldMaskHasSubPath(updateFields, "retryPolicy") {
		if err := retrypolicy.Validate(mergeInto.GetRetryPolicy()); err != nil {
			return nil, err
		}
	}

	// validate the updated options
	adjustedOptions, err := adjustActivityOptions(validator, namespaceID, mutableState.GetExecutionInfo().TaskQueue, ai.ActivityId, ai.ActivityType, mergeInto)
	if err != nil {
		return nil, err
	}

	return updateActivityOptions(mutableState, ai, adjustedOptions)
}

func adjustActivityOptions(
	validator *api.CommandAttrValidator,
	namespaceID string,
	workflowTaskQueue string,
	activityID string,
	activityType *commonpb.ActivityType,
	ao *activitypb.ActivityOptions,
) (*activitypb.ActivityOptions, error) {
	attributes := &commandpb.ScheduleActivityTaskCommandAttributes{
		TaskQueue:              ao.TaskQueue,
		ScheduleToCloseTimeout: ao.ScheduleToCloseTimeout,
		ScheduleToStartTimeout: ao.ScheduleToStartTimeout,
		StartToCloseTimeout:    ao.StartToCloseTimeout,
		HeartbeatTimeout:       ao.HeartbeatTimeout,
		ActivityId:             activityID,
		ActivityType:           activityType,
	}

	_, err := validator.ValidateActivityScheduleAttributes(namespace.ID(namespaceID), attributes, nil, workflowTaskQueue)
	if err != nil {
		return nil, err
	}

	ao.ScheduleToCloseTimeout = attributes.ScheduleToCloseTimeout
	ao.ScheduleToStartTimeout = attributes.ScheduleToStartTimeout
	ao.StartToCloseTimeout = attributes.StartToCloseTimeout
	ao.HeartbeatTimeout = attributes.HeartbeatTimeout

	return ao, nil
}

func getActivityIDs(updateRequest *workflowservice.UpdateActivityOptionsRequest, ms historyi.MutableState) []string {
	var activityIDs []string
	switch a := updateRequest.GetActivity().(type) {
	case *workflowservice.UpdateActivityOptionsRequest_Id:
		activityIDs = append(activityIDs, a.Id)
	case *workflowservice.UpdateActivityOptionsRequest_Type:
		activityType := a.Type
		for _, ai := range ms.GetPendingActivityInfos() {
			if ai.ActivityType.Name == activityType {
				activityIDs = append(activityIDs, ai.ActivityId)
			}
		}
	case *workflowservice.UpdateActivityOptionsRequest_MatchAll:
		for _, ai := range ms.GetPendingActivityInfos() {
			activityIDs = append(activityIDs, ai.ActivityId)
		}
	}
	return activityIDs
}

func updateActivityOptions(
	ms historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	activityOptions *activitypb.ActivityOptions,
) (*activitypb.ActivityOptions, error) {
	var err error
	if err = ms.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		// update activity info with new options
		activityInfo.TaskQueue = activityOptions.TaskQueue.Name
		activityInfo.ScheduleToCloseTimeout = activityOptions.ScheduleToCloseTimeout
		activityInfo.ScheduleToStartTimeout = activityOptions.ScheduleToStartTimeout
		activityInfo.StartToCloseTimeout = activityOptions.StartToCloseTimeout
		activityInfo.HeartbeatTimeout = activityOptions.HeartbeatTimeout
		activityInfo.Priority = activityOptions.Priority
		activityInfo.RetryMaximumInterval = activityOptions.RetryPolicy.MaximumInterval
		activityInfo.RetryBackoffCoefficient = activityOptions.RetryPolicy.BackoffCoefficient
		activityInfo.RetryInitialInterval = activityOptions.RetryPolicy.InitialInterval
		activityInfo.RetryMaximumAttempts = activityOptions.RetryPolicy.MaximumAttempts

		// move forward activity version
		activityInfo.Stamp++

		// invalidate timers
		activityInfo.TimerTaskStatus = workflow.TimerTaskStatusNone
		return nil
	}); err != nil {
		return nil, err
	}

	if workflow.GetActivityState(ai) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
		// in this case we always want to generate a new retry task

		// two options - activity can be in backoff, or scheduled (waiting to be started)
		// if activity in backoff
		// 		in this case there is already old retry task
		// 		it will be ignored because of stamp mismatch
		// if activity is scheduled and waiting to be started
		// 		eventually matching service will call history service (recordActivityTaskStarted)
		// 		history service will return error based on stamp. Task will be dropped

		nextScheduledTime := workflow.GetNextScheduledTime(ai)
		err = ms.RegenerateActivityRetryTask(ai, nextScheduledTime)
		if err != nil {
			return nil, err
		}
	}

	return activityOptions, nil

}

func restoreOriginalOptions(
	ctx context.Context,
	ms historyi.MutableState,
	updateRequest *workflowservice.UpdateActivityOptionsRequest,
) (*historyservice.UpdateActivityOptionsResponse, []*persistencespb.ActivityInfo, error) {
	return restoreOriginalOptionsWithMetadata(ctx, ms, updateRequest, "")
}

func restoreOriginalOptionsWithMetadata(
	ctx context.Context,
	ms historyi.MutableState,
	updateRequest *workflowservice.UpdateActivityOptionsRequest,
	requestID string,
) (*historyservice.UpdateActivityOptionsResponse, []*persistencespb.ActivityInfo, error) {

	activityIDs := getActivityIDs(updateRequest, ms)

	if len(activityIDs) == 0 {
		return nil, nil, consts.ErrActivityNotFound
	}

	var updatedOptions *activitypb.ActivityOptions
	updatedActivities := make([]*persistencespb.ActivityInfo, 0, len(activityIDs))

	for _, activityId := range activityIDs {
		ai, activityFound := ms.GetActivityByActivityID(activityId)

		if !activityFound {
			return nil, nil, consts.ErrActivityNotFound
		}
		wf, wfCtx, err := ms.ChasmWorkflowForActivity(ctx, ai.GetScheduledEventId())
		if err != nil {
			return nil, nil, err
		}
		if wf != nil {
			updatedOptions, err = wf.UpdateActivityOptions(wfCtx, ai.GetScheduledEventId(), &workflowservice.UpdateActivityExecutionOptionsRequest{
				Namespace:       updateRequest.GetNamespace(),
				ActivityId:      activityId,
				Identity:        updateRequest.GetIdentity(),
				RequestId:       requestID,
				RestoreOriginal: true,
			})
			if err != nil {
				return nil, nil, err
			}
			updatedActivities = append(updatedActivities, ai)
			continue
		}

		event, err := ms.GetActivityScheduledEvent(ctx, ai.ScheduledEventId)
		if err != nil {
			return nil, nil, err
		}
		attrs, ok := event.Attributes.(*historypb.HistoryEvent_ActivityTaskScheduledEventAttributes)
		if !ok {
			return nil, nil, serviceerror.NewInvalidArgument("ActivityTaskScheduledEvent is invalid")
		}
		if attrs == nil || attrs.ActivityTaskScheduledEventAttributes == nil {
			return nil, nil, serviceerror.NewInvalidArgument("ActivityTaskScheduledEvent is incomplete")
		}

		originalOptions := attrs.ActivityTaskScheduledEventAttributes
		if originalOptions.GetHandoffOptions() != nil {
			return nil, nil, serviceerror.NewInvalidArgument("cannot restore handoff options for a legacy activity")
		}

		activityOptions := &activitypb.ActivityOptions{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: originalOptions.TaskQueue.Name,
			},
			ScheduleToCloseTimeout: originalOptions.ScheduleToCloseTimeout,
			ScheduleToStartTimeout: originalOptions.ScheduleToStartTimeout,
			StartToCloseTimeout:    originalOptions.StartToCloseTimeout,
			HeartbeatTimeout:       originalOptions.HeartbeatTimeout,
			Priority:               originalOptions.Priority,
			RetryPolicy:            originalOptions.RetryPolicy,
		}

		if updatedOptions, err = updateActivityOptions(ms, ai, activityOptions); err != nil {
			return nil, nil, err
		}
		updatedActivities = append(updatedActivities, ai)

	}

	return &historyservice.UpdateActivityOptionsResponse{
		ActivityOptions: updatedOptions,
	}, updatedActivities, nil
}
