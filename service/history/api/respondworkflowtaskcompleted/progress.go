package respondworkflowtaskcompleted

import (
	"context"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type progressMutableState interface {
	SetWorkflowTaskEventTime(*time.Time)
	FlushBufferedEvents()
	AddWorkflowTaskWorkerEvent(*historypb.HistoryEvent, string) (*historypb.HistoryEvent, error)
	AdoptSpeculativeActivity(int64, *workflowservice.PendingActivityHandoff, time.Time, string, string, *clockspb.VectorClock) error
}

// CommitWorkflowProgress records an activity result and the commands it caused without a Workflow Task.
func (handler *WorkflowTaskCompletedHandler) CommitWorkflowProgress(
	ctx context.Context,
	req *historyservice.CommitWorkflowProgressRequest,
) (*historyservice.CommitWorkflowProgressResponse, error) {
	request := req.GetCommitRequest()
	if request == nil || request.GetActivityOutcome() == nil || request.GetExpectedNextEventId() <= 0 ||
		request.GetTimeAnchorEventId() <= 0 || len(request.GetItems()) > 1024 || proto.Size(request) > 4<<20 {
		return nil, serviceerror.NewInvalidArgument("invalid workflow progress request")
	}
	if err := validateProgressOffsets(request); err != nil {
		return nil, err
	}
	token, err := handler.tokenSerializer.Deserialize(request.GetActivityTaskToken())
	if err != nil {
		return nil, consts.ErrDeserializingToken
	}
	namespaceEntry, err := api.GetActiveNamespace(handler.shardContext, namespace.ID(req.GetNamespaceId()), token.WorkflowId)
	if err != nil {
		return nil, err
	}
	if request.GetNamespace() != namespaceEntry.Name().String() || token.GetNamespaceId() != req.GetNamespaceId() ||
		token.GetScheduledEventId() <= 0 || len(token.GetComponentRef()) > 0 {
		return nil, serviceerror.NewInvalidArgument("workflow progress activity token does not match request")
	}
	if handler.config.EnableWorkflowProgressCommit == nil || !handler.config.EnableWorkflowProgressCommit(namespaceEntry.Name().String()) {
		return nil, serviceerror.NewFailedPrecondition("workflow progress commits are disabled for this namespace")
	}
	if err := api.SetActivityTaskRunID(ctx, token, handler.workflowConsistencyChecker); err != nil {
		return nil, err
	}

	var effects effect.Buffer
	var mutations []workflowTaskResponseMutation
	response := &historyservice.CommitWorkflowProgressResponse{}
	err = api.GetAndUpdateWorkflowWithNew(
		ctx,
		token.Clock,
		definition.NewWorkflowKey(token.NamespaceId, token.WorkflowId, token.RunId),
		func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			ms := lease.GetMutableState()
			if !ms.IsWorkflowExecutionRunning() {
				return nil, consts.ErrWorkflowCompleted
			}
			if ms.GetExecutionInfo().GetWorkflowHistoryFormat() != enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN {
				return nil, serviceerror.NewInvalidArgument("workflow progress requires event-driven history")
			}
			deployment := ms.GetEffectiveDeployment()
			options := request.GetDeploymentOptions()
			behavior := ms.GetEffectiveVersioningBehavior()
			if behavior != enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED ||
				ms.GetAssignedBuildId() != "" || ms.GetMostRecentWorkerVersionStamp().GetUseVersioning() ||
				progressWorkerUsesVersioning(options, request.GetWorkerVersionStamp()) {
				if behavior != enumspb.VERSIONING_BEHAVIOR_PINNED ||
					options.GetWorkerVersioningMode() != enumspb.WORKER_VERSIONING_MODE_VERSIONED ||
					deployment == nil || deployment.GetSeriesName() != options.GetDeploymentName() ||
					deployment.GetBuildId() != options.GetBuildId() {
					return nil, serviceerror.NewInvalidArgument("workflow progress worker is outside the pinned deployment")
				}
			}
			if ms.GetNextEventID() != request.GetExpectedNextEventId() || ms.HasPendingWorkflowTask() || ms.HasBufferedEvents() ||
				lease.GetContext().UpdateRegistry(ctx).HasOutgoingMessages(false) {
				return nil, serviceerror.NewAborted("workflow history advanced before progress commit")
			}
			info := ms.GetExecutionInfo()
			anchor := info.GetWorkflowProgressTimeAnchor().AsTime()
			if info.GetLastCompletedWorkflowTaskStartedEventId() != request.GetTimeAnchorEventId() || anchor.IsZero() {
				return nil, serviceerror.NewAborted("workflow progress time anchor changed")
			}
			ai, ok := ms.GetActivityInfo(token.GetScheduledEventId())
			if !ok || api.IsActivityTaskNotFoundForToken(token, ai, nil) {
				return nil, consts.ErrActivityTaskNotFound
			}
			workerState, ok := ms.(progressMutableState)
			if !ok {
				return nil, serviceerror.NewInternal("mutable state cannot append workflow progress")
			}
			defer workerState.SetWorkflowTaskEventTime(nil)
			resultTime := anchor.Add(request.GetActivityCompletedOffset().AsDuration())
			workerState.SetWorkflowTaskEventTime(&resultTime)
			completed, err := ms.AddActivityTaskCompletedEvent(token.GetScheduledEventId(), ai.StartedEventId,
				&workflowservice.RespondActivityTaskCompletedRequest{
					Result: request.GetCompletedResult(), Identity: request.GetIdentity(), WorkerVersion: request.GetWorkerVersionStamp(),
				})
			if err != nil {
				return nil, err
			}
			completed.WorkflowProgressMetadata = request.GetSdkMetadata()
			// Activity completion is normally buffered until a new Workflow Task. A
			// progress batch must record it before the commands it produced.
			workerState.FlushBufferedEvents()
			watermark := completed.GetEventId()
			generatedIDs := make(map[int64]int64, len(request.GetItems()))
			pendingPositions := make(map[int64]struct{}, len(request.GetPendingActivities()))
			for _, pending := range request.GetPendingActivities() {
				position := pending.GetScheduledCommandPosition()
				if position <= 0 || position > int64(len(request.GetItems())) {
					return nil, serviceerror.NewInvalidArgument("pending activity references an invalid command position")
				}
				if _, duplicate := pendingPositions[position]; duplicate {
					return nil, serviceerror.NewInvalidArgument("duplicate pending activity handoff")
				}
				pendingPositions[position] = struct{}{}
				command := request.GetItems()[position-1].GetCommand()
				if command == nil || command.GetCommandType() != enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK {
					return nil, serviceerror.NewInvalidArgument("pending activity must reference a schedule command")
				}
			}
			checker := newWorkflowSizeChecker(workflowSizeLimits{
				blobSizeLimitWarn:         handler.config.BlobSizeLimitWarn(namespaceEntry.Name().String()),
				blobSizeLimitError:        handler.config.BlobSizeLimitError(namespaceEntry.Name().String()),
				numPendingActivitiesLimit: handler.config.NumPendingActivitiesLimit(namespaceEntry.Name().String()),
			}, ms, handler.searchAttributesValidator, handler.metricsHandler, handler.throttledLogger)
			commandHandler := newWorkflowTaskCompletedHandler(
				request.GetIdentity(), "", 0, deployment, ms, lease.GetContext().UpdateRegistry(ctx), &effects,
				handler.commandAttrValidator, checker, handler.logger, handler.namespaceRegistry,
				handler.metricsHandler, handler.config, handler.shardContext,
				handler.searchAttributesMapperProvider, false, handler.commandHandlerRegistry,
				handler.chasmWorkflowRegistry, handler.matchingClient, handler.versionCache,
			)
			stream := make([]*workflowservice.WorkflowTaskCommandOrEvent, 0, len(request.GetItems()))
			for _, item := range request.GetItems() {
				switch value := item.GetValue().(type) {
				case *workflowservice.WorkflowProgressItem_Command:
					stream = append(stream, &workflowservice.WorkflowTaskCommandOrEvent{Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: value.Command}})
				case *workflowservice.WorkflowProgressItem_Event:
					stream = append(stream, &workflowservice.WorkflowTaskCommandOrEvent{Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: value.Event}})
				default:
					return nil, serviceerror.NewInvalidArgument("empty workflow progress item")
				}
			}
			speculativeSchedules, err := commandHandler.validateCompletionStream(stream, request.GetPendingActivities())
			if err != nil {
				return nil, err
			}
			for i, item := range request.GetItems() {
				position := int64(i + 1)
				itemTime := anchor.Add(item.GetElapsedSinceAnchor().AsDuration())
				workerState.SetWorkflowTaskEventTime(&itemTime)
				if command := item.GetCommand(); command != nil {
					if !progressCommandAllowed(command) {
						return nil, serviceerror.NewInvalidArgument("command is unsupported in workflow progress")
					}
					_, speculativeActivity := speculativeSchedules[position]
					result, err := commandHandler.handleCommand(ctx, command, nil, commandExecution{
						speculativeActivity: speculativeActivity,
					})
					if err != nil {
						return nil, err
					}
					if commandHandler.stopProcessing || result == nil || result.historyEvent == nil {
						return nil, serviceerror.NewInvalidArgument("command could not be applied to workflow progress")
					}
					if commandHandler.newMutableState != nil {
						return nil, serviceerror.NewInvalidArgument("workflow progress cannot start a new run")
					}
					result.historyEvent.LastProcessedEventId = watermark
					generatedIDs[position] = result.historyEvent.GetEventId()
					if result.workflowTaskResponseMutation != nil {
						mutations = append(mutations, result.workflowTaskResponseMutation)
					}
					continue
				}
				input := item.GetEvent()
				if input == nil || input.GetEventId() != position {
					return nil, serviceerror.NewInvalidArgument("invalid local result position")
				}
				resolved := proto.Clone(input).(*historypb.HistoryEvent)
				if err := resolveWorkerEventReferences(resolved, generatedIDs); err != nil {
					return nil, err
				}
				if attrs := resolved.GetActivityTaskCompletedEventAttributes(); attrs != nil {
					if err := checker.checkIfPayloadSizeExceedsLimit(
						metrics.EventTypeTag(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED.String()),
						attrs.GetResult().Size(), "ActivityTaskCompletedEventAttributes.Result exceeds size limit.",
					); err != nil {
						return nil, serviceerror.NewInvalidArgument(err.Error())
					}
				}
				recorded, err := workerState.AddWorkflowTaskWorkerEvent(resolved, request.GetIdentity())
				if err != nil {
					return nil, err
				}
				generatedIDs[position] = recorded.GetEventId()
				switch recorded.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
					enumspb.EVENT_TYPE_TIMER_FIRED:
					recorded.WorkflowProgressMetadata = item.GetSdkMetadata()
					watermark = recorded.GetEventId()
				}
			}
			for _, pending := range request.GetPendingActivities() {
				id := generatedIDs[pending.GetScheduledCommandPosition()]
				if id == 0 {
					return nil, serviceerror.NewInvalidArgument("pending activity schedule did not create a history event")
				}
				var startedClock *clockspb.VectorClock
				if pending.GetRunningLocally() {
					startedClock, err = handler.shardContext.NewVectorClock()
					if err != nil {
						return nil, err
					}
				}
				if err := workerState.AdoptSpeculativeActivity(id, pending, anchor, request.GetIdentity(), "", startedClock); err != nil {
					return nil, err
				}
				if pending.GetRunningLocally() {
					activityInfo, _ := ms.GetActivityInfo(id)
					attr := request.GetItems()[pending.GetScheduledCommandPosition()-1].GetCommand().GetScheduleActivityTaskCommandAttributes()
					mutation, err := commandHandler.handlePostCommandEagerExecuteActivity(attr, activityInfo, true)
					if err != nil {
						return nil, err
					}
					mutations = append(mutations, mutation)
				}
			}
			eagerMutations, err := commandHandler.handleEagerActivityCandidates(ctx)
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, eagerMutations...)
			if err := commandHandler.flushWorkerCommandsTasks(); err != nil {
				return nil, err
			}
			return &api.UpdateWorkflowAction{AbortUpdates: !ms.IsWorkflowExecutionRunning()}, nil
		}, nil, handler.shardContext, handler.workflowConsistencyChecker,
	)
	if err != nil {
		effects.Cancel(ctx)
		return nil, err
	}
	effects.Apply(ctx)
	taskResponse := &historyservice.RespondWorkflowTaskCompletedResponse{}
	for _, mutation := range mutations {
		if err := mutation(taskResponse); err != nil {
			return nil, err
		}
	}
	response.ActivityTasks = taskResponse.GetActivityTasks()
	return response, nil
}

func progressWorkerUsesVersioning(options *deploymentpb.WorkerDeploymentOptions, stamp *commonpb.WorkerVersionStamp) bool {
	return options.GetWorkerVersioningMode() == enumspb.WORKER_VERSIONING_MODE_VERSIONED || stamp.GetUseVersioning()
}

func progressCommandAllowed(command *commandpb.Command) bool {
	switch command.GetCommandType() {
	case enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		enumspb.COMMAND_TYPE_START_TIMER,
		enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
		enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION:
		return true
	default:
		return false
	}
}

func validateProgressOffsets(request *workflowservice.CommitWorkflowProgressRequest) error {
	elapsed := request.GetElapsedSinceAnchorAtSend()
	completed := request.GetActivityCompletedOffset()
	valid := func(offset *durationpb.Duration) bool {
		return offset != nil && offset.CheckValid() == nil && offset.AsDuration() >= 0 &&
			elapsed != nil && elapsed.CheckValid() == nil && offset.AsDuration() <= elapsed.AsDuration()
	}
	if !valid(completed) {
		return serviceerror.NewInvalidArgument("invalid initiating activity completion offset")
	}
	previous := completed.AsDuration()
	visible := previous
	for _, item := range request.GetItems() {
		if !valid(item.GetElapsedSinceAnchor()) {
			return serviceerror.NewInvalidArgument("invalid workflow progress item offset")
		}
		offset := item.GetElapsedSinceAnchor().AsDuration()
		if offset < previous || item.GetCommand() != nil && offset != visible {
			return serviceerror.NewInvalidArgument("workflow progress offsets must follow activation order")
		}
		previous = offset
		if item.GetEvent() != nil {
			switch item.GetEvent().GetEventType() {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_TIMER_FIRED:
				visible = offset
			}
		}
	}
	for _, pending := range request.GetPendingActivities() {
		position := pending.GetScheduledCommandPosition()
		if position <= 0 || position > int64(len(request.GetItems())) {
			return serviceerror.NewInvalidArgument("pending activity references an invalid command position")
		}
		schedule := request.GetItems()[position-1]
		if schedule.GetCommand().GetCommandType() != enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK {
			return serviceerror.NewInvalidArgument("pending activity must reference a schedule command")
		}
		scheduledAt := schedule.GetElapsedSinceAnchor().AsDuration()
		for _, offset := range []*durationpb.Duration{
			pending.GetStartedOffset(), pending.GetLastAttemptCompleteOffset(),
			pending.GetLastHeartbeatUpdateOffset(),
		} {
			if offset != nil && (!valid(offset) || offset.AsDuration() < scheduledAt) {
				return serviceerror.NewInvalidArgument("pending activity offset is outside the progress batch")
			}
		}
		if next := pending.GetNextAttemptScheduleOffset(); next != nil {
			if err := next.CheckValid(); err != nil || next.AsDuration() < scheduledAt ||
				pending.GetLastAttemptCompleteOffset() != nil && next.AsDuration() < pending.GetLastAttemptCompleteOffset().AsDuration() {
				return serviceerror.NewInvalidArgument("pending activity next attempt precedes its previous attempt")
			}
		}
	}
	return nil
}
