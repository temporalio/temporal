package respondworkflowtaskcompleted

import (
	"context"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/metrics"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type workerEventAppender interface {
	PrepareOrderedWorkflowTask(*historyi.WorkflowTaskInfo, *workflowservice.RespondWorkflowTaskCompletedRequest)
	AddWorkflowTaskWorkerEvent(*historypb.HistoryEvent, string) (*historypb.HistoryEvent, error)
	AdoptSpeculativeActivity(int64, *workflowservice.PendingActivityHandoff, time.Time, string, string, *clockspb.VectorClock) error
	SetWorkflowTaskEventTime(*time.Time)
}

type completionStreamPhase int

const (
	completionCommands completionStreamPhase = iota
	completionResults
)

func (handler *workflowTaskCompletedHandler) handleCommandsAndEvents(
	ctx context.Context,
	request *workflowservice.RespondWorkflowTaskCompletedRequest,
	limits historyi.WorkflowTaskCompletionLimits,
	msgs *collection.IndexedTakeList[string, *protocolpb.Message],
	workflowTask *historyi.WorkflowTaskInfo,
) ([]workflowTaskResponseMutation, error) {
	items := request.GetCommandsAndEvents()
	taskStarted := workflowTask.StartedTime
	if err := validateOrderedOffsets(request); err != nil {
		return nil, err
	}
	speculativeActivitySchedules, err := handler.validateCompletionStream(items, request.GetPendingActivities())
	if err != nil {
		return nil, err
	}

	workerState, ok := handler.mutableState.(workerEventAppender)
	if !ok {
		return nil, serviceerror.NewInternal("mutable state cannot append worker events")
	}
	defer workerState.SetWorkflowTaskEventTime(nil)
	workerState.PrepareOrderedWorkflowTask(workflowTask, request)
	eventDriven := request.GetWorkflowHistoryFormat() == enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN
	watermark := workflowTask.StartedEventID
	completionBoundary := 0
	for i, item := range items {
		// Inserting completion before an item the worker applied optimistically
		// would shift its event ID.
		if item.GetEvent() != nil || item.GetCancelActivityScheduledCommandPosition() != 0 ||
			item.GetDeferredCancellation() || item.GetDeferredUpdate() {
			completionBoundary = i + 1
		}
	}
	for _, pending := range request.GetPendingActivities() {
		if position := int(pending.GetScheduledCommandPosition()); position > completionBoundary {
			completionBoundary = position
		}
	}
	// A leading Timer start may already have an event ID in the worker even if
	// it has not fired. After speculative work, metadata may also have an event
	// ID in the worker. Keep these events in place without crossing a command
	// that needs the Workflow Task to complete first.
	for i := completionBoundary; i < len(items) && canPrecedeOrderedCompletion(items[i]); i++ {
		if command := items[i].GetCommand(); command.GetCommandType() == enumspb.COMMAND_TYPE_START_TIMER ||
			(completionBoundary > 0 && i == completionBoundary && isOrderedMetadataCommand(command)) {
			completionBoundary = i + 1
		}
	}
	generatedIDs := make(map[int64]int64, len(items))
	phase := completionCommands
	var mutations []workflowTaskResponseMutation
	var prefixCommandEvents []*historypb.HistoryEvent
	completeTask := func() error {
		workerState.SetWorkflowTaskEventTime(nil)
		event, err := handler.mutableState.AddWorkflowTaskCompletedEvent(workflowTask, request, limits)
		if err != nil {
			return err
		}
		if event == nil {
			return serviceerror.NewInternal("ordered workflow task completion was not recorded")
		}
		handler.completedEvent = event
		handler.workflowTaskCompletedID = event.GetEventId()
		for _, commandEvent := range prefixCommandEvents {
			switch attrs := commandEvent.GetAttributes().(type) {
			case *historypb.HistoryEvent_ActivityTaskScheduledEventAttributes:
				attrs.ActivityTaskScheduledEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_ActivityTaskCancelRequestedEventAttributes:
				attrs.ActivityTaskCancelRequestedEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_TimerStartedEventAttributes:
				attrs.TimerStartedEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_TimerCanceledEventAttributes:
				attrs.TimerCanceledEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_MarkerRecordedEventAttributes:
				attrs.MarkerRecordedEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes:
				attrs.UpsertWorkflowSearchAttributesEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			case *historypb.HistoryEvent_WorkflowPropertiesModifiedEventAttributes:
				attrs.WorkflowPropertiesModifiedEventAttributes.WorkflowTaskCompletedEventId = event.GetEventId()
			}
		}
		return nil
	}

	for i, item := range items {
		if i == completionBoundary {
			if err := completeTask(); err != nil {
				return nil, err
			}
		}
		position := int64(i + 1)
		itemTime := taskStarted.Add(item.GetElapsedSinceTaskDelivery().AsDuration())
		workerState.SetWorkflowTaskEventTime(&itemTime)
		command := item.GetCommand()
		_, activityRunsSpeculatively := speculativeActivitySchedules[position]
		cancelPosition := item.GetCancelActivityScheduledCommandPosition()
		if item.GetDeferredUpdate() &&
			(command.GetCommandType() != enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE ||
				command.GetProtocolMessageCommandAttributes() == nil || item.GetDeferredCancellation() || cancelPosition != 0) {
			return nil, serviceerror.NewInvalidArgument("invalid deferred update response")
		}
		if item.GetDeferredCancellation() {
			switch command.GetCommandType() {
			case enumspb.COMMAND_TYPE_CANCEL_TIMER:
				if command.GetCancelTimerCommandAttributes() == nil || cancelPosition != 0 {
					return nil, serviceerror.NewInvalidArgument("invalid deferred timer cancellation")
				}
			case enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK:
				scheduledID := command.GetRequestCancelActivityTaskCommandAttributes().GetScheduledEventId()
				if cancelPosition != 0 || scheduledID <= 0 || scheduledID >= workflowTask.StartedEventID {
					return nil, serviceerror.NewInvalidArgument("deferred activity cancellation must target an earlier task")
				}
			default:
				return nil, serviceerror.NewInvalidArgument("only timer and activity cancellations may be deferred")
			}
		}
		if cancelPosition != 0 {
			attrs := command.GetRequestCancelActivityTaskCommandAttributes()
			scheduledID, generated := generatedIDs[cancelPosition]
			_, speculative := speculativeActivitySchedules[cancelPosition]
			if command.GetCommandType() != enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK ||
				attrs == nil || attrs.GetScheduledEventId() != 0 || !generated || !speculative {
				return nil, serviceerror.NewInvalidArgument("activity cancellation must reference a preceding speculative activity schedule position instead of a history event ID")
			}
			command = proto.CloneOf(command)
			command.GetRequestCancelActivityTaskCommandAttributes().ScheduledEventId = scheduledID
			activityRunsSpeculatively = true
		}
		if command != nil {
			if i < completionBoundary && !canPrecedeOrderedCompletion(item) {
				return nil, serviceerror.NewInvalidArgument("unsupported command before ordered workflow task completion")
			}
			// A speculative result can wake workflow code again without a new server
			// Workflow Task. The same completed task owns every command block in
			// this replay log until an explicit task lifecycle event appears.
			phase = completionCommands
			response, err := handler.handleCommand(ctx, command, msgs, commandExecution{
				speculativeActivity: activityRunsSpeculatively,
				deferredUpdate:      item.GetDeferredUpdate(),
			})
			if err != nil || handler.stopProcessing {
				return nil, err
			}
			if response != nil {
				if response.historyEvent != nil {
					if item.GetDeferredCancellation() && command.GetCommandType() == enumspb.COMMAND_TYPE_CANCEL_TIMER &&
						response.historyEvent.GetTimerCanceledEventAttributes().GetStartedEventId() >= workflowTask.StartedEventID {
						return nil, serviceerror.NewInvalidArgument("deferred timer cancellation must target an earlier task")
					}
					if eventDriven {
						response.historyEvent.LastProcessedEventId = watermark
					}
					generatedIDs[position] = response.historyEvent.GetEventId()
					if i < completionBoundary {
						prefixCommandEvents = append(prefixCommandEvents, response.historyEvent)
					}
				}
				if response.workflowTaskResponseMutation != nil {
					mutations = append(mutations, response.workflowTaskResponseMutation)
				}
			}
			continue
		}

		input := item.GetEvent()
		if input == nil || input.GetEventId() != position {
			return nil, serviceerror.NewInvalidArgument("worker event ID must equal its one-based output position")
		}
		var recorded *historypb.HistoryEvent
		var err error
		switch input.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
			enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
			enumspb.EVENT_TYPE_TIMER_FIRED:
			resolved := proto.Clone(input).(*historypb.HistoryEvent)
			if err = resolveWorkerEventReferences(resolved, generatedIDs); err != nil {
				return nil, err
			}
			if attrs := resolved.GetActivityTaskCompletedEventAttributes(); attrs != nil {
				if err := handler.sizeLimitChecker.checkIfPayloadSizeExceedsLimit(
					metrics.EventTypeTag(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED.String()),
					attrs.GetResult().Size(),
					"ActivityTaskCompletedEventAttributes.Result exceeds size limit.",
				); err != nil {
					return nil, serviceerror.NewInvalidArgument(err.Error())
				}
			}
			recorded, err = workerState.AddWorkflowTaskWorkerEvent(resolved, handler.identity)
			phase = completionResults

		default:
			return nil, serviceerror.NewInvalidArgument("unsupported event in commands_and_events")
		}
		if err != nil {
			return nil, err
		}
		if recorded != nil {
			if eventDriven {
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
			generatedIDs[position] = recorded.GetEventId()
		}
	}
	if handler.completedEvent == nil {
		if err := completeTask(); err != nil {
			return nil, err
		}
	}
	if phase == completionResults {
		handler.hasBufferedEventsOrMessages = true
	}
	pendingActivities := request.GetPendingActivities()
	if !handler.mutableState.IsWorkflowExecutionRunning() {
		// Keep the speculative history, but do not hand off unfinished work to a closed run.
		pendingActivities = nil
	}
	seenPending := make(map[int64]struct{}, len(pendingActivities))
	for _, pending := range pendingActivities {
		position := pending.GetScheduledCommandPosition()
		if _, duplicate := seenPending[position]; duplicate {
			return nil, serviceerror.NewInvalidArgument("duplicate pending speculative activity")
		}
		seenPending[position] = struct{}{}
		id, ok := generatedIDs[position]
		if !ok || id == 0 {
			return nil, serviceerror.NewInvalidArgument("pending speculative activity must reference a scheduled activity command")
		}
		var startedClock *clockspb.VectorClock
		if pending.GetRunningLocally() {
			var err error
			startedClock, err = handler.shard.NewVectorClock()
			if err != nil {
				return nil, err
			}
		}
		if err := workerState.AdoptSpeculativeActivity(id, pending, taskStarted, handler.identity, handler.workerControlTaskQueue, startedClock); err != nil {
			return nil, err
		}
		if pending.GetRunningLocally() {
			activityInfo, ok := handler.mutableState.GetActivityInfo(id)
			if !ok {
				return nil, serviceerror.NewInternal("adopted activity disappeared")
			}
			attrs := items[position-1].GetCommand().GetScheduleActivityTaskCommandAttributes()
			mutation, err := handler.handlePostCommandEagerExecuteActivity(attrs, activityInfo, true)
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, mutation)
		}
	}

	for _, msg := range msgs.TakeRemaining() {
		if err := handler.handleMessage(ctx, msg); err != nil || handler.stopProcessing {
			return nil, err
		}
	}
	eagerMutations, err := handler.handleEagerActivityCandidates(ctx)
	if err != nil || handler.stopProcessing {
		return nil, err
	}
	mutations = append(mutations, eagerMutations...)
	if err := handler.flushWorkerCommandsTasks(); err != nil {
		return nil, err
	}
	return mutations, nil
}

func canPrecedeOrderedCompletion(item *workflowservice.WorkflowTaskCommandOrEvent) bool {
	switch item.GetCommand().GetCommandType() {
	case enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, enumspb.COMMAND_TYPE_START_TIMER:
		return true
	case enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK:
		return item.GetCancelActivityScheduledCommandPosition() != 0 || item.GetDeferredCancellation()
	case enumspb.COMMAND_TYPE_CANCEL_TIMER:
		return item.GetDeferredCancellation()
	case enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE:
		return item.GetDeferredUpdate()
	default:
		return isOrderedMetadataCommand(item.GetCommand())
	}
}

func isOrderedMetadataCommand(command *commandpb.Command) bool {
	switch command.GetCommandType() {
	case enumspb.COMMAND_TYPE_RECORD_MARKER:
		switch command.GetRecordMarkerCommandAttributes().GetMarkerName() {
		case "core_patch", "core_local_activity":
			return true
		default:
			return false
		}
	case enumspb.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, enumspb.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES:
		return true
	default:
		return false
	}
}

func validateOrderedOffsets(request *workflowservice.RespondWorkflowTaskCompletedRequest) error {
	elapsed := request.GetElapsedSinceTaskDeliveryAtSend()
	if elapsed == nil || elapsed.CheckValid() != nil || elapsed.AsDuration() < 0 {
		return serviceerror.NewInvalidArgument("invalid elapsed time at send")
	}
	validObserved := func(offset *durationpb.Duration) bool {
		return offset != nil && offset.CheckValid() == nil &&
			offset.AsDuration() >= 0 && offset.AsDuration() <= elapsed.AsDuration()
	}
	var previous, visible time.Duration
	for _, item := range request.GetCommandsAndEvents() {
		if !validObserved(item.GetElapsedSinceTaskDelivery()) {
			return serviceerror.NewInvalidArgument("invalid ordered item elapsed offset")
		}
		offset := item.GetElapsedSinceTaskDelivery().AsDuration()
		if offset < previous {
			return serviceerror.NewInvalidArgument("ordered item offsets must be nondecreasing")
		}
		previous = offset
		if item.GetCommand() != nil && offset != visible {
			return serviceerror.NewInvalidArgument("command offset must equal its activation time")
		}
		if event := item.GetEvent(); event != nil {
			switch event.GetEventType() {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
				enumspb.EVENT_TYPE_TIMER_FIRED:
				visible = offset
			}
		}
	}
	for _, pending := range request.GetPendingActivities() {
		for _, offset := range []*durationpb.Duration{
			pending.GetLastAttemptCompleteOffset(), pending.GetLastHeartbeatUpdateOffset(), pending.GetStartedOffset(),
		} {
			if offset != nil && !validObserved(offset) {
				return serviceerror.NewInvalidArgument("invalid pending activity observed offset")
			}
		}
		if offset := pending.GetNextAttemptScheduleOffset(); offset != nil &&
			(offset.CheckValid() != nil || offset.AsDuration() < 0) {
			return serviceerror.NewInvalidArgument("invalid pending activity retry offset")
		}
	}
	return nil
}

// validateCompletionStream returns the positions of Activity schedules executed speculatively.
// A later command can reuse the ID of an Activity that has already completed.
func (handler *workflowTaskCompletedHandler) validateCompletionStream(
	items []*workflowservice.WorkflowTaskCommandOrEvent,
	pending []*workflowservice.PendingActivityHandoff,
) (map[int64]struct{}, error) {
	isActivitySchedule := func(position int64) bool {
		return position > 0 && position <= int64(len(items)) &&
			items[position-1].GetCommand().GetScheduleActivityTaskCommandAttributes() != nil
	}
	speculativeActivitySchedules := make(map[int64]struct{})
	startedPositions := make(map[int64]struct{})
	completedStarts := make(map[int64]struct{})
	for _, activity := range pending {
		position := activity.GetScheduledCommandPosition()
		if !isActivitySchedule(position) {
			return nil, serviceerror.NewInvalidArgument("pending speculative activity must reference a scheduled activity command")
		}
		speculativeActivitySchedules[position] = struct{}{}
	}
	var commands []*commandpb.Command
	for _, item := range items {
		if command := item.GetCommand(); command != nil {
			commands = append(commands, command)
			continue
		}
		if err := handler.attrValidator.ValidateCommandSequence(commands); err != nil {
			return nil, err
		}
		commands = nil
		if event := item.GetEvent(); event != nil {
			if event.GetActivityTaskStartedEventAttributes() != nil {
				startedPositions[event.GetEventId()] = struct{}{}
			}
			var scheduled, started int64
			switch {
			case event.GetActivityTaskCompletedEventAttributes() != nil:
				attrs := event.GetActivityTaskCompletedEventAttributes()
				scheduled, started = attrs.GetScheduledEventId(), attrs.GetStartedEventId()
			case event.GetActivityTaskFailedEventAttributes() != nil:
				attrs := event.GetActivityTaskFailedEventAttributes()
				scheduled, started = attrs.GetScheduledEventId(), attrs.GetStartedEventId()
			case event.GetActivityTaskTimedOutEventAttributes() != nil:
				attrs := event.GetActivityTaskTimedOutEventAttributes()
				scheduled, started = attrs.GetScheduledEventId(), attrs.GetStartedEventId()
			case event.GetActivityTaskCanceledEventAttributes() != nil:
				attrs := event.GetActivityTaskCanceledEventAttributes()
				scheduled, started = attrs.GetScheduledEventId(), attrs.GetStartedEventId()
			}
			if started != 0 {
				completedStarts[started] = struct{}{}
				if isActivitySchedule(scheduled) {
					speculativeActivitySchedules[scheduled] = struct{}{}
				}
			}
		}
	}
	for position := range startedPositions {
		if _, completed := completedStarts[position]; !completed {
			return nil, serviceerror.NewInvalidArgument("unfinished speculative activity start must be reported in pending_activities without a history event")
		}
	}
	return speculativeActivitySchedules, handler.attrValidator.ValidateCommandSequence(commands)
}

func resolveWorkerEventReferences(event *historypb.HistoryEvent, generatedIDs map[int64]int64) error {
	resolve := func(localID int64) (int64, error) {
		id, ok := generatedIDs[localID]
		if !ok {
			return 0, serviceerror.NewInvalidArgument("worker event references an output without a history event")
		}
		return id, nil
	}
	resolveActivity := func(scheduled, started *int64) error {
		scheduledID, err := resolve(*scheduled)
		if err != nil {
			return err
		}
		startedID, err := resolve(*started)
		if err != nil {
			return err
		}
		*scheduled, *started = scheduledID, startedID
		return nil
	}
	switch event.GetEventType() {
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
		attrs := event.GetActivityTaskStartedEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("activity started event has no attributes")
		}
		id, err := resolve(attrs.GetScheduledEventId())
		if err != nil {
			return err
		}
		attrs.ScheduledEventId = id
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		attrs := event.GetActivityTaskCompletedEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("activity completed event has no attributes")
		}
		return resolveActivity(&attrs.ScheduledEventId, &attrs.StartedEventId)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		attrs := event.GetActivityTaskFailedEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("activity failed event has no attributes")
		}
		return resolveActivity(&attrs.ScheduledEventId, &attrs.StartedEventId)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
		attrs := event.GetActivityTaskTimedOutEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("activity timed out event has no attributes")
		}
		return resolveActivity(&attrs.ScheduledEventId, &attrs.StartedEventId)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
		attrs := event.GetActivityTaskCanceledEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("activity canceled event has no attributes")
		}
		if err := resolveActivity(&attrs.ScheduledEventId, &attrs.StartedEventId); err != nil {
			return err
		}
		cancelRequestedID, err := resolve(attrs.GetLatestCancelRequestedEventId())
		if err != nil {
			return err
		}
		attrs.LatestCancelRequestedEventId = cancelRequestedID
	case enumspb.EVENT_TYPE_TIMER_FIRED:
		attrs := event.GetTimerFiredEventAttributes()
		if attrs == nil {
			return serviceerror.NewInvalidArgument("timer fired event has no attributes")
		}
		id, err := resolve(attrs.GetStartedEventId())
		if err != nil {
			return err
		}
		attrs.StartedEventId = id
	}
	return nil
}
