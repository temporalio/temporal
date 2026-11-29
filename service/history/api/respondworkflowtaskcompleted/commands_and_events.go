package respondworkflowtaskcompleted

import (
	"context"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/metrics"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/proto"
)

type workerEventAppender interface {
	AddWorkflowTaskWorkerEvent(*historypb.HistoryEvent, string) (*historypb.HistoryEvent, error)
	AdoptPendingLocalActivity(int64, *workflowservice.PendingLocalActivity, string) error
}

type completionStreamPhase int

const (
	completionCommands completionStreamPhase = iota
	completionResults
	completionTaskScheduled
	completionTaskStarted
)

func (handler *workflowTaskCompletedHandler) handleCommandsAndEvents(
	ctx context.Context,
	request *workflowservice.RespondWorkflowTaskCompletedRequest,
	limits historyi.WorkflowTaskCompletionLimits,
	msgs *collection.IndexedTakeList[string, *protocolpb.Message],
) ([]workflowTaskResponseMutation, error) {
	items := request.GetCommandsAndEvents()
	if err := handler.validateCompletionStream(items, request.GetPendingLocalActivities()); err != nil {
		return nil, err
	}

	workerState, ok := handler.mutableState.(workerEventAppender)
	if !ok {
		return nil, serviceerror.NewInternal("mutable state cannot append worker events")
	}
	generatedIDs := make(map[int64]int64, len(items))
	phase := completionCommands
	var pendingTask *historyi.WorkflowTaskInfo
	var mutations []workflowTaskResponseMutation

	for i, item := range items {
		position := int64(i + 1)
		if command := item.GetCommand(); command != nil {
			if phase == completionTaskScheduled || phase == completionTaskStarted {
				return nil, serviceerror.NewInvalidArgument("command requires a completed workflow task")
			}
			// A local result can wake workflow code again without a new server
			// Workflow Task. The same completed task owns every command block in
			// this replay log until an explicit task lifecycle event appears.
			phase = completionCommands
			response, err := handler.handleCommand(ctx, command, msgs)
			if err != nil || handler.stopProcessing {
				return nil, err
			}
			if response != nil {
				if response.historyEvent != nil {
					generatedIDs[position] = response.historyEvent.GetEventId()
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
			enumspb.EVENT_TYPE_TIMER_FIRED:
			if phase != completionCommands && phase != completionResults {
				return nil, serviceerror.NewInvalidArgument("worker result requires a completed workflow task")
			}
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

		case enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:
			if phase != completionCommands && phase != completionResults {
				return nil, serviceerror.NewInvalidArgument("workflow task is already pending")
			}
			pendingTask, err = handler.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
			if err == nil {
				generatedIDs[position] = pendingTask.ScheduledEventID
				phase = completionTaskScheduled
			}

		case enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:
			if phase != completionTaskScheduled {
				return nil, serviceerror.NewInvalidArgument("workflow task start requires a scheduled task")
			}
			attrs := input.GetWorkflowTaskStartedEventAttributes()
			if attrs == nil {
				return nil, serviceerror.NewInvalidArgument("workflow task start has no attributes")
			}
			if attrs.GetScheduledEventId() != 0 {
				scheduledID, ok := generatedIDs[attrs.GetScheduledEventId()]
				if !ok || scheduledID != pendingTask.ScheduledEventID {
					return nil, serviceerror.NewInvalidArgument("workflow task start references a different scheduled task")
				}
			}
			requestID := attrs.GetRequestId()
			if requestID == "" {
				requestID = uuid.NewString()
			}
			queue := pendingTask.TaskQueue
			recorded, pendingTask, err = handler.mutableState.AddWorkflowTaskStartedEvent(
				pendingTask.ScheduledEventID, requestID, queue, handler.identity,
				request.GetWorkerVersionStamp(), nil, handler.updateRegistry, true,
				nil, 0, handler.workerControlTaskQueue,
			)
			if err == nil {
				phase = completionTaskStarted
			}

		case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
			if phase != completionTaskStarted {
				return nil, serviceerror.NewInvalidArgument("workflow task completion requires a started task")
			}
			if attrs := input.GetWorkflowTaskCompletedEventAttributes(); attrs != nil {
				if attrs.GetScheduledEventId() != 0 {
					scheduledID, ok := generatedIDs[attrs.GetScheduledEventId()]
					if !ok || scheduledID != pendingTask.ScheduledEventID {
						return nil, serviceerror.NewInvalidArgument("workflow task completion references a different scheduled task")
					}
				}
				if attrs.GetStartedEventId() != 0 {
					startedID, ok := generatedIDs[attrs.GetStartedEventId()]
					if !ok || startedID != pendingTask.StartedEventID {
						return nil, serviceerror.NewInvalidArgument("workflow task completion references a different started task")
					}
				}
			}
			// The outer RPC metadata belongs to the polled task. Each locally
			// completed task has its own optional SDK and metering metadata.
			localCompletion := *request
			localCompletion.Commands = nil
			localCompletion.CommandsAndEvents = nil
			localCompletion.Messages = nil
			localCompletion.QueryResults = nil
			localCompletion.SdkMetadata = input.GetWorkflowTaskCompletedEventAttributes().GetSdkMetadata()
			localCompletion.MeteringMetadata = input.GetWorkflowTaskCompletedEventAttributes().GetMeteringMetadata()
			recorded, err = handler.mutableState.AddWorkflowTaskCompletedEvent(pendingTask, &localCompletion, limits)
			if err == nil && recorded == nil {
				return nil, serviceerror.NewInternal("local workflow task completion was not recorded")
			}
			if err == nil {
				handler.workflowTaskCompletedID = recorded.GetEventId()
				pendingTask = nil
				phase = completionCommands
			}

		default:
			return nil, serviceerror.NewInvalidArgument("unsupported event in commands_and_events")
		}
		if err != nil {
			return nil, err
		}
		if recorded != nil {
			generatedIDs[position] = recorded.GetEventId()
		}
	}
	if phase == completionTaskScheduled || phase == completionTaskStarted {
		return nil, serviceerror.NewInvalidArgument("local workflow task is incomplete")
	}
	if phase == completionResults {
		handler.hasBufferedEventsOrMessages = true
	}
	seenPending := make(map[int64]struct{}, len(request.GetPendingLocalActivities()))
	for _, pending := range request.GetPendingLocalActivities() {
		position := pending.GetScheduledCommandPosition()
		if _, duplicate := seenPending[position]; duplicate {
			return nil, serviceerror.NewInvalidArgument("duplicate pending local activity")
		}
		seenPending[position] = struct{}{}
		id, ok := generatedIDs[position]
		if !ok || id == 0 {
			return nil, serviceerror.NewInvalidArgument("pending local activity must reference a scheduled activity command")
		}
		if err := workerState.AdoptPendingLocalActivity(id, pending, handler.identity); err != nil {
			return nil, err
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

func (handler *workflowTaskCompletedHandler) validateCompletionStream(items []*workflowservice.WorkflowTaskCommandOrEvent, pending []*workflowservice.PendingLocalActivity) error {
	generatedActivityIDs := make(map[int64]string)
	startedPositions := make(map[int64]struct{})
	completedStarts := make(map[int64]struct{})
	for i, item := range items {
		if command := item.GetCommand(); command != nil {
			if attrs := command.GetScheduleActivityTaskCommandAttributes(); attrs != nil {
				generatedActivityIDs[int64(i+1)] = attrs.GetActivityId()
			}
		}
	}
	handler.localActivityIDs = make(map[string]struct{})
	for _, activity := range pending {
		id, ok := generatedActivityIDs[activity.GetScheduledCommandPosition()]
		if !ok {
			return serviceerror.NewInvalidArgument("pending local activity must reference a scheduled activity command")
		}
		handler.localActivityIDs[id] = struct{}{}
	}
	var commands []*commandpb.Command
	for _, item := range items {
		if command := item.GetCommand(); command != nil {
			commands = append(commands, command)
			continue
		}
		if err := handler.attrValidator.ValidateCommandSequence(commands); err != nil {
			return err
		}
		commands = nil
		if event := item.GetEvent(); event != nil {
			if event.GetActivityTaskStartedEventAttributes() != nil {
				startedPositions[event.GetEventId()] = struct{}{}
			}
			if attrs := event.GetActivityTaskCompletedEventAttributes(); attrs != nil {
				completedStarts[attrs.GetStartedEventId()] = struct{}{}
				if id, ok := generatedActivityIDs[attrs.GetScheduledEventId()]; ok {
					handler.localActivityIDs[id] = struct{}{}
				}
			}
		}
	}
	for position := range startedPositions {
		if _, completed := completedStarts[position]; !completed {
			return serviceerror.NewInvalidArgument("unfinished local activity start must be reported in pending_local_activities without a history event")
		}
	}
	return handler.attrValidator.ValidateCommandSequence(commands)
}

func resolveWorkerEventReferences(event *historypb.HistoryEvent, generatedIDs map[int64]int64) error {
	resolve := func(localID int64) (int64, error) {
		id, ok := generatedIDs[localID]
		if !ok {
			return 0, serviceerror.NewInvalidArgument("worker event references an output without a history event")
		}
		return id, nil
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
		scheduledID, err := resolve(attrs.GetScheduledEventId())
		if err != nil {
			return err
		}
		startedID, err := resolve(attrs.GetStartedEventId())
		if err != nil {
			return err
		}
		attrs.ScheduledEventId = scheduledID
		attrs.StartedEventId = startedID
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
