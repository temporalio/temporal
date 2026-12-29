package respondworkflowtaskcompleted

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/tasktoken"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type localExecutionCommands struct {
	startedTime, completedTime time.Time
	requestID                  string
	activities                 map[string]int64
	handoffs                   []localExecutionActivityHandoff
	timers                     map[string]int64
	activations                []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation
	lastActivation             int32
	undeliveredOutcome         bool
}

type localExecutionActivityHandoff struct {
	scheduledEventID int64
	attributes       *commandpb.LocalExecutionActivityHandoff
}

func usesLocalExecution(commands []*commandpb.Command, metadata *sdkpb.WorkflowTaskCompletedMetadata) bool {
	for _, cmd := range commands {
		if _, local := localExecutionCommandOffset(cmd); local ||
			cmd.GetLocalExecutionActivationIndex() != 0 ||
			cmd.GetCommandType() == enumspb.COMMAND_TYPE_REQUEST_CANCEL_LOCAL_EXECUTION_ACTIVITY ||
			cmd.GetCommandType() == enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_CANCELED {
			return true
		}
	}
	return len(metadata.GetLocalExecutionActivations()) != 0
}

func localExecutionCommandOffset(cmd *commandpb.Command) (*durationpb.Duration, bool) {
	switch cmd.GetCommandType() {
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED:
		return cmd.GetLocalExecutionActivityScheduledCommandAttributes().GetScheduleTimeOffset(), true
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_STARTED:
		return cmd.GetLocalExecutionTimerStartedCommandAttributes().GetStartTimeOffset(), true
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED:
		return cmd.GetLocalExecutionActivityResolvedCommandAttributes().GetResolutionTimeOffset(), true
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_FIRED:
		return cmd.GetLocalExecutionTimerFiredCommandAttributes().GetFireTimeOffset(), true
	default:
		return nil, false
	}
}

func localExecutionRequestID(workflowTaskToken []byte) string {
	return fmt.Sprintf("local-execution:%x", sha256.Sum256(workflowTaskToken))
}

func prepareLocalExecution(
	commands []*commandpb.Command,
	request *workflowservice.RespondWorkflowTaskCompletedRequest,
	task *historyi.WorkflowTaskInfo,
	completed *historypb.HistoryEvent,
	ms historyi.MutableState,
) (*localExecutionCommands, *workflowTaskFailedCause) {
	if !usesLocalExecution(commands, request.GetSdkMetadata()) {
		return nil, nil
	}
	if !task.LocalWorkflowExecution || ms.IsWorkflowExecutionStatusPaused() {
		return nil, localExecutionRejection("local workflow execution is not enabled for this Workflow Task")
	}
	attrs := completed.GetWorkflowTaskCompletedEventAttributes()
	if attrs == nil || task.StartedTime.IsZero() {
		return nil, localExecutionRejection("local execution commands require a persisted Workflow Task completion")
	}

	completedTime := completed.GetEventTime().AsTime()
	metadata := attrs.GetSdkMetadata()
	activations := metadata.GetLocalExecutionActivations()
	previous := task.StartedTime
	for _, activation := range activations {
		t := activation.GetWorkflowTime()
		if t.CheckValid() != nil || t.AsTime().Before(previous) ||
			t.AsTime().After(completedTime) || len(activation.GetEventIds()) != 0 {
			return nil, localExecutionRejection("invalid local execution activation metadata")
		}
		previous = t.AsTime()
	}
	if len(activations) > 0 {
		// Clone shared metadata before recording outcome event IDs.
		attrs.SdkMetadata = proto.CloneOf(metadata)
		activations = attrs.SdkMetadata.GetLocalExecutionActivations()
	}

	return &localExecutionCommands{
		startedTime:   task.StartedTime,
		completedTime: completedTime,
		requestID:     localExecutionRequestID(request.GetTaskToken()),
		activities:    make(map[string]int64),
		timers:        make(map[string]int64),
		activations:   activations,
	}, nil
}

const localExecutionFailureCause = enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_LOCAL_EXECUTION_ATTRIBUTES

func localExecutionRejection(message string) *workflowTaskFailedCause {
	return newWorkflowTaskFailedCause(localExecutionFailureCause, serviceerror.NewInvalidArgument(message), false)
}

func (s *localExecutionCommands) offsetTime(offset *durationpb.Duration) (time.Time, bool) {
	if offset == nil || offset.CheckValid() != nil || offset.AsDuration() < 0 {
		return time.Time{}, false
	}
	return s.startedTime.Add(offset.AsDuration()), true
}

func (handler *workflowTaskCompletedHandler) badLocalExecution(message string) error {
	return handler.failWorkflowTask(
		localExecutionFailureCause,
		serviceerror.NewInvalidArgument(message),
	)
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionActivityScheduled(
	ctx context.Context,
	attr *commandpb.LocalExecutionActivityScheduledCommandAttributes,
) (*historypb.HistoryEvent, error) {
	event, _, err := handler.handleCommandScheduleActivity(ctx, attr.GetActivity(), true)
	if err != nil || handler.stopProcessing {
		return nil, err
	}
	s := handler.localExecution
	scheduledEventID := event.GetEventId()
	s.activities[attr.GetActivity().GetActivityId()] = scheduledEventID
	if handoff := attr.GetHandoff(); handoff != nil {
		if handoff.GetState() == nil {
			return nil, handler.badLocalExecution("local Activity handoff is missing its state")
		}
		s.handoffs = append(s.handoffs, localExecutionActivityHandoff{
			scheduledEventID: scheduledEventID,
			attributes:       handoff,
		})
	}
	return event, nil
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionActivityCancellation(
	attr *commandpb.RequestCancelLocalExecutionActivityCommandAttributes,
) (*historypb.HistoryEvent, error) {
	scheduledID, ok := handler.localExecution.activities[attr.GetActivityId()]
	if !ok {
		return nil, handler.badLocalExecution("Activity cancellation does not reference a schedule for local execution in this completion")
	}
	// The attempt has not been materialized yet. Record only the request; a terminal
	// outcome or handoff later in the completion tells us whether the Activity stopped.
	event, _, err := handler.addActivityCancelRequested(scheduledID)
	return event, err
}

func (handler *workflowTaskCompletedHandler) addActivityCancelRequested(
	scheduledID int64,
) (*historypb.HistoryEvent, *persistencespb.ActivityInfo, error) {
	event, ai, err := handler.mutableState.AddActivityTaskCancelRequestedEvent(
		handler.workflowTaskCompletedID, scheduledID, handler.identity,
	)
	if err != nil {
		return nil, nil, handler.failWorkflowTaskOnInvalidArgument(enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES, err)
	}
	return event, ai, nil
}

func (handler *workflowTaskCompletedHandler) recordLocalExecutionOutcome(
	index int32,
	event *historypb.HistoryEvent,
) error {
	s := handler.localExecution
	if index == 0 {
		s.undeliveredOutcome = true
		return nil
	}
	if event == nil || index < 1 || int(index) > len(s.activations) ||
		index < s.lastActivation || index > s.lastActivation+1 {
		return handler.badLocalExecution("invalid local execution activation index")
	}
	activation := s.activations[index-1]
	activation.EventIds = append(activation.EventIds, event.GetEventId())
	s.lastActivation = index
	return nil
}

func (handler *workflowTaskCompletedHandler) pendingLocalExecutionActivity(id string) (*persistencespb.ActivityInfo, error) {
	scheduledID, tracked := handler.localExecution.activities[id]
	if !tracked {
		return nil, handler.badLocalExecution("local Activity report does not reference a schedule in this completion")
	}
	ai, pending := handler.mutableState.GetActivityInfo(scheduledID)
	if !pending {
		return nil, handler.badLocalExecution("local Activity report follows a terminal outcome")
	}
	return ai, nil
}

func (handler *workflowTaskCompletedHandler) checkLocalExecutionPayload(
	report string, payloads ...proto.Message,
) error {
	for _, payload := range payloads {
		if err := handler.validateLocalExecutionPayload(report, payload); err != nil {
			// Workflow code may already have acted on this outcome. Don't substitute a
			// failure in the same completion, and don't terminate the Workflow for it.
			return handler.failWorkflowTask(enumspb.WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE, err)
		}
	}
	return nil
}

func (handler *workflowTaskCompletedHandler) validateLocalExecutionPayload(report string, payload proto.Message) error {
	return handler.sizeLimitChecker.checkIfPayloadSizeExceedsLimit(
		metrics.CommandTypeTag(report), proto.Size(payload), "local execution payload exceeds size limit",
	)
}

func (handler *workflowTaskCompletedHandler) recordLocalExecutionAttempt(
	ai *persistencespb.ActivityInfo,
	attempt *commandpb.LocalExecutionActivityAttempt,
	observed time.Time,
	canceled bool,
	report string,
) error {
	if attempt.GetAttempt() < 1 || attempt.GetAttempt() == math.MaxInt32 {
		return handler.badLocalExecution("invalid local Activity attempt number")
	}
	if observed.Before(ai.GetScheduledTime().AsTime()) {
		return handler.badLocalExecution("local Activity report predates its schedule")
	}
	s := handler.localExecution
	var started time.Time
	if offset := attempt.GetStartTimeOffset(); offset != nil {
		t, ok := s.offsetTime(offset)
		if !ok || t.Before(ai.GetScheduledTime().AsTime()) || t.After(observed) {
			return handler.badLocalExecution("invalid start time for a locally executed Activity")
		}
		started = t
	} else if !canceled {
		return handler.badLocalExecution("local Activity report is missing the attempt start time")
	}
	var heartbeat *timestamppb.Timestamp
	if offset := attempt.GetLastHeartbeatTimeOffset(); offset != nil {
		t, ok := s.offsetTime(offset)
		if !ok || started.IsZero() || t.Before(started) || t.After(observed) {
			return handler.badLocalExecution("invalid heartbeat time for a locally executed Activity")
		}
		heartbeat = timestamppb.New(t)
	}
	if err := handler.checkLocalExecutionPayload(report, attempt.GetPreviousAttemptFailure()); err != nil || handler.stopProcessing {
		return err
	}
	err := handler.mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		info.Attempt = attempt.GetAttempt()
		info.RetryLastFailure = attempt.GetPreviousAttemptFailure()
		info.LastHeartbeatUpdateTime = heartbeat
		info.LastHeartbeatDetails = attempt.GetLastHeartbeatDetails()
		return nil
	})
	if err != nil || started.IsZero() {
		return err
	}

	clock, err := handler.shard.NewVectorClock()
	if err != nil {
		return err
	}
	buildID := handler.mutableState.GetAssignedBuildId()
	stamp := &commonpb.WorkerVersionStamp{UseVersioning: buildID != "", BuildId: buildID}
	return handler.mutableState.WithLocalExecutionHistoryEvents(started, func() error {
		_, err := handler.mutableState.AddActivityTaskStartedEvent(
			ai, ai.GetScheduledEventId(), s.requestID, handler.identity, stamp, nil, nil, handler.workerControlTaskQueue, clock,
		)
		if err != nil {
			return err
		}
		// With a retry policy the normal start path records a transient start using server time.
		return handler.mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			info.StartedTime = timestamppb.New(started)
			return nil
		})
	})
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionActivityResolved(
	attr *commandpb.LocalExecutionActivityResolvedCommandAttributes,
) (*historypb.HistoryEvent, error) {
	ai, err := handler.pendingLocalExecutionActivity(attr.GetActivityId())
	if err != nil || handler.stopProcessing {
		return nil, err
	}
	finished, _ := handler.localExecution.offsetTime(attr.GetResolutionTimeOffset())
	report := enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED.String()
	switch outcome := attr.GetOutcome().(type) {
	case *commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed_:
		return handler.completeLocalExecutionActivity(ai, attr.GetLastAttempt(), outcome.Completed, finished, report)
	case *commandpb.LocalExecutionActivityResolvedCommandAttributes_Failed_:
		return handler.failLocalExecutionActivity(ai, attr.GetLastAttempt(), outcome.Failed, finished, report)
	default:
		return nil, handler.badLocalExecution("local Activity resolution is missing its outcome")
	}
}

func (handler *workflowTaskCompletedHandler) completeLocalExecutionActivity(
	ai *persistencespb.ActivityInfo,
	lastAttempt *commandpb.LocalExecutionActivityAttempt,
	completed *commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed,
	finished time.Time,
	report string,
) (*historypb.HistoryEvent, error) {
	if err := handler.checkLocalExecutionPayload(report, completed.GetResult(), lastAttempt.GetLastHeartbeatDetails()); err != nil || handler.stopProcessing {
		return nil, err
	}
	if err := handler.recordLocalExecutionAttempt(ai, lastAttempt, finished, false, report); err != nil || handler.stopProcessing {
		return nil, err
	}
	return handler.mutableState.AddActivityTaskCompletedEvent(ai.GetScheduledEventId(), ai.GetStartedEventId(),
		&workflowservice.RespondActivityTaskCompletedRequest{Identity: handler.identity, Result: completed.GetResult()})
}

func (handler *workflowTaskCompletedHandler) failLocalExecutionActivity(
	ai *persistencespb.ActivityInfo,
	lastAttempt *commandpb.LocalExecutionActivityAttempt,
	failed *commandpb.LocalExecutionActivityResolvedCommandAttributes_Failed,
	finished time.Time,
	report string,
) (*historypb.HistoryEvent, error) {
	activityFailure := failed.GetFailure()
	if activityFailure == nil {
		return nil, handler.badLocalExecution("invalid failure for a locally executed Activity")
	}
	if err := handler.checkLocalExecutionPayload(report, activityFailure, lastAttempt.GetLastHeartbeatDetails()); err != nil || handler.stopProcessing {
		return nil, err
	}
	canceled := activityFailure.GetCanceledFailureInfo()
	if canceled != nil && !ai.GetCancelRequested() {
		return nil, handler.badLocalExecution("cancellation of a locally executed Activity requires a preceding cancellation request")
	}
	if err := handler.recordLocalExecutionAttempt(ai, lastAttempt, finished, canceled != nil, report); err != nil || handler.stopProcessing {
		return nil, err
	}
	if canceled != nil {
		return handler.mutableState.AddActivityTaskCanceledEvent(
			ai.GetScheduledEventId(), ai.GetStartedEventId(), ai.GetCancelRequestId(), canceled.GetDetails(), handler.identity,
		)
	}
	retryState := failed.GetRetryState()
	switch retryState {
	case enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, enumspb.RETRY_STATE_TIMEOUT, enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
		enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET, enumspb.RETRY_STATE_CANCEL_REQUESTED:
	default:
		return nil, handler.badLocalExecution("local Activity failure must report a terminal retry state")
	}
	if activityFailure.GetTimeoutFailureInfo() != nil {
		return handler.mutableState.AddActivityTaskTimedOutEvent(ai.GetScheduledEventId(), ai.GetStartedEventId(), proto.CloneOf(activityFailure), retryState)
	}
	return handler.mutableState.AddActivityTaskFailedEvent(ai.GetScheduledEventId(), ai.GetStartedEventId(), activityFailure, retryState, handler.identity, nil)
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionTimerFired(
	attr *commandpb.LocalExecutionTimerFiredCommandAttributes,
) (*historypb.HistoryEvent, error) {
	timer, pending := handler.mutableState.GetUserTimerInfo(attr.GetTimerId())
	fired, _ := handler.localExecution.offsetTime(attr.GetFireTimeOffset())
	if !pending || timer.GetStartedEventId() != handler.localExecution.timers[attr.GetTimerId()] ||
		fired.Before(timer.GetExpiryTime().AsTime()) {
		return nil, handler.badLocalExecution("local timer firing does not match a due timer in this completion")
	}
	return handler.mutableState.AddTimerFiredEvent(attr.GetTimerId())
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionCommand(ctx context.Context, command *commandpb.Command) (*historypb.HistoryEvent, error) {
	var event *historypb.HistoryEvent
	var err error
	switch command.GetCommandType() {
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED:
		return handler.handleLocalExecutionActivityScheduled(ctx, command.GetLocalExecutionActivityScheduledCommandAttributes())
	case enumspb.COMMAND_TYPE_REQUEST_CANCEL_LOCAL_EXECUTION_ACTIVITY:
		return handler.handleLocalExecutionActivityCancellation(command.GetRequestCancelLocalExecutionActivityCommandAttributes())
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_STARTED:
		return handler.handleLocalExecutionTimerStarted(ctx, command.GetLocalExecutionTimerStartedCommandAttributes())
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_CANCELED:
		return handler.handleLocalExecutionTimerCanceled(
			ctx, command.GetLocalExecutionTimerCanceledCommandAttributes(), command.GetLocalExecutionActivationIndex(),
		)
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED:
		event, err = handler.handleLocalExecutionActivityResolved(command.GetLocalExecutionActivityResolvedCommandAttributes())
	case enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_FIRED:
		event, err = handler.handleLocalExecutionTimerFired(command.GetLocalExecutionTimerFiredCommandAttributes())
	default:
		return nil, handler.badLocalExecution("unexpected local execution command")
	}
	index := command.GetLocalExecutionActivationIndex()
	if err == nil && !handler.stopProcessing && (event != nil || index != 0) {
		err = handler.recordLocalExecutionOutcome(index, event)
	}
	return event, err
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionTimerStarted(
	ctx context.Context,
	attr *commandpb.LocalExecutionTimerStartedCommandAttributes,
) (*historypb.HistoryEvent, error) {
	event, err := handler.handleCommandStartTimer(ctx, attr.GetTimer())
	if err != nil || handler.stopProcessing {
		return nil, err
	}
	handler.localExecution.timers[attr.GetTimer().GetTimerId()] = event.GetEventId()
	return event, nil
}

func (handler *workflowTaskCompletedHandler) handleLocalExecutionTimerCanceled(
	ctx context.Context,
	attr *commandpb.LocalExecutionTimerCanceledCommandAttributes,
	activationIndex int32,
) (*historypb.HistoryEvent, error) {
	startedID, tracked := handler.localExecution.timers[attr.GetTimerId()]
	timer, pending := handler.mutableState.GetUserTimerInfo(attr.GetTimerId())
	if !tracked || !pending || timer.GetStartedEventId() != startedID {
		return nil, handler.badLocalExecution("only a pending timer started locally in this completion can be canceled by a local timer cancellation")
	}
	event, err := handler.handleCommandCancelTimer(ctx, &commandpb.CancelTimerCommandAttributes{TimerId: attr.GetTimerId()})
	if err == nil && !handler.stopProcessing && activationIndex != 0 {
		err = handler.recordLocalExecutionOutcome(activationIndex, event)
	}
	return event, err
}

func (handler *workflowTaskCompletedHandler) cancelTimer(
	ctx context.Context, attr *commandpb.CancelTimerCommandAttributes,
) (*historypb.HistoryEvent, error) {
	if s := handler.localExecution; s != nil {
		if startedID, tracked := s.timers[attr.GetTimerId()]; tracked {
			if timer, ok := handler.mutableState.GetUserTimerInfo(attr.GetTimerId()); ok && timer.GetStartedEventId() == startedID {
				return nil, handler.badLocalExecution("a timer started locally in this completion must be canceled with a local timer cancellation")
			}
		}
	}
	return handler.handleCommandCancelTimer(ctx, attr)
}

func (handler *workflowTaskCompletedHandler) finishLocalExecution() (workflowTaskResponseMutation, error) {
	s := handler.localExecution
	if int(s.lastActivation) != len(s.activations) {
		return nil, handler.badLocalExecution("local execution activation is missing an outcome")
	}
	workflowRunning := handler.mutableState.IsWorkflowExecutionRunning()
	var adopted []*workflowservice.RespondWorkflowTaskCompletedResponse_AdoptedActivityTask
	for _, handoff := range s.handoffs {
		ai, pending := handler.mutableState.GetActivityInfo(handoff.scheduledEventID)
		if !pending {
			return nil, handler.badLocalExecution("local Activity handoff conflicts with a terminal outcome")
		}
		delete(s.activities, ai.GetActivityId())
		if !workflowRunning {
			continue
		}
		adoptedTask, err := handler.applyLocalExecutionActivityHandoff(ai, handoff.attributes)
		if err != nil || handler.stopProcessing {
			return nil, err
		}
		if adoptedTask != nil {
			adopted = append(adopted, adoptedTask)
		}
	}
	if !workflowRunning {
		return nil, nil
	}
	for _, scheduledID := range s.activities {
		if _, pending := handler.mutableState.GetActivityInfo(scheduledID); pending {
			return nil, handler.badLocalExecution("pending local Activity is missing a handoff")
		}
	}
	if len(adopted) == 0 {
		return nil, nil
	}
	return func(response *historyservice.RespondWorkflowTaskCompletedResponse) error {
		response.AdoptedActivityTasks = adopted
		return nil
	}, nil
}

func (handler *workflowTaskCompletedHandler) applyLocalExecutionActivityHandoff(
	ai *persistencespb.ActivityInfo, handoff *commandpb.LocalExecutionActivityHandoff,
) (*workflowservice.RespondWorkflowTaskCompletedResponse_AdoptedActivityTask, error) {
	switch state := handoff.GetState().(type) {
	case *commandpb.LocalExecutionActivityHandoff_Running:
		return handler.adoptRunningLocalExecutionActivity(ai, state.Running)
	case *commandpb.LocalExecutionActivityHandoff_RetryBackoff_:
		return nil, handler.adoptLocalExecutionRetry(ai, state.RetryBackoff)
	default:
		return nil, handler.badLocalExecution("local Activity handoff is missing its state")
	}
}

func (handler *workflowTaskCompletedHandler) adoptRunningLocalExecutionActivity(
	ai *persistencespb.ActivityInfo, running *commandpb.LocalExecutionActivityAttempt,
) (*workflowservice.RespondWorkflowTaskCompletedResponse_AdoptedActivityTask, error) {
	report := enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED.String()
	completedTime := handler.localExecution.completedTime
	if err := handler.validateLocalExecutionPayload(report, running.GetLastHeartbeatDetails()); err == nil {
		if err := handler.recordLocalExecutionAttempt(ai, running, completedTime, false, report); err != nil || handler.stopProcessing {
			return nil, err
		}
		return handler.adoptedActivityTask(ai)
	}
	// Nobody has observed an outcome from a running handoff. As with a normal
	// heartbeat RPC, fail just this Activity and don't persist the rejected details.
	attempt := &commandpb.LocalExecutionActivityAttempt{
		Attempt:                running.GetAttempt(),
		StartTimeOffset:        running.GetStartTimeOffset(),
		PreviousAttemptFailure: running.GetPreviousAttemptFailure(),
	}
	if err := handler.recordLocalExecutionAttempt(ai, attempt, completedTime, false, report); err != nil || handler.stopProcessing {
		return nil, err
	}
	heartbeatFailure := failure.NewServerFailure(common.FailureReasonHeartbeatExceedsLimit, true)
	retryState, err := handler.mutableState.RetryActivity(ai, heartbeatFailure)
	if err != nil || retryState == enumspb.RETRY_STATE_IN_PROGRESS {
		return nil, err
	}
	return nil, handler.mutableState.WithLocalExecutionHistoryEvents(completedTime, func() error {
		_, err := handler.mutableState.AddActivityTaskFailedEvent(
			ai.GetScheduledEventId(), ai.GetStartedEventId(), heartbeatFailure, retryState, handler.identity, nil,
		)
		if err != nil {
			return err
		}
		handler.localExecution.undeliveredOutcome = true
		return nil
	})
}

func (handler *workflowTaskCompletedHandler) adoptLocalExecutionRetry(
	ai *persistencespb.ActivityInfo, backoff *commandpb.LocalExecutionActivityHandoff_RetryBackoff,
) error {
	failed, ok := handler.localExecution.offsetTime(backoff.GetFailureTimeOffset())
	if !ok || failed.Before(ai.GetFirstScheduledTime().AsTime()) || failed.After(handler.localExecution.completedTime) ||
		backoff.GetLastAttempt() < 1 || backoff.GetLastAttempt() == math.MaxInt32 || backoff.GetFailure() == nil {
		return handler.badLocalExecution("invalid retry backoff in local Activity handoff")
	}
	if err := handler.checkLocalExecutionPayload(enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED.String(), backoff.GetFailure(), backoff.GetLastHeartbeatDetails()); err != nil || handler.stopProcessing {
		return err
	}
	err := handler.mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		info.Attempt = backoff.GetLastAttempt()
		info.LastHeartbeatDetails = backoff.GetLastHeartbeatDetails()
		return nil
	})
	if err != nil {
		return err
	}
	retryState, err := handler.mutableState.RetryLocalExecutionActivity(ai, backoff.GetFailure(), failed)
	if err != nil {
		return err
	}
	if retryState != enumspb.RETRY_STATE_IN_PROGRESS {
		return handler.badLocalExecution("local Activity handoff does not allow another attempt")
	}
	return nil
}

func (handler *workflowTaskCompletedHandler) adoptedActivityTask(
	ai *persistencespb.ActivityInfo,
) (*workflowservice.RespondWorkflowTaskCompletedResponse_AdoptedActivityTask, error) {
	key := handler.mutableState.GetWorkflowKey()
	token, err := handler.tokenSerializer.Serialize(tasktoken.NewActivityTaskToken(
		key.NamespaceID, key.WorkflowID, key.RunID, ai.GetScheduledEventId(), ai.GetActivityId(),
		ai.GetActivityType().GetName(), ai.GetAttempt(), ai.GetStartedClock(), ai.GetVersion(),
		ai.GetStartVersion(), nil, 0,
	))
	if err != nil {
		return nil, err
	}
	return &workflowservice.RespondWorkflowTaskCompletedResponse_AdoptedActivityTask{
		ActivityId: ai.GetActivityId(), Attempt: ai.GetAttempt(), TaskToken: token,
	}, nil
}
