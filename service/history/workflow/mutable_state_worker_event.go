package workflow

import (
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log/tag"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// AdoptPendingLocalActivity saves the latest worker attempt snapshot without
// adding an intermediate ActivityTaskStarted event to history. A running local
// attempt remains transient; an idle one gets a server dispatch/retry task.
func (ms *MutableStateImpl) AdoptPendingLocalActivity(
	scheduledEventID int64,
	pending *workflowservice.PendingLocalActivity,
	identity string,
) error {
	if err := ms.checkMutability(tag.WorkflowActionWorkflowTaskCompleted); err != nil {
		return err
	}
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok || ai.StartedEventId != common.EmptyEventID {
		return serviceerror.NewInvalidArgument("pending local activity is not awaiting handoff")
	}
	attempt := pending.GetAttempt()
	if attempt < 1 || attempt < ai.Attempt || (attempt > 1 && !ai.HasRetryPolicy) ||
		(ai.RetryMaximumAttempts > 0 && attempt > ai.RetryMaximumAttempts) {
		return serviceerror.NewInvalidArgument("invalid pending local activity attempt")
	}
	if attempt > 1 && (pending.GetLastFailure() == nil || pending.GetLastAttemptCompleteTime() == nil ||
		(!pending.GetRunningLocally() && pending.GetNextAttemptScheduleTime() == nil)) {
		return serviceerror.NewInvalidArgument("retried local activity requires last failure, completion time, and idle retry schedule")
	}
	if attempt == 1 && (pending.GetLastFailure() != nil || pending.GetLastAttemptCompleteTime() != nil ||
		pending.GetNextAttemptScheduleTime() != nil) {
		return serviceerror.NewInvalidArgument("first local activity attempt cannot have retry state")
	}
	if pending.GetRunningLocally() && (pending.GetRequestId() == "" || pending.GetStartedTime() == nil) {
		return serviceerror.NewInvalidArgument("running local activity requires a request ID and start time")
	}
	if pending.GetRunningLocally() && pending.GetNextAttemptScheduleTime() != nil {
		return serviceerror.NewInvalidArgument("running local activity cannot have a next attempt schedule time")
	}
	if !pending.GetRunningLocally() && (pending.GetStartedTime() != nil || pending.GetRequestId() != "") {
		return serviceerror.NewInvalidArgument("idle local activity cannot have a started attempt")
	}
	if attempt > 1 {
		nextTime := pending.GetNextAttemptScheduleTime().AsTime()
		if nextTime.IsZero() {
			nextTime = pending.GetStartedTime().AsTime()
		}
		if err := ms.updateActivityInfoForRetries(ai, nextTime, attempt, pending.GetLastFailure()); err != nil {
			return err
		}
	}
	if err := ms.UpdateActivity(scheduledEventID, func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		info.LastAttemptCompleteTime = pending.GetLastAttemptCompleteTime()
		info.LastHeartbeatDetails = pending.GetLastHeartbeatDetails()
		info.LastHeartbeatUpdateTime = pending.GetLastHeartbeatUpdateTime()
		if pending.GetRunningLocally() {
			info.StartedEventId = common.TransientEventID
			info.StartVersion = ms.GetCurrentVersion()
			info.RequestId = pending.GetRequestId()
			info.StartedTime = pending.GetStartedTime()
			info.StartedIdentity = identity
		}
		return nil
	}); err != nil {
		return err
	}
	if pending.GetRunningLocally() {
		return nil
	}
	if attempt > 1 {
		return ms.taskGenerator.GenerateActivityRetryTasks(ai)
	}
	return ms.taskGenerator.GenerateActivityTasks(scheduledEventID)
}

// AddWorkflowTaskWorkerEvent records a result produced by the worker inside its
// ordered completion. It bypasses the buffer used for independently arriving
// results so later command blocks retain their replay order.
func (ms *MutableStateImpl) AddWorkflowTaskWorkerEvent(
	input *historypb.HistoryEvent,
	identity string,
) (*historypb.HistoryEvent, error) {
	if err := ms.checkMutability(tag.WorkflowActionWorkflowTaskCompleted); err != nil {
		return nil, err
	}

	switch input.GetEventType() {
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
		attrs := input.GetActivityTaskStartedEventAttributes()
		if attrs == nil {
			return nil, serviceerror.NewInvalidArgument("activity started event has no attributes")
		}
		ai, ok := ms.GetActivityInfo(attrs.GetScheduledEventId())
		if !ok || ai.StartedEventId != common.EmptyEventID {
			return nil, serviceerror.NewInvalidArgument("activity is not pending start")
		}
		if attrs.GetAttempt() > 0 {
			if attrs.GetAttempt() < ai.Attempt || (attrs.GetAttempt() > 1 && !ai.HasRetryPolicy) ||
				(ai.RetryMaximumAttempts > 0 && attrs.GetAttempt() > ai.RetryMaximumAttempts) {
				return nil, serviceerror.NewInvalidArgument("invalid local activity attempt")
			}
			if err := ms.UpdateActivity(ai.ScheduledEventId, func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
				info.Attempt = attrs.GetAttempt()
				info.RetryLastFailure = attrs.GetLastFailure()
				return nil
			}); err != nil {
				return nil, err
			}
		}
		requestID := attrs.GetRequestId()
		if requestID == "" {
			requestID = uuid.NewString()
		}
		event := ms.hBuilder.CreateActivityTaskStartedEvent(
			ai.ScheduledEventId, ai.Attempt, requestID, identity,
			ai.RetryLastFailure, nil, 0,
		)
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyActivityTaskStartedEvent(event); err != nil {
			return nil, err
		}
		return event, nil

	case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		attrs := input.GetActivityTaskCompletedEventAttributes()
		if attrs == nil {
			return nil, serviceerror.NewInvalidArgument("activity completed event has no attributes")
		}
		ai, ok := ms.GetActivityInfo(attrs.GetScheduledEventId())
		if !ok || ai.StartedEventId != attrs.GetStartedEventId() || ai.StartedEventId == common.EmptyEventID {
			return nil, serviceerror.NewInvalidArgument("activity completion does not match a started activity")
		}
		event := ms.hBuilder.CreateActivityTaskCompletedEvent(
			ai.ScheduledEventId, ai.StartedEventId, identity, attrs.GetResult(),
		)
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyActivityTaskCompletedEvent(event); err != nil {
			return nil, err
		}
		return event, nil

	case enumspb.EVENT_TYPE_TIMER_FIRED:
		attrs := input.GetTimerFiredEventAttributes()
		if attrs == nil {
			return nil, serviceerror.NewInvalidArgument("timer fired event has no attributes")
		}
		timer, ok := ms.GetUserTimerInfo(attrs.GetTimerId())
		if !ok || timer.GetStartedEventId() != attrs.GetStartedEventId() {
			return nil, serviceerror.NewInvalidArgument("timer firing does not match a pending timer")
		}
		event := ms.hBuilder.CreateTimerFiredEvent(timer.GetStartedEventId(), timer.GetTimerId())
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyTimerFiredEvent(event); err != nil {
			return nil, err
		}
		return event, nil
	default:
		return nil, serviceerror.NewInvalidArgument("unsupported worker-produced event")
	}
}
