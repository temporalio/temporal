package workflow

import (
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log/tag"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (ms *MutableStateImpl) PrepareOrderedWorkflowTask(
	workflowTask *historyi.WorkflowTaskInfo,
	request *workflowservice.RespondWorkflowTaskCompletedRequest,
) {
	ms.workflowTaskManager.materializeOrderedWorkflowTaskStarted(workflowTask, request)
}

func (ms *MutableStateImpl) SetWorkflowTaskEventTime(eventTime *time.Time) {
	ms.hBuilder.SetEventTimeOverride(eventTime)
}

// AdoptSpeculativeActivity saves the latest attempt snapshot without adding an
// intermediate ActivityTaskStarted event to history. A running attempt remains
// transient; an idle one gets a server dispatch or retry task.
func (ms *MutableStateImpl) AdoptSpeculativeActivity(
	scheduledEventID int64,
	pending *workflowservice.PendingActivityHandoff,
	taskStarted time.Time,
	identity string,
	workerControlTaskQueue string,
	startedClock *clockspb.VectorClock,
) error {
	if err := ms.checkMutability(tag.WorkflowActionWorkflowTaskCompleted); err != nil {
		return err
	}
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok || ai.StartedEventId != common.EmptyEventID {
		return serviceerror.NewInvalidArgument("pending speculative activity is not awaiting handoff")
	}
	if ai.CancelRequested && !pending.GetRunningLocally() {
		return serviceerror.NewInvalidArgument("idle speculative activity cannot be handed off with cancellation pending")
	}
	attempt := pending.GetAttempt()
	if attempt < 1 || attempt < ai.Attempt || (attempt > 1 && !ai.HasRetryPolicy) ||
		(ai.RetryMaximumAttempts > 0 && attempt > ai.RetryMaximumAttempts) {
		return serviceerror.NewInvalidArgument("invalid pending speculative activity attempt")
	}
	if attempt > 1 && (pending.GetLastFailure() == nil || pending.GetLastAttemptCompleteOffset() == nil ||
		(!pending.GetRunningLocally() && pending.GetNextAttemptScheduleOffset() == nil)) {
		return serviceerror.NewInvalidArgument("retried speculative activity requires last failure, completion time, and idle retry schedule")
	}
	if attempt == 1 && (pending.GetLastFailure() != nil || pending.GetLastAttemptCompleteOffset() != nil ||
		pending.GetNextAttemptScheduleOffset() != nil) {
		return serviceerror.NewInvalidArgument("first speculative activity attempt cannot have retry state")
	}
	if pending.GetRunningLocally() && pending.GetStartedOffset() == nil {
		return serviceerror.NewInvalidArgument("running speculative activity requires a start offset")
	}
	if pending.GetRunningLocally() && pending.GetNextAttemptScheduleOffset() != nil {
		return serviceerror.NewInvalidArgument("running speculative activity cannot have a next attempt schedule time")
	}
	if !pending.GetRunningLocally() && pending.GetStartedOffset() != nil {
		return serviceerror.NewInvalidArgument("idle speculative activity cannot have a started attempt")
	}
	var lastAttemptCompleteTime, lastHeartbeatUpdateTime, startedTime *timestamppb.Timestamp
	if offset := pending.GetLastAttemptCompleteOffset(); offset != nil {
		lastAttemptCompleteTime = timestamppb.New(taskStarted.Add(offset.AsDuration()))
	}
	if offset := pending.GetLastHeartbeatUpdateOffset(); offset != nil {
		lastHeartbeatUpdateTime = timestamppb.New(taskStarted.Add(offset.AsDuration()))
	}
	if offset := pending.GetStartedOffset(); offset != nil {
		startedTime = timestamppb.New(taskStarted.Add(offset.AsDuration()))
	}
	if attempt > 1 {
		nextTime := taskStarted
		if offset := pending.GetNextAttemptScheduleOffset(); offset != nil {
			nextTime = nextTime.Add(offset.AsDuration())
		} else if startedTime != nil {
			nextTime = startedTime.AsTime()
		}
		if err := ms.updateActivityInfoForRetries(ai, nextTime, attempt, pending.GetLastFailure()); err != nil {
			return err
		}
	}
	if err := ms.UpdateActivity(scheduledEventID, func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		info.LastAttemptCompleteTime = lastAttemptCompleteTime
		info.LastHeartbeatDetails = pending.GetLastHeartbeatDetails()
		info.LastHeartbeatUpdateTime = lastHeartbeatUpdateTime
		if pending.GetRunningLocally() {
			info.StartedEventId = common.TransientEventID
			info.StartVersion = ms.GetCurrentVersion()
			info.StartedClock = startedClock
			info.RequestId = uuid.NewString()
			info.StartedTime = startedTime
			info.StartedIdentity = identity
			info.WorkerControlTaskQueue = workerControlTaskQueue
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
				return nil, serviceerror.NewInvalidArgument("invalid speculative activity attempt")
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

	case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		attrs := input.GetActivityTaskFailedEventAttributes()
		if attrs == nil || attrs.GetFailure() == nil {
			return nil, serviceerror.NewInvalidArgument("activity failed event has no failure")
		}
		ai, ok := ms.GetActivityInfo(attrs.GetScheduledEventId())
		if !ok || ai.StartedEventId != attrs.GetStartedEventId() || ai.StartedEventId == common.EmptyEventID {
			return nil, serviceerror.NewInvalidArgument("activity failure does not match a started activity")
		}
		event := ms.hBuilder.CreateActivityTaskFailedEvent(
			ai.ScheduledEventId, ai.StartedEventId, attrs.GetFailure(), attrs.GetRetryState(), identity,
		)
		event.GetActivityTaskFailedEventAttributes().Cause = attrs.GetCause()
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyActivityTaskFailedEvent(event); err != nil {
			return nil, err
		}
		return event, nil

	case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
		attrs := input.GetActivityTaskTimedOutEventAttributes()
		if attrs == nil || attrs.GetFailure() == nil {
			return nil, serviceerror.NewInvalidArgument("activity timed out event has no failure")
		}
		ai, ok := ms.GetActivityInfo(attrs.GetScheduledEventId())
		if !ok || ai.StartedEventId != attrs.GetStartedEventId() || ai.StartedEventId == common.EmptyEventID {
			return nil, serviceerror.NewInvalidArgument("activity timeout does not match a started activity")
		}
		event := ms.hBuilder.CreateActivityTaskTimedOutEvent(
			ai.ScheduledEventId, ai.StartedEventId, attrs.GetFailure(), attrs.GetRetryState(),
		)
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyActivityTaskTimedOutEvent(event); err != nil {
			return nil, err
		}
		return event, nil

	case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
		attrs := input.GetActivityTaskCanceledEventAttributes()
		if attrs == nil {
			return nil, serviceerror.NewInvalidArgument("activity canceled event has no attributes")
		}
		ai, ok := ms.GetActivityInfo(attrs.GetScheduledEventId())
		if !ok || ai.StartedEventId != attrs.GetStartedEventId() || ai.StartedEventId == common.EmptyEventID ||
			!ai.CancelRequested || ai.CancelRequestId != attrs.GetLatestCancelRequestedEventId() {
			return nil, serviceerror.NewInvalidArgument("activity cancellation does not match a pending cancel request")
		}
		event := ms.hBuilder.CreateActivityTaskCanceledEvent(
			ai.ScheduledEventId, ai.StartedEventId, ai.CancelRequestId, attrs.GetDetails(), identity,
		)
		ms.hBuilder.AddUnbufferedEvent(event)
		if err := ms.ApplyActivityTaskCanceledEvent(event); err != nil {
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
