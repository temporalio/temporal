package activity

import (
	"context"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/util"
	"go.uber.org/fx"
)

// DispatchTaskHook wraps a validated activity dispatch on the active cluster before it is sent to
// Matching. The hook must call dispatch exactly once. If it returns nil without calling dispatch,
// task processing completes successfully without sending the Activity to Matching. Hook errors are
// returned to task processing; returning an error after dispatch succeeds may cause the task to
// retry and resend. Standby discard spills bypass the hook.
type DispatchTaskHook func(
	ctx context.Context,
	namespaceID string,
	task *activitypb.ActivityDispatchTask,
	dispatch func(context.Context) error,
) error

type activityDispatchTaskHandlerOptions struct {
	fx.In

	MatchingClient   resource.MatchingClient
	DispatchTaskHook DispatchTaskHook `optional:"true"`
}

type activityDispatchTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*activitypb.ActivityDispatchTask]
	opts activityDispatchTaskHandlerOptions
}

func newActivityDispatchTaskHandler(opts activityDispatchTaskHandlerOptions) *activityDispatchTaskHandler {
	return &activityDispatchTaskHandler{
		opts: opts,
	}
}

func (h *activityDispatchTaskHandler) Validate(
	ctx chasm.Context,
	activity *Activity,
	_ chasm.TaskInvocation,
	task *activitypb.ActivityDispatchTask,
) (bool, error) {
	return activity.IsDispatchTaskValid(ctx, task.Stamp)
}

// IsDispatchTaskValid reports whether the attempt identified by stamp is still the activity's
// current scheduled attempt.
func (a *Activity) IsDispatchTaskValid(
	ctx chasm.Context,
	stamp int32,
) (bool, error) {
	return TransitionStarted.Possible(a) && stamp == a.LastAttempt.Get(ctx).GetStamp(), nil
}

func (h *activityDispatchTaskHandler) Execute(
	ctx context.Context,
	activityRef chasm.ComponentRef,
	_ chasm.TaskAttributes,
	task *activitypb.ActivityDispatchTask,
) error {
	request, err := h.createMatchingRequest(ctx, activityRef)
	if err != nil || request == nil {
		return err
	}

	// Invoke the hook at the final dispatch boundary so it observes only validated
	// active tasks and can wrap the Matching call.
	if h.opts.DispatchTaskHook != nil {
		return h.opts.DispatchTaskHook(
			ctx,
			activityRef.NamespaceID,
			task,
			func(ctx context.Context) error {
				_, err := h.opts.MatchingClient.AddActivityTask(ctx, request)

				return err
			},
		)
	}

	_, err = h.opts.MatchingClient.AddActivityTask(ctx, request)

	return err
}

// Discard spills the task to matching instead of silently discarding it on standby clusters when the activity
// dispatch task has been pending past the discard delay.
func (h *activityDispatchTaskHandler) Discard(
	ctx context.Context,
	activityRef chasm.ComponentRef,
	_ chasm.TaskAttributes,
	_ *activitypb.ActivityDispatchTask,
) error {
	request, err := h.createMatchingRequest(ctx, activityRef)
	if err != nil || request == nil {
		return err
	}

	_, err = h.opts.MatchingClient.AddActivityTask(ctx, request)

	return err
}

func (h *activityDispatchTaskHandler) createMatchingRequest(
	ctx context.Context,
	activityRef chasm.ComponentRef,
) (*matchingservice.AddActivityTaskRequest, error) {
	return chasm.ReadComponent(
		ctx,
		activityRef,
		(*Activity).createAddActivityTaskRequest,
		activityRef.NamespaceID,
	)
}

type scheduleToStartTimeoutTaskHandler struct {
	chasm.PureTaskHandlerBase
}

func newScheduleToStartTimeoutTaskHandler() *scheduleToStartTimeoutTaskHandler {
	return &scheduleToStartTimeoutTaskHandler{}
}

func (h *scheduleToStartTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	activity *Activity,
	_ chasm.TaskInvocation,
	task *activitypb.ScheduleToStartTimeoutTask,
) (bool, error) {
	return (activity.Status == activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED &&
		task.Stamp == activity.LastAttempt.Get(ctx).GetStamp()), nil
}

func (h *scheduleToStartTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	activity *Activity,
	_ chasm.TaskAttributes,
	_ *activitypb.ScheduleToStartTimeoutTask,
) error {
	metricsHandler := activity.completionMetricsHandler(ctx, metrics.TimerActiveTaskActivityTimeoutScope)

	event := timeoutEvent{
		timeoutType:    enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
		retryState:     enumspb.RETRY_STATE_TIMEOUT,
		metricsHandler: metricsHandler,
	}

	return TransitionTimedOut.Apply(activity, ctx, event)
}

type scheduleToCloseTimeoutTaskHandler struct{ chasm.PureTaskHandlerBase }

func newScheduleToCloseTimeoutTaskHandler() *scheduleToCloseTimeoutTaskHandler {
	return &scheduleToCloseTimeoutTaskHandler{}
}

func (h *scheduleToCloseTimeoutTaskHandler) Validate(
	_ chasm.Context,
	activity *Activity,
	_ chasm.TaskInvocation,
	task *activitypb.ScheduleToCloseTimeoutTask,
) (bool, error) {
	if !TransitionTimedOut.Possible(activity) {
		return false, nil
	}
	// If schedule-to-close was disabled via an options update, discard this task.
	if activity.GetScheduleToCloseTimeout().AsDuration() <= 0 {
		return false, nil
	}
	// Stamp check: discard tasks from before the most recent ScheduleToCloseTimeoutTask was
	// scheduled (e.g. after a schedule-to-close extension or a disable+re-enable cycle).
	if task.GetStamp() != activity.GetScheduleToCloseStamp() {
		return false, nil
	}
	return true, nil
}

func (h *scheduleToCloseTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	activity *Activity,
	_ chasm.TaskAttributes,
	_ *activitypb.ScheduleToCloseTimeoutTask,
) error {
	metricsHandler := activity.completionMetricsHandler(ctx, metrics.TimerActiveTaskActivityTimeoutScope)
	retryState := enumspb.RETRY_STATE_TIMEOUT
	if activity.GetStatus() == activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED {
		retryState = enumspb.RETRY_STATE_CANCEL_REQUESTED
	}

	event := timeoutEvent{
		timeoutType:    enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		retryState:     retryState,
		metricsHandler: metricsHandler,
	}

	return TransitionTimedOut.Apply(activity, ctx, event)
}

type deferredStartTaskHandler struct{ chasm.PureTaskHandlerBase }

func newDeferredStartTaskHandler() *deferredStartTaskHandler {
	return &deferredStartTaskHandler{}
}

func (h *deferredStartTaskHandler) Validate(
	ctx chasm.Context,
	activity *Activity,
	_ chasm.TaskInvocation,
	task *activitypb.DeferredStartTask,
) (bool, error) {
	if activity.isTerminal() {
		return false, nil
	}
	attempt := activity.LastAttempt.Get(ctx)
	return attempt.GetDeferredStart().GetDeadline() != nil &&
		attempt.GetStamp() == task.GetStamp() &&
		(activity.GetStatus() == activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED || activity.hasAttemptInProgress()), nil
}

func (h *deferredStartTaskHandler) Execute(
	ctx chasm.MutableContext,
	activity *Activity,
	_ chasm.TaskAttributes,
	_ *activitypb.DeferredStartTask,
) error {
	attempt := activity.LastAttempt.Get(ctx)
	if activity.hasAttemptInProgress() {
		// The timer transaction persists the cached pickup and its pending timeout tasks.
		attempt.DeferredStart.Deadline = nil
		metrics.ActivityDeferredTaskStarted.With(ctx.MetricsHandler()).Record(1, metrics.ReasonTag("promoted"))
		return nil
	}

	attempt.DeferredStart = nil
	now := ctx.Now(activity)
	dispatchTime := attempt.GetDispatchTime().AsTime()
	scheduleToStart := activity.GetScheduleToStartTimeout().AsDuration()
	scheduleToStartDeadline := dispatchTime.Add(scheduleToStart)
	if !now.Before(activity.scheduleToCloseDeadline()) ||
		(scheduleToStart > 0 && !now.Before(scheduleToStartDeadline)) {
		// Existing timers can enforce the original deadlines without redispatch.
		return nil
	}

	// Fence a potentially lost pickup and give the same attempt one durable dispatch.
	attempt.Stamp++
	attempt.DeferredStart = &activitypb.DeferredActivityStart{Stamp: attempt.GetStamp()}
	if scheduleToStart > 0 {
		ctx.AddTask(
			activity,
			chasm.TaskAttributes{ScheduledTime: scheduleToStartDeadline},
			&activitypb.ScheduleToStartTimeoutTask{Stamp: attempt.GetStamp()},
		)
	}
	ctx.AddTask(activity, chasm.TaskAttributes{}, activity.newActivityDispatchTask(ctx))
	metrics.ActivityDeferredTaskStarted.With(ctx.MetricsHandler()).Record(1, metrics.ReasonTag("redispatched"))
	return nil
}

type startToCloseTimeoutTaskHandler struct{ chasm.PureTaskHandlerBase }

func newStartToCloseTimeoutTaskHandler() *startToCloseTimeoutTaskHandler {
	return &startToCloseTimeoutTaskHandler{}
}

func (h *startToCloseTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	activity *Activity,
	_ chasm.TaskInvocation,
	task *activitypb.StartToCloseTimeoutTask,
) (bool, error) {
	valid := activity.hasAttemptInProgress() &&
		task.Stamp == activity.LastAttempt.Get(ctx).GetStamp()
	return valid, nil
}

// Execute executes a StartToCloseTimeoutTask. It fails the attempt, leading to retry or activity
// failure.
func (h *startToCloseTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	activity *Activity,
	_ chasm.TaskAttributes,
	_ *activitypb.StartToCloseTimeoutTask,
) error {
	retryState, err := activity.tryReschedule(
		ctx,
		activity.timeoutRetryable(enumspb.TIMEOUT_TYPE_START_TO_CLOSE),
		0,
		createStartToCloseTimeoutFailure(),
	)
	if err != nil {
		return err
	}

	metricsHandler := activity.completionMetricsHandler(ctx, metrics.TimerActiveTaskActivityTimeoutScope)

	if retryState == enumspb.RETRY_STATE_IN_PROGRESS {
		activity.emitOnAttemptTimedOutMetrics(metricsHandler, enumspb.TIMEOUT_TYPE_START_TO_CLOSE)

		return nil
	}

	return TransitionTimedOut.Apply(activity, ctx, timeoutEvent{
		timeoutType:    enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		retryState:     retryState,
		metricsHandler: metricsHandler,
	})
}

// HeartbeatTimeoutTask is a pure task that enforces heartbeat timeouts.
type heartbeatTimeoutTaskHandler struct{ chasm.PureTaskHandlerBase }

func newHeartbeatTimeoutTaskHandler() *heartbeatTimeoutTaskHandler {
	return &heartbeatTimeoutTaskHandler{}
}

// Validate validates a HeartbeatTimeoutTask.
func (h *heartbeatTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	activity *Activity,
	taskAttrs chasm.TaskInvocation,
	task *activitypb.HeartbeatTimeoutTask,
) (bool, error) {
	// Let T = user-configured heartbeat timeout and let hb_i be the time of the ith user-submitted
	// heartbeat request. (hb_0 = 0 since we always start a timer task when an attempt starts).

	// There are two concurrent sequences of events:
	// 1. A worker is sending heartbeats at times hb_i.
	// 2. This task is being executed at (shortly after) times hb_i + T.

	// On the i-th execution of this function, we look back into the past and determine whether the
	// last heartbeat was received after hb_i. If so, we reject this timeout task. Otherwise, the
	// Execute function runs and we fail the attempt.
	if !activity.hasAttemptInProgress() {
		return false, nil
	}
	// Task attempt must still match current attempt.
	attempt := activity.LastAttempt.Get(ctx)
	if attempt.GetStamp() != task.Stamp {
		return false, nil
	}

	// Must not have been a heartbeat since this task was created
	hbTimeout := activity.GetHeartbeatTimeout().AsDuration() // T
	attemptStartTime := attempt.GetStartedTime().AsTime()
	lastHb, _ := activity.LastHeartbeat.TryGet(ctx) // could be nil, or from a previous attempt
	// No hbs in attempt so far is equivalent to hb having been sent at attempt start time.
	lastHbTime := util.MaxTime(lastHb.GetRecordedTime().AsTime(), attemptStartTime)
	thisTaskHbTime := taskAttrs.ScheduledTime.Add(-hbTimeout) // hb_i
	if lastHbTime.After(thisTaskHbTime) {
		// another heartbeat has invalidated this task's heartbeat
		return false, nil
	}
	return true, nil
}

// Execute executes a HeartbeatTimeoutTask. It fails the attempt, leading to retry or activity
// failure.
func (h *heartbeatTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	activity *Activity,
	_ chasm.TaskAttributes,
	_ *activitypb.HeartbeatTimeoutTask,
) error {
	retryState, err := activity.tryReschedule(
		ctx,
		activity.timeoutRetryable(enumspb.TIMEOUT_TYPE_HEARTBEAT),
		0,
		createHeartbeatTimeoutFailure(),
	)
	if err != nil {
		return err
	}

	metricsHandler := activity.completionMetricsHandler(ctx, metrics.TimerActiveTaskActivityTimeoutScope)

	if retryState == enumspb.RETRY_STATE_IN_PROGRESS {
		activity.emitOnAttemptTimedOutMetrics(metricsHandler, enumspb.TIMEOUT_TYPE_HEARTBEAT)
		return nil
	}

	return TransitionTimedOut.Apply(activity, ctx, timeoutEvent{
		timeoutType:    enumspb.TIMEOUT_TYPE_HEARTBEAT,
		retryState:     retryState,
		metricsHandler: metricsHandler,
	})
}

type activityBatchLocatorExpiryHandler struct{ chasm.PureTaskHandlerBase }

func (activityBatchLocatorExpiryHandler) Validate(
	_ chasm.Context,
	locator *ActivityBatchLocator,
	_ chasm.TaskInvocation,
	_ *activitypb.ActivityBatchLocatorExpiry,
) (bool, error) {
	return !locator.GetExpired(), nil
}

func (activityBatchLocatorExpiryHandler) Execute(
	_ chasm.MutableContext,
	locator *ActivityBatchLocator,
	_ chasm.TaskAttributes,
	_ *activitypb.ActivityBatchLocatorExpiry,
) error {
	locator.expire()
	return nil
}
