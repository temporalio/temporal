package activity

import (
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/retrypolicy"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Ensure that Activity implements chasm.StateMachine interface
var _ chasm.StateMachine[activitypb.ActivityExecutionStatus] = (*Activity)(nil)

// StateMachineState returns the current status of the activity.
func (a *Activity) StateMachineState() activitypb.ActivityExecutionStatus {
	if a.ActivityState == nil {
		return activitypb.ACTIVITY_EXECUTION_STATUS_UNSPECIFIED
	}
	return a.Status
}

// SetStateMachineState sets the status and clears AwaitingCompletion when no activity task is in progress.
func (a *Activity) SetStateMachineState(state activitypb.ActivityExecutionStatus) {
	a.Status = state
	if !a.isInStartedState() {
		a.AwaitingCompletion = false
	}
}

type (
	eagerStartEvent struct {
		requestID string
	}

	rescheduleEvent struct {
		retryType           activitypb.ActivityRetryType
		retryInterval       time.Duration
		retryIntervalSource activitypb.ActivityRetryIntervalSource
		failure             *failurepb.Failure
		timeoutType         enumspb.TimeoutType
	}

	completeEvent struct {
		req             *historyservice.RespondActivityTaskCompletedRequest
		baseHandler     metrics.Handler
		enrichedHandler metrics.Handler
	}

	failedEvent struct {
		req             *historyservice.RespondActivityTaskFailedRequest
		retryState      enumspb.RetryState
		baseHandler     metrics.Handler
		enrichedHandler metrics.Handler
	}

	terminateEvent struct {
		request        chasm.TerminateComponentRequest
		metricsHandler metrics.Handler
		fromStatus     activitypb.ActivityExecutionStatus
	}

	cancelEvent struct {
		identity       string
		details        *commonpb.Payloads
		metricsHandler metrics.Handler
		fromStatus     activitypb.ActivityExecutionStatus
	}

	timeoutEvent struct {
		metricsHandler metrics.Handler
		timeoutType    enumspb.TimeoutType
		retryState     enumspb.RetryState
	}

	pauseEvent struct {
		req            *workflowservice.PauseActivityExecutionRequest
		metricsHandler metrics.Handler
	}

	unpauseEvent struct {
		req            *workflowservice.UnpauseActivityExecutionRequest
		metricsHandler metrics.Handler
	}

	resetEvent struct {
		req            *workflowservice.ResetActivityExecutionRequest
		resetTime      time.Time
		metricsHandler metrics.Handler
	}
)

// TransitionScheduled transitions to Scheduled status. This is only called on the initial
// scheduling of the activity.
var TransitionScheduled = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_UNSPECIFIED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, _ any) error {
		return a.applyScheduled(ctx, true)
	},
)

// TransitionEagerStarted atomically schedules and starts the first attempt without creating a
// Matching dispatch task. The task itself is returned by StartActivityExecution.
var TransitionEagerStarted = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_UNSPECIFIED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
	func(a *Activity, ctx chasm.MutableContext, event eagerStartEvent) error {
		if err := a.applyScheduled(ctx, false); err != nil {
			return err
		}
		return a.applyEagerStarted(ctx, event)
	},
)

// TransitionRescheduled transitions to Scheduled from Started, which happens on retries. The event
// to pass in is the failure to be recorded from the previously failed attempt.
var TransitionRescheduled = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED, // For retries the activity will be in started status
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		return a.applyRescheduled(ctx, event)
	},
)

// TransitionStarted transitions to Started status.
var TransitionStarted = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
	func(a *Activity, ctx chasm.MutableContext, request *historyservice.RecordActivityTaskStartedRequest) error {
		return a.applyStarted(ctx, request)
	},
)

// TransitionCompleted transitions to Completed status. SCHEDULED and PAUSED are included because
// RespondActivityTaskCompletedById can force-complete an activity that has no attempt in
// progress, mirroring workflow-activity behavior.
var TransitionCompleted = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
	func(a *Activity, ctx chasm.MutableContext, event completeEvent) error {
		return a.applyCompleted(ctx, event)
	},
)

// TransitionFailed transitions to Failed status.
var TransitionFailed = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_FAILED,
	func(a *Activity, ctx chasm.MutableContext, event failedEvent) error {
		return a.applyFailed(ctx, event)
	},
)

// TransitionTerminated transitions to Terminated status.
var TransitionTerminated = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
	func(a *Activity, ctx chasm.MutableContext, event terminateEvent) error {
		return a.applyTerminated(ctx, event)
	},
)

// TransitionCancelRequested transitions to CancelRequested status.
var TransitionCancelRequested = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
	func(a *Activity, ctx chasm.MutableContext, req *workflowservice.RequestCancelActivityExecutionRequest) error {
		return a.applyCancelRequested(ctx, req)
	},
)

// TransitionCanceled transitions to Canceled status.
var TransitionCanceled = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED,
	func(a *Activity, ctx chasm.MutableContext, event cancelEvent) error {
		return a.applyCanceled(ctx, event)
	},
)

// TransitionTimedOut transitions to TimedOut status.
var TransitionTimedOut = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
	func(a *Activity, ctx chasm.MutableContext, event timeoutEvent) error {
		return a.applyTimedOut(ctx, event)
	},
)

// TransitionPaused transitions a SCHEDULED activity to PAUSED status. The stamp is bumped to
// invalidate any pending dispatch task so the activity is not dispatched while paused.
var TransitionPaused = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	func(a *Activity, ctx chasm.MutableContext, event pauseEvent) error {
		return a.applyPaused(ctx, event)
	},
)

// TransitionPauseRequested transitions a STARTED activity to PAUSE_REQUESTED. The worker is still
// in charge of the activity. It will be notified via ActivityPaused=true on its next heartbeat
// response, its task token is not invalidated by this transition, and there is no stamp bump since
// StartToCloseTimeoutTask and HeartbeatTimeoutTask must stay valid.
var TransitionPauseRequested = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
	func(a *Activity, ctx chasm.MutableContext, event pauseEvent) error {
		return a.applyPauseRequested(ctx, event)
	},
)

// TransitionUnpaused transitions PAUSED → SCHEDULED, triggering a dispatch task that will lead to
// another activity attempt.
var TransitionUnpaused = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, event unpauseEvent) error {
		return a.applyUnpaused(ctx, event)
	},
)

// TransitionUnpausedWhilePauseRequested transitions PAUSE_REQUESTED → STARTED. The worker is still in charge
// of the activity. Its task token is not invalidated by this transition, and there is no stamp bump
// since StartToCloseTimeoutTask and HeartbeatTimeoutTask must stay valid.
var TransitionUnpausedWhilePauseRequested = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
	func(a *Activity, ctx chasm.MutableContext, event unpauseEvent) error {
		return nil
	},
)

// TransitionAttemptFailedWhilePauseRequested transitions PAUSE_REQUESTED → PAUSED. It is performed instead of
// TransitionReschedule, when the activity is in PAUSE_REQUESTED and the worker yields (failure or
// timeout) with retries remaining. The failure is recorded and the activity or handoff attempt
// counter advances according to the selected retry policy.
var TransitionAttemptFailedWhilePauseRequested = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		if err := a.applyFailedAttempt(ctx, event); err != nil {
			return err
		}

		a.clearHandoffStartToCloseState(ctx)
		return nil
	},
)

// TransitionReset resets a SCHEDULED or PAUSED activity back to attempt 1. The stamp is bumped to
// invalidate any pending dispatch task, then a new dispatch task is added at the given schedule time.
// For STARTED activities the reset is deferred — the activity transitions to RESET_REQUESTED via
// TransitionResetRequested and lands back in SCHEDULED via TransitionResetAttemptFailedToScheduled
// when the worker yields.
var TransitionReset = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, event resetEvent) error {
		return a.applyReset(ctx, event)
	},
)

// TransitionResetRequested transitions a STARTED or PAUSE_REQUESTED activity to RESET_REQUESTED.
// PAUSE_REQUESTED is allowed when the operator issues reset with keepPaused=true: ResetShouldPause is
// set so the activity lands back in PAUSED (not SCHEDULED) when the worker yields. The worker is
// still in charge of the activity; it will be notified via
// ActivityReset=true on its next heartbeat response, its task token is not invalidated by this
// transition, and there is no stamp bump since StartToCloseTimeoutTask and HeartbeatTimeoutTask
// must stay valid.
var TransitionResetRequested = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	func(a *Activity, ctx chasm.MutableContext, _ any) error {
		return nil
	},
)

// TransitionResetAttemptFailedToPaused transitions RESET_REQUESTED → PAUSED. It is performed
// when the worker yields in RESET_REQUESTED with ResetShouldPause set (i.e. reset was issued with
// keepPaused=true while the activity was in PAUSE_REQUESTED). The failed attempt is recorded, the
// attempt count is reset to 1, and no dispatch task is emitted — the activity stays paused until
// an explicit unpause.
var TransitionResetAttemptFailedToPaused = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		return a.applyResetAttemptFailedToPaused(ctx, event)
	},
)

// TransitionResetAttemptFailedToScheduled transitions RESET_REQUESTED → SCHEDULED. It is performed
// instead of TransitionRescheduled when the activity is in RESET_REQUESTED and the worker yields
// (failure or timeout) with retries remaining. The failed attempt is recorded and the count is
// reset to 1 (so the next attempt is "attempt 1").
var TransitionResetAttemptFailedToScheduled = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
	},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		return a.applyResetAttemptFailedToScheduled(ctx, event)
	},
)

// TransitionStartToCloseExpiredWhileScheduled replaces a pending handoff retry with an activity retry.
var TransitionStartToCloseExpiredWhileScheduled = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
	activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		return a.applyRescheduled(ctx, event)
	},
)

// TransitionStartToCloseExpiredWhilePaused records the retry when the owner pauses a scheduled activity.
var TransitionStartToCloseExpiredWhilePaused = chasm.NewTransition(
	[]activitypb.ActivityExecutionStatus{activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED},
	activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	func(a *Activity, ctx chasm.MutableContext, event rescheduleEvent) error {
		return a.applyFailedAttempt(ctx, event)
	},
)

// The methods below are transition bodies, invoked from the transitions above once the
// source state has been validated. Do not call them from outside this file.

func (a *Activity) applyScheduled(ctx chasm.MutableContext, dispatch bool) error {
	attempt := a.LastAttempt.Get(ctx)

	attempt.Count++
	attempt.Stamp++
	a.resetHandoffAttempt(ctx)

	// Start delay defers the dispatch and extends ScheduleToClose and ScheduleToStart timeouts. StartToClose and
	// Heartbeat timeouts are unaffected as they only start when a worker picks up the task.
	dispatchTime := a.firstDispatchTime()
	attempt.DispatchTime = timestamppb.New(dispatchTime)

	if timeout := a.GetScheduleToStartTimeout().AsDuration(); dispatch && timeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{
				ScheduledTime: dispatchTime.Add(timeout),
			},
			&activitypb.ScheduleToStartTimeoutTask{
				Stamp: attempt.GetStamp(),
			})
	}

	if deadline := a.scheduleToCloseDeadline(); !deadline.IsZero() {
		a.ScheduleToCloseStamp++
		ctx.AddTask(
			a,
			chasm.TaskAttributes{
				ScheduledTime: deadline,
			},
			&activitypb.ScheduleToCloseTimeoutTask{Stamp: a.GetScheduleToCloseStamp()})
	}

	if dispatch {
		dispatchAttrs := chasm.TaskAttributes{}
		if dispatchTime.After(a.ScheduleTime.AsTime()) {
			dispatchAttrs.ScheduledTime = dispatchTime
		}
		ctx.AddTask(
			a,
			dispatchAttrs,
			a.newActivityDispatchTask(ctx))
	}

	return nil
}

func (a *Activity) applyEagerStarted(ctx chasm.MutableContext, event eagerStartEvent) error {
	attempt := a.LastAttempt.Get(ctx)
	a.EagerExecutionAccepted = true
	attempt.StartedTime = timestamppb.New(ctx.Now(a))
	attempt.StartedStamp = attempt.GetStamp()
	if a.FirstAttemptStartedTime == nil {
		a.FirstAttemptStartedTime = attempt.GetStartedTime()
	}
	attempt.StartRequestId = event.requestID
	attempt.SdkName = ctx.RequestHeader(headers.ClientNameHeaderName)
	attempt.SdkVersion = ctx.RequestHeader(headers.ClientVersionHeaderName)
	// TODO: Populate LastDeploymentVersion when standalone eager start supports worker versioning.
	return a.startAttemptTimers(ctx, attempt)
}

func (a *Activity) applyRescheduled(ctx chasm.MutableContext, event rescheduleEvent) error {
	if err := a.applyFailedAttempt(ctx, event); err != nil {
		return err
	}

	if event.retryType == activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY {
		a.clearHandoffStartToCloseState(ctx)
	}

	attempt := a.LastAttempt.Get(ctx)
	retryScheduledTime := dispatchTimeForRetry(attempt).AsTime()
	attempt.DispatchTime = timestamppb.New(retryScheduledTime)

	if timeout := a.GetScheduleToStartTimeout().AsDuration(); timeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{
				ScheduledTime: retryScheduledTime.Add(timeout),
			},
			&activitypb.ScheduleToStartTimeoutTask{
				Stamp: attempt.GetStamp(),
			})
	}

	ctx.AddTask(
		a,
		chasm.TaskAttributes{
			ScheduledTime: retryScheduledTime,
		},
		a.newActivityDispatchTask(ctx))

	return nil
}

func (a *Activity) applyStarted(ctx chasm.MutableContext, request *historyservice.RecordActivityTaskStartedRequest) error {
	a.clearHandoffState()

	attempt := a.LastAttempt.Get(ctx)

	// Store the ComponentRef that matching used to build the poll token. This is
	// the ref from the dispatch task data, which matching also embeds in the task
	// token sent to the worker. Using this ref (rather than ctx.Ref) guarantees
	// the cancel command token matches the poll token.
	attempt.ComponentRef = request.GetComponentRef()

	attempt.StartedTime = timestamppb.New(ctx.Now(a))
	attempt.StartedStamp = request.GetStamp()
	// Record the first-ever worker pickup time once and never update on retries or resets.
	if a.FirstAttemptStartedTime == nil {
		a.FirstAttemptStartedTime = attempt.GetStartedTime()
	}
	attempt.StartRequestId = request.GetRequestId()
	attempt.SdkName = ctx.RequestHeader(headers.ClientNameHeaderName)
	attempt.SdkVersion = ctx.RequestHeader(headers.ClientVersionHeaderName)
	attempt.WorkerControlTaskQueue = request.GetPollRequest().GetWorkerControlTaskQueue()
	if versionDirective := request.GetVersionDirective().GetDeploymentVersion(); versionDirective != nil {
		attempt.LastDeploymentVersion = &deploymentpb.WorkerDeploymentVersion{
			BuildId:        versionDirective.GetBuildId(),
			DeploymentName: versionDirective.GetDeploymentName(),
		}
	}

	return a.startAttemptTimers(ctx, attempt)
}

func (a *Activity) recordTerminalOutcome(ctx chasm.MutableContext, event CloseEvent, applyFn func(chasm.MutableContext) error) error {
	return a.StoreOrSelf(ctx).OnActivityClosed(ctx, a, event, func(ctx chasm.MutableContext) error {
		if err := applyFn(ctx); err != nil {
			return err
		}
		a.clearHandoffStartToCloseState(ctx)
		return nil
	})
}

func (a *Activity) applyCompleted(ctx chasm.MutableContext, event completeEvent) error {
	return a.recordTerminalOutcome(ctx, CloseEvent{
		Type: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, Identity: event.req.GetCompleteRequest().GetIdentity(),
	}, func(ctx chasm.MutableContext) error {
		req := event.req.GetCompleteRequest()

		attemptWasStarted := a.isInStartedState()
		attempt := a.LastAttempt.Get(ctx)
		if !attemptWasStarted {
			// RespondActivityTaskCompletedById can complete an activity when no attempt is in
			// progress.
			attempt.StartedTime = timestamppb.New(ctx.Now(a))
			if a.FirstAttemptStartedTime == nil {
				a.FirstAttemptStartedTime = attempt.StartedTime
			}
		}
		attempt.CompleteTime = timestamppb.New(ctx.Now(a))
		outcome := a.Outcome.Get(ctx)
		outcome.Variant = &activitypb.ActivityOutcome_Successful_{
			Successful: &activitypb.ActivityOutcome_Successful{
				Output: req.GetResult(),
			},
		}

		a.emitOnCompletedMetrics(ctx, event.baseHandler, event.enrichedHandler, req.GetResult(), attemptWasStarted)

		return nil
	})
}

// applyFailed is the body of TransitionFailed: it records a terminal failure outcome.
// Not to be confused with applyFailedAttempt/recordFailedAttempt, which record the
// failure of a single attempt that may still be retried.
func (a *Activity) applyFailed(ctx chasm.MutableContext, event failedEvent) error {
	return a.recordTerminalOutcome(ctx, CloseEvent{
		Type: enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, Identity: event.req.GetFailedRequest().GetIdentity(),
	}, func(ctx chasm.MutableContext) error {
		req := event.req.GetFailedRequest()
		a.Outcome.Get(ctx).RetryState = event.retryState

		// A worker may respond failed without a Failure. Synthesize a generic terminal failure so
		// the closed activity still exposes a consumable outcome; otherwise PollActivityExecution
		// returns a nil outcome and a client cannot tell the closed activity apart from one that
		// simply has no result yet, and polls forever. (Workflow activities tolerate a nil failure
		// because the SDK wraps the failed history event in an ActivityError; a standalone activity
		// returns the raw outcome with no such wrapper.)
		failure := req.GetFailure()
		if failure == nil {
			failure = &failurepb.Failure{Message: "activity task failed without failure details"}
		}

		if err := a.recordFailedAttempt(ctx, 0, activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED, failure, ctx.Now(a), true); err != nil {
			return err
		}

		a.emitOnFailedMetrics(ctx, event.baseHandler, event.enrichedHandler, req.GetFailure())

		return nil
	})
}

func (a *Activity) applyTerminated(ctx chasm.MutableContext, event terminateEvent) error {
	return a.recordTerminalOutcome(ctx, CloseEvent{
		Type: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, Identity: event.request.Identity,
	}, func(ctx chasm.MutableContext) error {
		a.TerminateState = &activitypb.ActivityTerminateState{
			RequestId: event.request.RequestID,
		}
		outcome := a.Outcome.Get(ctx)
		failure := &failurepb.Failure{
			Message: event.request.Reason,
			FailureInfo: &failurepb.Failure_TerminatedFailureInfo{
				TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{
					Identity: event.request.Identity,
				},
			},
		}
		outcome.Variant = &activitypb.ActivityOutcome_Failed_{
			Failed: &activitypb.ActivityOutcome_Failed{
				Failure: failure,
			},
		}

		a.emitOnTerminatedMetrics(event.metricsHandler)

		return nil
	})
}

func (a *Activity) applyCancelRequested(ctx chasm.MutableContext, req *workflowservice.RequestCancelActivityExecutionRequest) error {
	a.CancelState = &activitypb.ActivityCancelState{
		Identity:    req.GetIdentity(),
		RequestId:   req.GetRequestId(),
		Reason:      req.GetReason(),
		RequestTime: timestamppb.New(ctx.Now(a)),
	}
	// Cancel takes precedence over a pending reset so clear its deferred intents
	a.ResetRestoreOptions = false
	a.ResetShouldClearHeartbeat = false

	return nil
}

func (a *Activity) applyCanceled(ctx chasm.MutableContext, event cancelEvent) error {
	return a.recordTerminalOutcome(ctx, CloseEvent{
		Type: enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, Identity: event.identity,
		ImmediateCancellation: event.fromStatus == activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED || event.fromStatus == activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED,
	}, func(ctx chasm.MutableContext) error {
		outcome := a.Outcome.Get(ctx)
		failure := &failurepb.Failure{
			Message: "Activity canceled",
			FailureInfo: &failurepb.Failure_CanceledFailureInfo{
				CanceledFailureInfo: &failurepb.CanceledFailureInfo{
					Details:  event.details,
					Identity: a.GetCancelState().GetIdentity(),
				},
			},
		}
		outcome.Variant = &activitypb.ActivityOutcome_Failed_{
			Failed: &activitypb.ActivityOutcome_Failed{
				Failure: failure,
			},
		}

		a.emitOnCanceledMetrics(ctx, event.metricsHandler, event.fromStatus)

		return nil
	})
}

func (a *Activity) applyTimedOut(ctx chasm.MutableContext, event timeoutEvent) error {
	timeoutType := event.timeoutType

	return a.recordTerminalOutcome(ctx, CloseEvent{Type: enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT}, func(ctx chasm.MutableContext) error {
		a.Outcome.Get(ctx).RetryState = event.retryState
		priorAttemptFailure := a.LastAttempt.Get(ctx).GetLastFailureDetails().GetFailure()
		var err error
		switch timeoutType {
		case enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
			enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE:
			err = a.recordScheduleToStartOrCloseTimeoutFailure(
				ctx,
				timeoutType,
				fmt.Sprintf(common.FailureReasonActivityTimeout, timeoutType.String()),
				priorAttemptFailure,
			)
		case enumspb.TIMEOUT_TYPE_START_TO_CLOSE, enumspb.TIMEOUT_TYPE_HEARTBEAT,
			enumspb.TIMEOUT_TYPE_START_TO_HANDOFF, enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE:
			failure := createActivityTimeoutFailure(timeoutType)
			failure.GetTimeoutFailureInfo().LastHeartbeatDetails = a.lastHeartbeatDetails(ctx)
			failure.Cause = priorAttemptFailure
			err = a.recordFailedAttempt(ctx, 0, activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED, failure, ctx.Now(a), true)
		default:
			err = fmt.Errorf("unhandled activity timeout: %v", timeoutType)
		}
		if err != nil {
			return err
		}

		// The timeout type identifies what expired; the retry state explains why it won't retry.
		// Convert only attempt/phase timeouts whose retries cannot fit before schedule-to-close.
		retryPreventedByScheduleToClose := event.retryState == enumspb.RETRY_STATE_TIMEOUT &&
			retrypolicy.IsRetryableTimeout(timeoutType, nil)
		if retryPreventedByScheduleToClose {
			if err := a.recordScheduleToStartOrCloseTimeoutFailure(
				ctx,
				enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
				common.FailureReasonActivityRetryScheduleToCloseTimeout,
				priorAttemptFailure,
			); err != nil {
				return err
			}
		}

		a.emitOnTimedOutMetrics(event.metricsHandler, timeoutType)

		return nil
	})
}

func (a *Activity) applyPaused(ctx chasm.MutableContext, event pauseEvent) error {
	a.recordPauseState(ctx, event)
	attempt := a.LastAttempt.Get(ctx)
	attempt.Stamp++
	a.clearHandoffStartToCloseState(ctx)
	return nil
}

// applyPauseRequested is the body of TransitionPauseRequested: it records the pause
// request. Unlike applyPaused it does not bump the attempt stamp, because the worker
// remains in charge of the attempt and its StartToClose and Heartbeat tasks must stay
// valid.
func (a *Activity) applyPauseRequested(ctx chasm.MutableContext, event pauseEvent) error {
	a.recordPauseState(ctx, event)
	return nil
}

func (a *Activity) applyUnpaused(
	ctx chasm.MutableContext,
	event unpauseEvent,
) error {
	attempt := a.LastAttempt.Get(ctx)
	dispatchTime := a.unpauseDispatchTime(ctx, event)
	attempt.DispatchTime = timestamppb.New(dispatchTime)

	attempt.Stamp++
	if timeout := a.GetScheduleToStartTimeout().AsDuration(); timeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{ScheduledTime: dispatchTime.Add(timeout)},
			&activitypb.ScheduleToStartTimeoutTask{Stamp: attempt.GetStamp()})
	}
	ctx.AddTask(
		a,
		chasm.TaskAttributes{ScheduledTime: dispatchTime},
		a.newActivityDispatchTask(ctx))
	return nil
}

// applyFailedAttempt records the failure and advances the activity or handoff attempt counter.
// It handles both active attempts and start-to-close expiry during handoff retry backoff or queue wait.
func (a *Activity) applyFailedAttempt(ctx chasm.MutableContext, event rescheduleEvent) error {
	attempt := a.LastAttempt.Get(ctx)
	nextActivityAttempt, nextHandoffAttempt, err := nextRetryCounts(a.GetHandoffOptions() != nil, event.retryType, attempt.GetCount(), attempt.GetHandoffState().GetCount())
	if err != nil {
		return err
	}

	attempt.Count = nextActivityAttempt
	attempt.Stamp++
	attempt.PendingRetryType = event.retryType
	if a.GetHandoffOptions() != nil {
		attempt.HandoffState.Count = nextHandoffAttempt
	}

	return a.recordFailedAttempt(ctx, event.retryInterval, event.retryIntervalSource, event.failure, ctx.Now(a), false)
}

func (a *Activity) applyReset(ctx chasm.MutableContext, event resetEvent) error {
	a.clearHandoffState()
	a.resetHandoffAttempt(ctx)

	attempt := a.LastAttempt.Get(ctx)
	attempt.Count = 1
	attempt.Stamp++
	attempt.CurrentRetryInterval = nil
	attempt.CurrentRetryIntervalSource = activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED
	if event.req.GetResetHeartbeat() {
		a.clearHeartbeatDetails(ctx)
	}
	dispatchTime := a.dispatchTimeRespectingStartDelay(event.resetTime)
	attempt.DispatchTime = timestamppb.New(dispatchTime)
	if timeout := a.GetScheduleToStartTimeout().AsDuration(); timeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{ScheduledTime: dispatchTime.Add(timeout)},
			&activitypb.ScheduleToStartTimeoutTask{Stamp: attempt.GetStamp()},
		)
	}
	ctx.AddTask(
		a,
		chasm.TaskAttributes{ScheduledTime: dispatchTime},
		a.newActivityDispatchTask(ctx),
	)
	a.emitOnResetMetrics(event.metricsHandler)
	return nil
}

func (a *Activity) applyResetAttemptFailedToPaused(ctx chasm.MutableContext, event rescheduleEvent) error {
	a.clearHandoffState()

	attempt := a.LastAttempt.Get(ctx)
	a.ResetShouldPause = false
	a.applyDeferredOptionRestore(ctx)
	a.applyDeferredHeartbeatClear(ctx)
	attempt.Count = 1
	attempt.Stamp++
	a.resetHandoffAttempt(ctx)
	if err := a.recordFailedAttempt(ctx, event.retryInterval, event.retryIntervalSource, event.failure, ctx.Now(a), false); err != nil {
		return err
	}
	// Reset discards the retry backoff
	attempt.CurrentRetryInterval = nil
	attempt.CurrentRetryIntervalSource = activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED
	attempt.DispatchTime = nil
	return nil
}

func (a *Activity) applyResetAttemptFailedToScheduled(ctx chasm.MutableContext, event rescheduleEvent) error {
	a.clearHandoffState()

	attempt := a.LastAttempt.Get(ctx)
	currentTime := ctx.Now(a)

	a.ResetShouldPause = false
	a.applyDeferredOptionRestore(ctx)
	a.applyDeferredHeartbeatClear(ctx)

	attempt.Count = 1
	attempt.Stamp++
	a.resetHandoffAttempt(ctx)

	if err := a.recordFailedAttempt(ctx, event.retryInterval, event.retryIntervalSource, event.failure, currentTime, false); err != nil {
		return err
	}
	// Reset discards the retry backoff
	attempt.CurrentRetryInterval = nil
	attempt.CurrentRetryIntervalSource = activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED

	dispatchTime := a.dispatchTimeRespectingStartDelay(currentTime)
	attempt.DispatchTime = timestamppb.New(dispatchTime)
	if timeout := a.GetScheduleToStartTimeout().AsDuration(); timeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{
				ScheduledTime: dispatchTime.Add(timeout),
			},
			&activitypb.ScheduleToStartTimeoutTask{
				Stamp: attempt.GetStamp(),
			})
	}
	ctx.AddTask(
		a,
		chasm.TaskAttributes{
			ScheduledTime: dispatchTime,
		},
		a.newActivityDispatchTask(ctx))

	return nil
}
