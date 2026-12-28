package workflow

import (
	"context"
	"errors"
	"math/rand"
	"time"

	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow/matcher"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ActivityTaskQueue returns where an activity is dispatched. A workflow-session activity goes to the
// worker the workflow is bound to; with no binding (the workflow was unbound), it falls back to its normal queue.
// When the location changes later, the move reschedules the activity.
func ActivityTaskQueue(ms historyi.MutableState, ai *persistencespb.ActivityInfo) *taskqueuepb.TaskQueue {
	normalQueue := &taskqueuepb.TaskQueue{Name: ai.TaskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	if ai.GetSessionState().GetWorkflowSession() == nil {
		return normalQueue
	}
	workerQueue := ms.SessionWorkerQueue()
	if workerQueue == "" {
		// Not dispatched while unbound (see WaitsForSessionBinding); kept as a safe default.
		return normalQueue
	}
	return &taskqueuepb.TaskQueue{Name: workerQueue, Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: ai.TaskQueue}
}

// WaitsForSessionBinding reports whether the activity follows the workflow's session while the workflow is not bound
// to a worker. Such an activity is not dispatched: a session worker starting a workflow task binds the workflow and
// reissues it.
func WaitsForSessionBinding(ms historyi.MutableState, ai *persistencespb.ActivityInfo) bool {
	return ai.GetSessionState().GetWorkflowSession() != nil && ms.SessionWorkerQueue() == ""
}

func GetActivityState(ai *persistencespb.ActivityInfo) enumspb.PendingActivityState {
	if ai.CancelRequested {
		return enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
	}
	if ai.StartedEventId != common.EmptyEventID {
		return enumspb.PENDING_ACTIVITY_STATE_STARTED
	}
	return enumspb.PENDING_ACTIVITY_STATE_SCHEDULED
}

// activityPendingRetry returns true if an activity has failed
// and retry has scheduled but not yet started
func activityPendingRetry(ai *persistencespb.ActivityInfo) bool {
	return GetActivityState(ai) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED &&
		!ai.Paused &&
		ai.HasRetryPolicy &&
		ai.Attempt > 1
}

// ClearActivityStartedState resets the per-attempt "started" fields on an ActivityInfo.
// Called when an activity leaves the started state (retry, pause, etc.) so that stale
// values from the previous attempt don't leak into the next one.
func ClearActivityStartedState(ai *persistencespb.ActivityInfo) {
	ai.StartedEventId = common.EmptyEventID
	ai.StartVersion = common.EmptyVersion
	ai.RequestId = ""
	ai.StartedTime = nil
	ai.StartedClock = nil
	ai.Limiters = nil
	ai.HandedOff = false
}

func UpdateActivityInfoForRetries(
	ai *persistencespb.ActivityInfo,
	version int64,
	attempt int32,
	failure *failurepb.Failure,
	nextScheduledTime *timestamppb.Timestamp,
	isActivityRetryStampIncrementEnabled bool,
) {
	previousAttempt := ai.Attempt
	ai.Attempt = attempt
	ai.Version = version
	ai.ScheduledTime = nextScheduledTime
	ClearActivityStartedState(ai)
	// Mark per-attempt timers for recreation.
	ai.TimerTaskStatus &^= TimerTaskStatusCreatedPerAttempt
	ai.RetryLastWorkerIdentity = ai.StartedIdentity
	ai.RetryLastFailure = failure
	// this flag means the user resets the activity with "--reset-heartbeat" flag
	// server sends heartbeat details to the worker with the new activity attempt
	// if the current attempt was still running - worker can still send new heartbeats, and even complete the activity
	// so for the current activity attempt server continue to accept the heartbeats, but reset it for the new attempt
	if ai.ResetHeartbeats {
		ai.LastHeartbeatDetails = nil
		ai.LastHeartbeatUpdateTime = nil
	}

	if ai.ActivityReset {
		ai.HandoffTime = nil
	}

	ai.ActivityReset = false
	ai.ResetHeartbeats = false

	if isActivityRetryStampIncrementEnabled && attempt > previousAttempt {
		ai.Stamp++
	}
}

func GetPendingActivityInfo(
	ctx context.Context, // only used as a passthrough to GetActivityType
	mutableState historyi.MutableState,
	ai *persistencespb.ActivityInfo,
) (*workflowpb.PendingActivityInfo, error) {
	chasmWorkflow, chasmContext, err := chasmWorkflowForActivityOwnership(ctx, mutableState)
	if err != nil {
		return nil, err
	}
	if chasmWorkflow != nil && chasmWorkflow.HasActivity(ai.ScheduledEventId) {
		info := chasmWorkflow.PendingActivityInfo(chasmContext, ai.ScheduledEventId, ai.ActivityId)
		// A cancellation in ActivityInfo takes precedence over the CHASM activity state.
		if ai.GetCancelRequested() {
			info.State = enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
		}
		if info.GetPaused() && ai.GetPauseInfo() != nil {
			info.PauseInfo = activityPauseInfo(mutableState, ai)
		}

		return info, nil
	}

	now := mutableState.Now().UTC()

	p := &workflowpb.PendingActivityInfo{
		ActivityId:                  ai.ActivityId,
		LastWorkerDeploymentVersion: ai.LastWorkerDeploymentVersion,
		LastDeploymentVersion:       ai.LastDeploymentVersion,
		Priority:                    ai.Priority,
	}
	if ai.GetUseWorkflowBuildIdInfo() != nil {
		p.AssignedBuildId = &workflowpb.PendingActivityInfo_UseWorkflowBuildId{UseWorkflowBuildId: &emptypb.Empty{}}
	} else if ai.GetLastIndependentlyAssignedBuildId() != "" {
		p.AssignedBuildId = &workflowpb.PendingActivityInfo_LastIndependentlyAssignedBuildId{
			LastIndependentlyAssignedBuildId: ai.GetLastIndependentlyAssignedBuildId(),
		}
	}

	p.State = GetActivityState(ai)
	// Activities without handoff options can still report handoff for visibility.
	p.HandedOff = ai.GetHandedOff()
	p.HandoffTime = ai.GetHandoffTime()
	if p.State == enumspb.PENDING_ACTIVITY_STATE_STARTED && ai.GetHandedOff() {
		p.State = enumspb.PENDING_ACTIVITY_STATE_HANDED_OFF
	}

	p.LastAttemptCompleteTime = ai.LastAttemptCompleteTime
	if !ai.HasRetryPolicy {
		p.NextAttemptScheduleTime = nil
	} else {
		p.Attempt = ai.Attempt
		if p.State == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			scheduledTime := ai.ScheduledTime.AsTime()
			if now.Before(scheduledTime) && !ai.Paused {
				// waiting for the retry to be dispatched to Matching
				p.NextAttemptScheduleTime = ai.ScheduledTime
				currentRetryDuration := p.NextAttemptScheduleTime.AsTime().Sub(p.LastAttemptCompleteTime.AsTime())
				p.CurrentRetryInterval = durationpb.New(currentRetryDuration)
			} else {
				// retry has been dispatched to Matching, or the activity is paused so no dispatch will occur
				p.NextAttemptScheduleTime = nil
				p.CurrentRetryInterval = nil
			}
		}
	}
	p.Attempt = max(p.Attempt, 1)
	p.Paused = ai.Paused

	if ai.LastHeartbeatUpdateTime != nil && !ai.LastHeartbeatUpdateTime.AsTime().IsZero() {
		p.LastHeartbeatTime = ai.LastHeartbeatUpdateTime
		p.HeartbeatDetails = ai.LastHeartbeatDetails
	}

	p.ActivityType, err = mutableState.GetActivityType(ctx, ai)
	if err != nil {
		return nil, err
	}

	p.ScheduledTime = ai.ScheduledTime
	p.LastStartedTime = ai.StartedTime
	p.LastWorkerIdentity = ai.StartedIdentity
	if ai.HasRetryPolicy {
		p.ExpirationTime = ai.RetryExpirationTime
		p.MaximumAttempts = ai.RetryMaximumAttempts
		p.LastFailure = ai.RetryLastFailure
		if p.LastWorkerIdentity == "" && ai.RetryLastWorkerIdentity != "" {
			p.LastWorkerIdentity = ai.RetryLastWorkerIdentity
		}
	}

	if ai.Paused {
		// adjust activity state for paused activities
		if p.State == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			// this state means activity is not running on the worker
			// if activity is paused on server and not running on worker - mark it as PAUSED
			p.State = enumspb.PENDING_ACTIVITY_STATE_PAUSED
		} else if p.State == enumspb.PENDING_ACTIVITY_STATE_STARTED || p.State == enumspb.PENDING_ACTIVITY_STATE_HANDED_OFF {
			// this state means activity is running on the worker
			// if activity is paused on server, but still running on worker - mark it as PAUSE_REQUESTED
			p.State = enumspb.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED
		} // if state is CANCEL_REQUESTEd - it is not modified

		p.PauseInfo = activityPauseInfo(mutableState, ai)
	}

	p.ActivityOptions = &activitypb.ActivityOptions{
		TaskQueue: &taskqueuepb.TaskQueue{
			// we may need to return sticky task queue name here
			Name:       ai.TaskQueue,
			NormalName: ai.TaskQueue,
		},
		ScheduleToCloseTimeout: ai.ScheduleToCloseTimeout,
		ScheduleToStartTimeout: ai.ScheduleToStartTimeout,
		StartToCloseTimeout:    ai.StartToCloseTimeout,
		HeartbeatTimeout:       ai.HeartbeatTimeout,
		Priority:               ai.Priority,

		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    ai.RetryInitialInterval,
			BackoffCoefficient: ai.RetryBackoffCoefficient,
			MaximumInterval:    ai.RetryMaximumInterval,
			MaximumAttempts:    ai.RetryMaximumAttempts,
		},
	}

	return p, nil
}

func GetNextScheduledTime(ai *persistencespb.ActivityInfo) time.Time {
	// there are two possible cases:
	// * this is the first time activity was scheduled
	//  * in this case we should use current schedule time
	// * this is a retry
	//  * next scheduled time will be calculated, based on the retry policy and last time when activity was completed

	nextScheduledTime := ai.ScheduledTime.AsTime()
	if ai.Attempt > 1 {
		// calculate new schedule time
		interval := backoff.ExponentialBackoffAlgorithm(ai.RetryInitialInterval, ai.RetryBackoffCoefficient, ai.Attempt)

		if ai.RetryMaximumInterval.AsDuration() != 0 && (interval <= 0 || interval > ai.RetryMaximumInterval.AsDuration()) {
			interval = ai.RetryMaximumInterval.AsDuration()
		}

		if interval > 0 {
			nextScheduledTime = ai.LastAttemptCompleteTime.AsTime().Add(interval)
		}
	}
	return nextScheduledTime
}

func PauseActivity(
	ctx context.Context,
	mutableState historyi.MutableState,
	activityId string,
	pauseInfo *persistencespb.ActivityInfo_PauseInfo,
) error {
	if !mutableState.IsWorkflowExecutionRunning() {
		return consts.ErrWorkflowCompleted
	}

	ai, activityFound := mutableState.GetActivityByActivityID(activityId)

	if !activityFound {
		return consts.ErrActivityNotFound
	}

	wf, workflowContext, err := mutableState.ChasmWorkflowForActivity(ctx, ai.ScheduledEventId)
	if err != nil {
		return err
	}

	if wf != nil {
		// The child keeps the request ID for deduplication even after unpause.
		// The workflow keeps manual and rule-based pause details only while paused.
		err := wf.PauseActivity(workflowContext, ai.GetScheduledEventId(), pauseInfo.GetRequestId())
		if err != nil {
			return err
		}

		if ai.GetPaused() || !wf.IsActivityPaused(workflowContext, ai.GetScheduledEventId()) {
			return nil // Replay of an existing pause or a pause that has since been lifted.
		}

		return mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			info.Paused = true
			info.PauseInfo = &persistencespb.ActivityInfo_PauseInfo{
				PauseTime: pauseInfo.GetPauseTime(),
				PausedBy:  pauseInfo.GetPausedBy(),
			}
			return nil
		})
	}

	if ai.Paused {
		if ai.GetPauseInfo().GetRequestId() == pauseInfo.GetRequestId() {
			return nil
		}
		return serviceerror.NewFailedPrecondition("activity is already paused")
	}

	return mutableState.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		// note - we are not increasing the stamp of the activity if it is running.
		// this is because if activity is actually running we should let it finish
		if GetActivityState(activityInfo) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			activityInfo.Stamp++
		}
		activityInfo.Paused = true
		activityInfo.PauseInfo = pauseInfo
		return nil
	})
}

func ResetActivity(
	ctx context.Context,
	mutableState historyi.MutableState,
	activityID string,
	resetHeartbeats bool,
	keepPaused bool,
	resetOptions bool,
	jitter time.Duration,
	identity, requestID string,
) error {
	if !mutableState.IsWorkflowExecutionRunning() {
		return consts.ErrWorkflowCompleted
	}
	ai, activityFound := mutableState.GetActivityByActivityID(activityID)

	if !activityFound {
		return consts.ErrActivityNotFound
	}

	chasmWorkflow, chasmContext, err := mutableState.ChasmWorkflowForActivity(ctx, ai.GetScheduledEventId())
	if err != nil {
		return err
	}
	if chasmWorkflow != nil {
		err := chasmWorkflow.ResetActivity(chasmContext, ai.GetScheduledEventId(), &workflowservice.ResetActivityExecutionRequest{
			Namespace:              mutableState.GetNamespaceEntry().Name().String(),
			ActivityId:             activityID,
			Identity:               identity,
			RequestId:              requestID,
			KeepPaused:             keepPaused,
			ResetHeartbeat:         resetHeartbeats,
			RestoreOriginalOptions: resetOptions,
			Jitter:                 durationpb.New(jitter),
		})
		if err != nil {
			return err
		}
		return mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			info.Paused = chasmWorkflow.IsActivityPaused(chasmContext, ai.GetScheduledEventId())
			if !info.GetPaused() {
				info.PauseInfo = nil
			}
			return nil
		})
	}

	var originalOptions *historypb.ActivityTaskScheduledEventAttributes
	if resetOptions {
		event, err := mutableState.GetActivityScheduledEvent(ctx, ai.ScheduledEventId)
		if err != nil {
			if errors.Is(err, ErrMissingActivityScheduledEvent) {
				return serviceerror.NewInvalidArgumentf("ActivityTaskScheduledEvent not found, %v", err)
			}
			return err
		}
		attrs, ok := event.Attributes.(*historypb.HistoryEvent_ActivityTaskScheduledEventAttributes)
		if !ok {
			return serviceerror.NewInvalidArgument("ActivityTaskScheduledEvent is invalid")
		}
		if attrs == nil || attrs.ActivityTaskScheduledEventAttributes == nil {
			return serviceerror.NewInvalidArgument("ActivityTaskScheduledEvent is incomplete")
		}

		originalOptions = attrs.ActivityTaskScheduledEventAttributes
		if originalOptions.GetHandoffOptions() != nil {
			return serviceerror.NewInvalidArgument("cannot restore handoff options for a legacy activity")
		}
	}

	return mutableState.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, ms historyi.MutableState) error {
		wasPaused := activityInfo.Paused

		// reset the number of attempts
		activityInfo.Attempt = 1
		activityInfo.ActivityReset = true
		if resetHeartbeats {
			activityInfo.ResetHeartbeats = true
		}

		if resetOptions {
			// update activity info with new options
			activityInfo.TaskQueue = originalOptions.TaskQueue.Name
			activityInfo.ScheduleToCloseTimeout = originalOptions.ScheduleToCloseTimeout
			activityInfo.ScheduleToStartTimeout = originalOptions.ScheduleToStartTimeout
			activityInfo.StartToCloseTimeout = originalOptions.StartToCloseTimeout
			activityInfo.HeartbeatTimeout = originalOptions.HeartbeatTimeout
			activityInfo.RetryMaximumInterval = originalOptions.RetryPolicy.MaximumInterval
			activityInfo.RetryBackoffCoefficient = originalOptions.RetryPolicy.BackoffCoefficient
			activityInfo.RetryInitialInterval = originalOptions.RetryPolicy.InitialInterval
			activityInfo.RetryMaximumAttempts = originalOptions.RetryPolicy.MaximumAttempts

			// move forward activity version
			activityInfo.Stamp++

			// invalidate timers
			activityInfo.TimerTaskStatus = TimerTaskStatusNone
		}

		if wasPaused && !keepPaused {
			unpauseActivityInfo(activityInfo)
		}

		// With no running task, reset applies immediately even if the activity stays paused.
		if activityInfo.StartedEventId == common.EmptyEventID {
			activityInfo.HandoffTime = nil
		}

		// if activity is running, or it remains paused, we don't need to schedule a new run
		if GetActivityState(activityInfo) == enumspb.PENDING_ACTIVITY_STATE_STARTED || activityInfo.Paused {
			return nil
		}

		// unpauseActivityInfo already incremented the activity stamp.
		if !wasPaused {
			activityInfo.Stamp++
		}

		// if activity is not running - we need to regenerate the retry task as schedule activity immediately
		if GetActivityState(activityInfo) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			// we reset heartbeat was requested we also should reset heartbeat details and timer
			if resetHeartbeats {
				ai.LastHeartbeatDetails = nil
				ai.LastHeartbeatUpdateTime = nil
			}

			scheduleTime := ms.Now().UTC()
			if jitter != 0 {
				randomOffset := time.Duration(rand.Int63n(int64(jitter)))
				scheduleTime = scheduleTime.Add(randomOffset)
			}
			if err := ms.RegenerateActivityRetryTask(ai, scheduleTime); err != nil {
				return err
			}
		}

		return nil
	})
}

func unpauseActivityInfo(ai *persistencespb.ActivityInfo) {
	ai.Paused = false
	ai.PauseInfo = nil
	ai.Stamp++

	// Timer tasks can be dropped while paused without clearing this mask. Clear all
	// bits so transaction close recreates the earliest timer. This can create duplicate
	// timer tasks, but after one processes the timeout, the others become no-ops.
	ai.TimerTaskStatus = TimerTaskStatusNone
}

func UnpauseActivity(
	ctx context.Context,
	mutableState historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	resetAttempts bool,
	resetHeartbeat bool,
	jitter time.Duration,
	identity, reason, requestID string,
) error {
	chasmWorkflow, chasmContext, err := mutableState.ChasmWorkflowForActivity(ctx, ai.GetScheduledEventId())
	if err != nil {
		return err
	}
	if chasmWorkflow != nil {
		if resetAttempts || resetHeartbeat {
			return serviceerror.NewInvalidArgument("reset attempts and reset heartbeat are not supported when unpausing a CHASM activity")
		}
		err := chasmWorkflow.UnpauseActivity(chasmContext, ai.GetScheduledEventId(), &workflowservice.UnpauseActivityExecutionRequest{
			Namespace:  mutableState.GetNamespaceEntry().Name().String(),
			ActivityId: ai.GetActivityId(),
			Identity:   identity,
			Reason:     reason,
			RequestId:  requestID,
			Jitter:     durationpb.New(jitter),
		})
		if err != nil {
			return err
		}
		return mutableState.UpdateActivity(ai.GetScheduledEventId(), func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			info.Paused = chasmWorkflow.IsActivityPaused(chasmContext, ai.GetScheduledEventId())
			if !info.GetPaused() {
				info.PauseInfo = nil
			}
			return nil
		})
	}
	if err := mutableState.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, ms historyi.MutableState) error {
		unpauseActivityInfo(activityInfo)

		if resetAttempts {
			activityInfo.Attempt = 1
		}
		if resetHeartbeat {
			activityInfo.LastHeartbeatDetails = nil
			activityInfo.LastHeartbeatUpdateTime = nil
		}

		// if activity is not running - we need to regenerate the retry task as schedule activity immediately
		if GetActivityState(ai) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			scheduleTime := ms.Now().UTC()
			if jitter != 0 {
				randomOffset := time.Duration(rand.Int63n(int64(jitter)))
				scheduleTime = scheduleTime.Add(randomOffset)
			}
			if err := ms.RegenerateActivityRetryTask(ai, scheduleTime); err != nil {
				return err
			}
		}

		return nil
	}); err != nil {
		return err
	}

	return nil
}

func UnpauseActivityWithResume(
	mutableState historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	scheduleNewRun bool,
	jitter time.Duration,
) (*historyservice.UnpauseActivityResponse, error) {

	if err := mutableState.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, ms historyi.MutableState) error {
		unpauseActivityInfo(activityInfo)

		// regenerate the retry task if needed
		if GetActivityState(ai) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			if err := regenerateActivityRetryTask(activityInfo, scheduleNewRun, jitter, ms); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return &historyservice.UnpauseActivityResponse{}, nil
}

func UnpauseActivityWithReset(
	mutableState historyi.MutableState,
	ai *persistencespb.ActivityInfo,
	scheduleNewRun bool,
	resetHeartbeats bool,
	jitter time.Duration,
) (*historyservice.UnpauseActivityResponse, error) {
	if err := mutableState.UpdateActivity(ai.ScheduledEventId, func(activityInfo *persistencespb.ActivityInfo, ms historyi.MutableState) error {
		unpauseActivityInfo(activityInfo)

		// reset the number of attempts
		activityInfo.Attempt = 1

		if needRegenerateRetryTask(activityInfo, scheduleNewRun) {
			if err := regenerateActivityRetryTask(activityInfo, scheduleNewRun, jitter, ms); err != nil {
				return err
			}
		}

		if resetHeartbeats {
			activityInfo.LastHeartbeatDetails = nil
			activityInfo.LastHeartbeatUpdateTime = nil
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return &historyservice.UnpauseActivityResponse{}, nil
}

func regenerateActivityRetryTask(
	activityInfo *persistencespb.ActivityInfo,
	scheduleNewRun bool,
	jitter time.Duration,
	ms historyi.MutableState,
) error {
	scheduleTime := activityInfo.ScheduledTime.AsTime()
	if scheduleNewRun {
		scheduleTime = ms.Now().UTC()
		if jitter != 0 {
			randomOffset := time.Duration(rand.Int63n(int64(jitter)))
			scheduleTime = scheduleTime.Add(randomOffset)
		}
	}
	return ms.RegenerateActivityRetryTask(activityInfo, scheduleTime)
}

func needRegenerateRetryTask(ai *persistencespb.ActivityInfo, scheduleNewRun bool) bool {
	// if activity is Paused - we don't need to do anything
	if ai.Paused {
		return false
	}

	if scheduleNewRun {
		// we need to always regenerate the retry task if scheduleNewRun flag is provided
		// but for a different reasons.
		// if activity is waiting to start - to prevent old retry from executing
		// if activity is running - to prevent the current running activity from finishing
		return true
	}

	if GetActivityState(ai) == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
		// activity is waiting to start, scheduleNewRun flag is NOT provided
		// in this case we still need to increase the Stamp
		// this is because we reset the number of attempts, and this will prevent old retry from executing
		// we also need to start the activity immediately - no reason to wait
		// we still need to increase the stamp in case the number of attempts doesn't change
		return true
	}

	// activity is running, scheduleNewRun flag is NOT provided
	// in this case we don't need to do anything
	return false
}

func MatchWorkflowRule(
	executionInfo *persistencespb.WorkflowExecutionInfo,
	executionState *persistencespb.WorkflowExecutionState,
	ai *persistencespb.ActivityInfo,
	rule *rulespb.WorkflowRuleSpec,
) (bool, error) {
	// match visibility query
	visibilityQuery := rule.GetVisibilityQuery()
	if visibilityQuery != "" {
		match, err := matcher.MatchMutableState(executionInfo, executionState, rule.GetVisibilityQuery())
		if err != nil || !match {
			return false, err
		}
	}

	// match activity query
	activityTrigger := rule.GetActivityStart()
	if activityTrigger == nil {
		return false, nil
	}

	return matcher.MatchActivity(ai, activityTrigger.GetPredicate())
}

func activityPauseInfo(
	mutableState historyi.MutableState,
	ai *persistencespb.ActivityInfo,
) *workflowpb.PendingActivityInfo_PauseInfo {
	var info *workflowpb.PendingActivityInfo_PauseInfo
	if ai.PauseInfo != nil {
		info = &workflowpb.PendingActivityInfo_PauseInfo{
			PauseTime: ai.PauseInfo.PauseTime,
		}
		if ai.PauseInfo.GetManual() != nil {
			info.PausedBy = &workflowpb.PendingActivityInfo_PauseInfo_Manual_{
				Manual: &workflowpb.PendingActivityInfo_PauseInfo_Manual{
					Identity: ai.PauseInfo.GetManual().Identity,
					Reason:   ai.PauseInfo.GetManual().Reason,
				},
			}
		} else {
			ruleID := ai.PauseInfo.GetRuleId()
			info.PausedBy = &workflowpb.PendingActivityInfo_PauseInfo_Rule_{
				Rule: &workflowpb.PendingActivityInfo_PauseInfo_Rule{
					RuleId: ruleID,
				},
			}
			rule, ok := mutableState.GetNamespaceEntry().GetWorkflowRule(ruleID)
			if ok {
				info.PausedBy.(*workflowpb.PendingActivityInfo_PauseInfo_Rule_).Rule.Identity = rule.CreatedByIdentity
				info.PausedBy.(*workflowpb.PendingActivityInfo_PauseInfo_Rule_).Rule.Reason = rule.Description
			}
		}
	}

	return info
}

// IsChasmOwnedActivity reports whether the workflow's CHASM component contains the activity.
func IsChasmOwnedActivity(ctx context.Context, mutableState historyi.MutableState, scheduledEventID int64) (bool, error) {
	chasmWorkflow, _, err := chasmWorkflowForActivityOwnership(ctx, mutableState)
	if err != nil || chasmWorkflow == nil {
		return false, err
	}

	return chasmWorkflow.HasActivity(scheduledEventID), nil
}

func chasmWorkflowForActivityOwnership(ctx context.Context, mutableState historyi.MutableState) (*chasmworkflow.Workflow, chasm.Context, error) {
	if !mutableState.ChasmEnabled() {
		return nil, nil, nil
	}
	wf, chasmCtx, err := mutableState.ChasmWorkflowComponentReadOnly(ctx)
	if err == nil {
		return wf, chasmCtx, nil
	}
	if _, ok := errors.AsType[serviceerror.ServiceError](err); ok {
		return nil, nil, err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, nil, err
	}
	if _, ok := errors.AsType[*serialization.DeserializationError](err); ok {
		return nil, nil, serviceerror.NewDataLoss(err.Error())
	}
	if _, ok := errors.AsType[*serialization.SerializationError](err); ok {
		return nil, nil, serviceerror.NewDataLoss(err.Error())
	}
	return nil, nil, serviceerror.NewInternalf("load workflow component for activity ownership: %v", err)
}

// ChasmWorkflowForActivity returns the parent workflow component if CHASM manages the activity.
func (ms *MutableStateImpl) ChasmWorkflowForActivity(
	ctx context.Context,
	scheduledEventID int64,
) (*chasmworkflow.Workflow, chasm.MutableContext, error) {
	owned, err := IsChasmOwnedActivity(ctx, ms, scheduledEventID)
	if err != nil {
		return nil, nil, err
	}
	if !owned {
		return nil, nil, nil
	}

	chasmWorkflow, chasmContext, err := ms.ChasmWorkflowComponent(ctx)
	if err != nil {
		return nil, nil, err
	}

	return chasmWorkflow, chasmContext, nil
}

// RecordWorkflowActivityEvent records workflow history in the same transaction as CHASM activity state changes.
func (ms *MutableStateImpl) RecordWorkflowActivityEvent(_ context.Context, event chasm.WorkflowActivityEvent) error {
	ai, ok := ms.GetActivityInfo(event.ScheduledEventID)
	if !ok {
		return serviceerror.NewNotFound("activity task not found")
	}

	attempt := event.Attempt

	err := ms.UpdateActivity(event.ScheduledEventID, func(ai *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		ai.Attempt = attempt.Attempt
		ai.RequestId = attempt.RequestID
		ai.StartedTime = attempt.StartedTime
		if attempt.StartedTime == nil {
			ai.StartedEventId = common.EmptyEventID
			ai.StartVersion = common.EmptyVersion
			ai.StartedClock = nil
		}

		// Later worker reports can change LastWorkerIdentity; history keeps the pickup identity.
		if event.Type == enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED {
			ai.StartedIdentity = attempt.WorkerIdentity

			// CHASM owns the heartbeat. Clear any duplicate left in ActivityInfo by an earlier pickup.
			ai.LastHeartbeatDetails = nil
			ai.LastHeartbeatUpdateTime = nil
		} else {
			// Remove the pause from workflow visibility before deleting the activity.
			ai.Paused = false
			ai.PauseInfo = nil
		}

		ai.RetryLastWorkerIdentity = attempt.WorkerIdentity
		ai.RetryLastFailure = attempt.LastFailure
		return nil
	})
	if err != nil {
		return err
	}

	if event.Type == enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED {
		// TODO: Share version/deployment validation and post-commit pickup rejection.
		clock, err := ms.shard.NewVectorClock()
		if err != nil {
			return err
		}

		_, err = ms.AddActivityTaskStartedEvent(
			ai,
			event.ScheduledEventID,
			attempt.RequestID,
			attempt.WorkerIdentity,
			nil,
			nil,
			nil,
			event.WorkerControlTaskQueue,
			clock,
		)
		if err != nil {
			return err
		}

		return ms.UpdateActivity(event.ScheduledEventID, func(ai *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			ai.StartedTime = attempt.StartedTime
			// The child stores retry failures; the parent uses them only when recording history.
			ai.RetryLastFailure = nil
			return nil
		})
	}

	// A carried timeout can close the logical attempt while its last delivery is in backoff.
	if event.SyntheticStart || (ai.StartedEventId == common.EmptyEventID && attempt.StartedTime != nil) {
		err = ms.UpdateActivity(event.ScheduledEventID, func(ai *persistencespb.ActivityInfo, _ historyi.MutableState) error {
			ai.StartedEventId = common.TransientEventID
			if event.SyntheticStart {
				// Like legacy force completion by ID, attribute the start to the completer rather than
				// to an earlier attempt's worker and request.
				ai.RequestId = ""
				ai.StartedIdentity = event.Identity
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	switch event.Type {
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		_, err = ms.AddActivityTaskCompletedEvent(
			event.ScheduledEventID,
			ai.StartedEventId,
			&workflowservice.RespondActivityTaskCompletedRequest{
				Identity: event.Identity,
				Result:   event.Result,
			},
		)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		retryState := event.RetryState
		timeoutType := event.Failure.GetTimeoutFailureInfo().GetTimeoutType()
		// Legacy workflow history uses the Timeout retry state for these reported failures.
		if retryState == enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE &&
			(timeoutType == enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START || timeoutType == enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE) {
			retryState = enumspb.RETRY_STATE_TIMEOUT
		}

		_, err = ms.AddActivityTaskFailedEvent(
			event.ScheduledEventID,
			ai.StartedEventId,
			event.Failure,
			retryState,
			event.Identity,
			nil,
		)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
		_, err = ms.AddActivityTaskTimedOutEvent(event.ScheduledEventID, ai.StartedEventId, event.Failure, event.RetryState)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
		_, err = ms.AddActivityTaskCanceledEvent(
			event.ScheduledEventID,
			ai.StartedEventId,
			ai.CancelRequestId,
			event.Failure.GetCanceledFailureInfo().GetDetails(),
			event.Identity,
		)
	default:
		return serviceerror.NewInternal("invalid CHASM workflow activity history event")
	}
	if err != nil {
		return err
	}

	if event.CreateWorkflowTask {
		return ScheduleWorkflowTask(ms)
	}

	return nil
}

// IsActivityTaskNotFoundForToken reports whether a token fails activity state, attempt, or version checks.
func IsActivityTaskNotFoundForToken(
	token *tokenspb.Task,
	ai *persistencespb.ActivityInfo,
	isCompletedByID *bool,
) bool {
	if isCompletedByID == nil || !*isCompletedByID {
		if ai.StartedEventId == common.EmptyEventID {
			return true
		}
	}
	if token.GetScheduledEventId() != common.EmptyEventID && token.Attempt != ai.Attempt {
		return true
	}
	if token.GetStartVersion() != common.EmptyVersion && ai.GetStartVersion() != common.EmptyVersion {
		return token.GetStartVersion() != ai.GetStartVersion()
	}
	if token.GetVersion() != common.EmptyVersion && token.GetVersion() != ai.GetVersion() {
		// For backward compatibility. We should not check version here because ai.Version is last write version,
		// but token.Version is generated when task is created. We should use start version instead.
		return true
	}

	return false
}

// RecordWorkflowActivityHandoff changes observability only for a legacy-owned activity.
func (ms *MutableStateImpl) RecordWorkflowActivityHandoff(
	ctx context.Context,
	token *tokenspb.Task,
) (metrics.Handler, bool, error) {
	if !ms.IsWorkflowExecutionRunning() {
		return nil, false, consts.ErrWorkflowCompleted
	}

	if ms.namespaceEntry.IsGlobalNamespace() && !ms.IsTransitionHistoryEnabled() {
		return nil, false, serviceerror.NewFailedPrecondition("workflow activity handoff requires state-based replication")
	}

	key := ms.GetWorkflowKey()
	if token.GetNamespaceId() != key.NamespaceID ||
		token.GetWorkflowId() != key.WorkflowID ||
		(token.GetRunId() != "" && token.GetRunId() != key.RunID) {
		return nil, false, consts.ErrActivityTaskNotFound
	}

	wf, _, err := ms.ChasmWorkflowForActivity(ctx, token.GetScheduledEventId())
	if err != nil {
		return nil, false, err
	}

	if wf != nil {
		return nil, false, consts.ErrActivityTaskNotFound
	}

	ai, exists := ms.GetActivityInfo(token.GetScheduledEventId())
	if !exists || IsActivityTaskNotFoundForToken(token, ai, nil) {
		return nil, false, consts.ErrActivityTaskNotFound
	}

	// Previously recorded handoffs remain idempotent after admission is disabled.
	if ai.GetHandedOff() {
		return nil, false, nil
	}
	if !ms.config.WorkflowActivityHandoffEnabled(ms.namespaceEntry.Name().String()) {
		return nil, false, serviceerror.NewUnimplemented("workflow activity handoff is disabled")
	}

	err = ms.UpdateActivity(ai.ScheduledEventId, func(info *persistencespb.ActivityInfo, _ historyi.MutableState) error {
		info.HandedOff = true
		info.HandoffTime = timestamppb.New(ms.timeSource.Now())
		return nil
	})
	if err != nil {
		return nil, false, err
	}

	return NewActivityMetricsInfo(ms, ai).MetricsHandler(
		ms.shard,
		metrics.HistoryRespondActivityTaskHandoffScope,
	), true, nil
}

// PrepareWorkflowActivity applies existing automatic pause rules inside the child transaction.
func (ms *MutableStateImpl) PrepareWorkflowActivity(
	ctx context.Context,
	scheduledEventID int64,
	attempt chasm.WorkflowActivityAttempt,
) (bool, error) {
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok {
		return false, consts.ErrActivityTaskNotFound
	}

	if !ai.Paused {
		// Evaluate pause rules with the current CHASM values without changing the stored ActivityInfo.
		pauseCheckInfo := common.CloneProto(ai)
		pauseCheckInfo.Attempt = attempt.Attempt
		pauseCheckInfo.TaskQueue = attempt.TaskQueue

		// Rules use the started event ID to distinguish scheduled tasks from running tasks.
		// A queued handoff retry still has the previous pickup's start time.
		if !attempt.TaskActive {
			pauseCheckInfo.StartedEventId = common.EmptyEventID
		}

		pauseCheckInfo.StartedTime = attempt.StartedTime
		pauseCheckInfo.ScheduledTime = attempt.ScheduledTime
		pauseCheckInfo.LastAttemptCompleteTime = attempt.CompleteTime
		pauseCheckInfo.RetryLastFailure = attempt.LastFailure
		ActivityMatchWorkflowRules(ctx, ms, ms.timeSource, ms.logger, pauseCheckInfo)
	}

	return !ai.Paused, nil
}

// WorkflowActivityInfo supplies worker token metadata without exposing the persisted activity record.
func (ms *MutableStateImpl) WorkflowActivityInfo(scheduledEventID int64) (chasm.WorkflowActivityTaskInfo, error) {
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok {
		return chasm.WorkflowActivityTaskInfo{}, consts.ErrActivityTaskNotFound
	}

	return chasm.WorkflowActivityTaskInfo{
		ActivityID:      ai.GetActivityId(),
		CancelRequested: ai.GetCancelRequested(),
		StartedClock:    common.CloneProto(ai.GetStartedClock()),
		Version:         ai.GetVersion(),
		StartVersion:    ai.GetStartVersion(),
	}, nil
}

// ActivityTaskToken returns the current worker task's token.
// For CHASM-backed activities, it returns nil when no worker task is active.
func ActivityTaskToken(
	ctx context.Context,
	ms historyi.MutableState,
	info *persistencespb.ActivityInfo,
) ([]byte, error) {
	wf, workflowContext, err := ms.ChasmWorkflowForActivity(ctx, info.GetScheduledEventId())
	if err != nil {
		return nil, err
	}

	if wf != nil {
		return wf.ActivityTaskToken(workflowContext, info.GetScheduledEventId())
	}

	key := ms.GetWorkflowKey()
	return tasktoken.NewSerializer().Serialize(tasktoken.NewActivityTaskToken(
		key.NamespaceID,
		key.WorkflowID,
		key.RunID,
		info.GetScheduledEventId(),
		info.GetActivityId(),
		info.GetActivityType().GetName(),
		info.GetAttempt(),
		info.GetStartedClock(),
		info.GetVersion(),
		info.GetStartVersion(),
		nil,
		0,
	))
}

// RetainWorkflowActivityFailure applies the same per-failure and aggregate budgets as ordinary WFA retries.
func (ms *MutableStateImpl) RetainWorkflowActivityFailure(
	scheduledEventID int64,
	previous, failure *failurepb.Failure,
) (*failurepb.Failure, error) {
	_, exists := ms.GetActivityInfo(scheduledEventID)
	if !exists {
		return nil, consts.ErrActivityTaskNotFound
	}

	failureInfo := &persistencespb.ActivityInfo{RetryLastFailure: previous}
	retained := ms.truncateRetryableActivityFailure(failureInfo, failure)
	ms.activityFailureSize += retained.Size() - previous.Size()
	return retained, nil
}

// chasmActivityFailureSize returns the total size of stored retry failures
// in CHASM-backed workflow activities. Returns zero for workflows without them.
func (ms *MutableStateImpl) chasmActivityFailureSize() (int, error) {
	if _, hasTree := ms.chasmTree.(*chasm.Node); !hasTree || !ms.IsWorkflow() {
		return 0, nil
	}

	chasmWorkflow, chasmContext, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
	if err != nil {
		return 0, err
	}

	for scheduledEventID := range chasmWorkflow.Activities {
		if err := chasmWorkflow.ValidateActivityComponent(chasmContext, ms.ChasmTree(), scheduledEventID); err != nil {
			return 0, err
		}
	}
	return chasmWorkflow.RetainedActivityFailureSize(chasmContext), nil
}
