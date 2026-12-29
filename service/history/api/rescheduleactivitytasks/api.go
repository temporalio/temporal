package rescheduleactivitytasks

import (
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/vclock"
	"go.temporal.io/server/service/history/workflow"
)

// rescheduledAttempt holds what the completion metrics need about an attempt, captured before RetryActivity resets it.
type rescheduledAttempt struct {
	token              *tokenspb.Task
	taskQueue          string
	startedTime        time.Time
	firstScheduledTime time.Time
	closed             bool
}

// Invoke reschedules attempts of one workflow's activities after their worker's lease expires. Like
// respondactivitytaskfailed.Invoke, it reschedules each attempt by failing it with a retryable failure, but it
// updates the workflow once for the whole batch. Attempts that already ended are skipped. Every token must belong to
// the same workflow execution.
func Invoke(
	ctx context.Context,
	namespaceID namespace.ID,
	tokens []*tokenspb.Task,
	shard historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) error {
	if len(tokens) == 0 {
		return nil
	}
	workflowKey := definition.NewWorkflowKey(namespaceID.String(), tokens[0].GetWorkflowId(), tokens[0].GetRunId())
	for _, token := range tokens {
		if token.GetWorkflowId() != workflowKey.WorkflowID || token.GetRunId() != workflowKey.RunID {
			return serviceerror.NewInvalidArgument("Activity task tokens must belong to one workflow execution")
		}
	}
	namespaceEntry, err := api.GetActiveNamespace(shard, namespaceID, workflowKey.WorkflowID)
	if err != nil {
		return err
	}

	var attempts []rescheduledAttempt
	var workflowTypeName string
	var hasTimeSkippingClockOffset bool
	var versioningBehavior enumspb.VersioningBehavior
	err = api.GetAndUpdateWorkflowWithNew(
		ctx,
		latestClock(tokens),
		workflowKey,
		func(workflowLease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			mutableState := workflowLease.GetMutableState()
			if !mutableState.IsWorkflowExecutionRunning() {
				return nil, consts.ErrWorkflowCompleted
			}
			workflowTypeName = mutableState.GetWorkflowType().GetName()
			hasTimeSkippingClockOffset = workflow.NewTimeSkippingInfoUtil(mutableState.GetExecutionInfo().GetTimeSkippingInfo()).HasTimeSkippingClockOffset()
			versioningBehavior = mutableState.GetEffectiveVersioningBehavior()

			postActions := &api.UpdateWorkflowAction{}
			for _, token := range tokens {
				attempt, ok, err := rescheduleAttempt(shard, mutableState, token)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
				attempts = append(attempts, attempt)
				postActions.CreateWorkflowTask = postActions.CreateWorkflowTask || attempt.closed
			}
			if len(attempts) == 0 {
				return &api.UpdateWorkflowAction{Noop: true}, nil
			}
			return postActions, nil
		},
		nil,
		shard,
		workflowConsistencyChecker,
	)
	if err != nil {
		return err
	}
	for _, attempt := range attempts {
		recordMetrics(shard, namespaceEntry.Name(), workflowTypeName, hasTimeSkippingClockOffset, versioningBehavior, attempt)
	}
	return nil
}

// InvokeStandalone reschedules a standalone activity's attempt after its worker's lease expires. There is no workflow
// to check: the activity validates the attempt against its own state.
func InvokeStandalone(
	ctx context.Context,
	namespaceID namespace.ID,
	token *tokenspb.Task,
	taskToken []byte,
) error {
	_, _, err := chasm.UpdateComponent(
		ctx,
		token.GetComponentRef(),
		(*activity.Activity).HandleFailed,
		activity.RespondFailedEvent{
			Request: &historyservice.RespondActivityTaskFailedRequest{
				NamespaceId: namespaceID.String(),
				FailedRequest: &workflowservice.RespondActivityTaskFailedRequest{
					TaskToken: taskToken,
					Failure:   leaseExpiredFailure(),
					Identity:  consts.IdentityHistoryService,
				},
			},
			Token: token,
		},
	)
	return err
}

// rescheduleAttempt reschedules token's attempt if it is still running. It returns false if the attempt already ended.
func rescheduleAttempt(
	shard historyi.ShardContext,
	mutableState historyi.MutableState,
	token *tokenspb.Task,
) (rescheduledAttempt, bool, error) {
	scheduledEventID := token.GetScheduledEventId()
	ai, activityRunning := mutableState.GetActivityInfo(scheduledEventID)
	// The cached mutable state can be stale in some extreme Cassandra failure cases.
	if !activityRunning && scheduledEventID >= mutableState.GetNextEventID() {
		metrics.StaleMutableStateCounter.With(shard.GetMetricsHandler()).Record(
			1,
			metrics.OperationTag(metrics.HistoryRescheduleActivityTasksScope))
		return rescheduledAttempt{}, false, consts.ErrStaleState
	}
	if !activityRunning || api.IsActivityTaskNotFoundForToken(token, ai, nil) {
		return rescheduledAttempt{}, false, nil
	}

	attempt := rescheduledAttempt{
		token:              token,
		taskQueue:          ai.TaskQueue,
		startedTime:        timestamp.TimeValue(ai.GetStartedTime()),
		firstScheduledTime: timestamp.TimeValue(ai.FirstScheduledTime),
	}
	failure := leaseExpiredFailure()
	mutableState.RecordLastActivityCompleteTime(ai)
	retryState, err := mutableState.RetryActivity(ai, failure)
	if err != nil {
		return rescheduledAttempt{}, false, err
	}
	if retryState != enumspb.RETRY_STATE_IN_PROGRESS {
		// No retries are left, so the activity fails.
		if _, err := mutableState.AddActivityTaskFailedEvent(
			scheduledEventID,
			ai.StartedEventId,
			failure,
			retryState,
			consts.IdentityHistoryService,
			nil,
		); err != nil {
			return rescheduledAttempt{}, false, err
		}
		attempt.closed = true
	}
	return attempt, true, nil
}

func recordMetrics(
	shard historyi.ShardContext,
	namespaceName namespace.Name,
	workflowTypeName string,
	hasTimeSkippingClockOffset bool,
	versioningBehavior enumspb.VersioningBehavior,
	attempt rescheduledAttempt,
) {
	workflow.RecordActivityCompletionMetrics(
		shard,
		namespaceName,
		attempt.taskQueue,
		workflow.ActivityCompletionMetrics{
			AttemptStartedTime:         attempt.startedTime,
			FirstScheduledTime:         attempt.firstScheduledTime,
			HasTimeSkippingClockOffset: hasTimeSkippingClockOffset,
			Status:                     workflow.ActivityStatusFailed,
			Closed:                     attempt.closed,
			VersioningInfo: workflow.VersioningMetricContext{
				Behavior: versioningBehavior,
			},
		},
		metrics.OperationTag(metrics.HistoryRescheduleActivityTasksScope),
		metrics.WorkflowTypeTag(workflowTypeName),
		metrics.ActivityTypeTag(attempt.token.GetActivityType()),
	)
}

// latestClock returns the newest shard clock among the tokens, so that the consistency check covers every attempt.
func latestClock(tokens []*tokenspb.Task) *clockspb.VectorClock {
	var latest *clockspb.VectorClock
	for _, token := range tokens {
		clock := token.GetClock()
		if clock == nil {
			continue
		}
		if latest == nil {
			latest = clock
			continue
		}
		if !vclock.Comparable(clock, latest) {
			continue
		}
		if result, err := vclock.Compare(clock, latest); err == nil && result > 0 {
			latest = clock
		}
	}
	return latest
}

func leaseExpiredFailure() *failurepb.Failure {
	return failure.NewServerFailure("Activity worker lease expired", false)
}
