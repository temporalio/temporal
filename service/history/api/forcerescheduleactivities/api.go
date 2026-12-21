package forcerescheduleactivities

import (
	"context"
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Invoke fails the workflow activity attempt identified by the token after its worker lease expires.
// The activity's retry policy determines whether to schedule another attempt.
func Invoke(
	ctx context.Context,
	token *tokenspb.Task,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) (retErr error) {
	// Skip tokens this function can't act on. Standalone activities (tokens with a ComponentRef)
	// live in CHASM, not in workflow mutable state. Every other token needs all the IDs used to
	// find the activity attempt.
	if len(token.GetComponentRef()) > 0 ||
		token.GetNamespaceId() == "" || token.GetWorkflowId() == "" || token.GetRunId() == "" ||
		token.GetScheduledEventId() < common.FirstEventID || token.GetAttempt() < 1 {
		return nil
	}

	// Return an error if the namespace doesn't exist or this cluster isn't active for the workflow.
	// Only the active cluster may change the activity.
	if _, err := api.GetActiveNamespace(shardContext, namespace.ID(token.GetNamespaceId()), token.GetWorkflowId()); err != nil {
		return err
	}
	// Load and lock the run's mutable state. If the token's clock is ahead of this shard's clock,
	// another host may own the shard now, so the checker verifies ownership first.
	lease, err := workflowConsistencyChecker.GetWorkflowLease(
		ctx,
		token.GetClock(),
		definition.NewWorkflowKey(token.GetNamespaceId(), token.GetWorkflowId(), token.GetRunId()),
		locks.PriorityHigh,
	)
	// The run no longer exists, so there is no attempt to fail.
	if _, missing := errors.AsType[*serviceerror.NotFound](err); missing {
		return nil
	}
	if err != nil {
		return err
	}
	// Unlock on return. On error, the cached mutable state is discarded.
	defer func() { lease.GetReleaseFn()(retErr) }()

	// A closed workflow has no running activities.
	ms := lease.GetMutableState()
	if !ms.IsWorkflowExecutionRunning() {
		return nil
	}

	// Skip unless the token's attempt is still the one running:
	//   - not found: the activity already completed, failed or was canceled
	//   - not started: no attempt is running (for example, waiting out a retry backoff)
	//   - attempt differs: a later attempt has started
	//   - start version differs: the running attempt started under another failover version
	scheduledEventID := token.GetScheduledEventId()
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok || ai.GetStartedEventId() == common.EmptyEventID ||
		ai.GetAttempt() != token.GetAttempt() || ai.GetStartVersion() != token.GetStartVersion() {
		return nil
	}
	// Activity reset sets the attempt back to 1 in the same run and failover version, so a new start
	// can match an old token's attempt and version. StartedClock is unique to each start, so a
	// mismatch means the token is from an earlier start. Activities started before StartedClock was
	// recorded have none and are skipped.
	if !ai.GetStartedClock().Equal(token.GetClock()) {
		return nil
	}

	return api.UpdateWorkflowWithNew(shardContext, ctx, lease, func(api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		// A retryable failure, so the activity's retry policy decides what happens next.
		workerFailure := failure.NewServerFailure("Activity worker lease expired", false)
		// Record when this attempt ended.
		ms.RecordLastActivityCompleteTime(ai)
		// Schedule the next attempt if the retry policy allows one. A retry changes only mutable
		// state, so the workflow isn't woken up.
		retryState, err := ms.RetryActivity(ai, workerFailure)
		if err != nil {
			return nil, err
		}
		if retryState == enumspb.RETRY_STATE_IN_PROGRESS {
			return api.UpdateWorkflowWithoutWorkflowTask, nil
		}

		// No retry is allowed. Write ActivityTaskFailed to history, attributed to the worker that
		// started the attempt, and schedule a workflow task so the workflow sees the failure.
		_, err = ms.AddActivityTaskFailedEvent(
			scheduledEventID, ai.GetStartedEventId(), workerFailure, retryState, ai.GetStartedIdentity(), nil,
		)
		if err != nil {
			return nil, err
		}
		return api.UpdateWorkflowWithNewWorkflowTask, nil
	}, nil)
}
