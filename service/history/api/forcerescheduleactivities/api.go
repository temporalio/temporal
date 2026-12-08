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
	if len(token.GetComponentRef()) > 0 ||
		token.GetNamespaceId() == "" || token.GetWorkflowId() == "" || token.GetRunId() == "" ||
		token.GetScheduledEventId() < common.FirstEventID || token.GetAttempt() < 1 {
		return nil
	}

	if _, err := api.GetActiveNamespace(shardContext, namespace.ID(token.GetNamespaceId()), token.GetWorkflowId()); err != nil {
		return err
	}
	lease, err := workflowConsistencyChecker.GetWorkflowLease(
		ctx,
		token.GetClock(),
		definition.NewWorkflowKey(token.GetNamespaceId(), token.GetWorkflowId(), token.GetRunId()),
		locks.PriorityHigh,
	)
	if _, missing := errors.AsType[*serviceerror.NotFound](err); missing {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { lease.GetReleaseFn()(retErr) }()

	ms := lease.GetMutableState()
	if !ms.IsWorkflowExecutionRunning() {
		return nil
	}

	scheduledEventID := token.GetScheduledEventId()
	ai, ok := ms.GetActivityInfo(scheduledEventID)
	if !ok || ai.GetStartedEventId() == common.EmptyEventID ||
		ai.GetAttempt() != token.GetAttempt() || ai.GetStartVersion() != token.GetStartVersion() {
		return nil
	}
	// Reset can reuse an attempt number within the same start version.
	if !ai.GetStartedClock().Equal(token.GetClock()) {
		return nil
	}

	return api.UpdateWorkflowWithNew(shardContext, ctx, lease, func(api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		workerFailure := failure.NewServerFailure("Activity worker lease expired", false)
		ms.RecordLastActivityCompleteTime(ai)
		retryState, err := ms.RetryActivity(ai, workerFailure)
		if err != nil {
			return nil, err
		}
		if retryState == enumspb.RETRY_STATE_IN_PROGRESS {
			return api.UpdateWorkflowWithoutWorkflowTask, nil
		}

		_, err = ms.AddActivityTaskFailedEvent(
			scheduledEventID, ai.GetStartedEventId(), workerFailure, retryState, ai.GetStartedIdentity(), nil,
		)
		if err != nil {
			return nil, err
		}
		return api.UpdateWorkflowWithNewWorkflowTask, nil
	}, nil)
}
