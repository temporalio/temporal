package worker

import (
	"context"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
)

type leaseExpiryTaskExecutor struct {
	chasm.PureTaskHandlerBase
	numShards int32
}

func (e *leaseExpiryTaskExecutor) Validate(
	_ chasm.Context,
	group *WorkerGroup,
	_ chasm.TaskInvocation,
	_ *workerpb.LeaseExpiryTask,
) (bool, error) {
	return group.Status == workerpb.WORKER_GROUP_STATUS_ACTIVE, nil
}

func (e *leaseExpiryTaskExecutor) Execute(
	ctx chasm.MutableContext,
	group *WorkerGroup,
	_ chasm.TaskAttributes,
	_ *workerpb.LeaseExpiryTask,
) error {
	return transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{numShards: e.numShards})
}

type rescheduleBatchTaskExecutor struct {
	chasm.SideEffectTaskHandlerBase[*workerpb.RescheduleBatchTask]
	historyClient historyservice.HistoryServiceClient
}

func (*rescheduleBatchTaskExecutor) Validate(
	ctx chasm.Context,
	batch *rescheduleBatch,
	_ chasm.TaskInvocation,
	_ *workerpb.RescheduleBatchTask,
) (bool, error) {
	return batch.LifecycleState(ctx) == chasm.LifecycleStateRunning, nil
}

func (e *rescheduleBatchTaskExecutor) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	_ *workerpb.RescheduleBatchTask,
) error {
	batch, err := chasm.ReadComponent(ctx, ref, (*rescheduleBatch).loadTokens, nil)
	if err != nil {
		return err
	}
	// A lost response or failed completion write can replay the exact same attempts.
	// History uses the attempt tokens to make those replays safe.
	response, err := e.historyClient.RescheduleActivityTasks(ctx, &historyservice.RescheduleActivityTasksRequest{
		NamespaceId: ref.NamespaceID,
		ShardId:     batch.GetShardId(),
		TaskTokens:  batch.GetTaskTokens(),
	})
	if err != nil {
		return err
	}
	if failed := response.GetFailedTaskTokens(); len(failed) > 0 {
		if _, _, err := chasm.UpdateComponent(ctx, ref, (*rescheduleBatch).retain, failed); err != nil {
			return err
		}
		// Return an error so that the task retries the remaining attempts.
		return serviceerror.NewUnavailablef("%d of %d activities were not rescheduled", len(failed), len(batch.GetTaskTokens()))
	}
	_, _, err = chasm.UpdateComponent(ctx, ref, (*rescheduleBatch).complete, nil)
	return err
}
