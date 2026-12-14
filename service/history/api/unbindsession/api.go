package unbindsession

import (
	"context"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

func Invoke(
	ctx context.Context,
	request *historyservice.UnbindSessionRequest,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) (*historyservice.UnbindSessionResponse, error) {
	// A standby cluster must not change the workflow.
	if _, err := api.GetActiveNamespace(shardContext, namespace.ID(request.GetNamespaceId()), request.GetExecution().GetWorkflowId()); err != nil {
		return nil, err
	}

	err := api.GetAndUpdateWorkflowWithNew(
		ctx,
		nil,
		definition.NewWorkflowKey(
			request.GetNamespaceId(),
			request.GetExecution().GetWorkflowId(),
			request.GetExecution().GetRunId(),
		),
		func(workflowLease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			return unbindSession(workflowLease.GetMutableState(), request.GetWorkerQueue())
		},
		nil,
		shardContext,
		workflowConsistencyChecker,
	)
	if err != nil {
		return nil, err
	}
	return &historyservice.UnbindSessionResponse{}, nil
}

// UnbindFromDeadWorker unbinds a workflow once Matching reports its bound worker unavailable: a multi-session worker
// that is dead, or a single-session worker that acquired another workflow. It unbinds rather than waiting for another
// worker to start the task, so the workflow shows as unbound right away. Callers run it in-process, as a query clears a
// dead sticky queue. A completed workflow has nothing to unbind.
func UnbindFromDeadWorker(
	ctx context.Context,
	request *historyservice.UnbindSessionRequest,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) error {
	_, err := Invoke(ctx, request, shardContext, workflowConsistencyChecker)
	if err == consts.ErrWorkflowCompleted {
		return nil
	}
	return err
}

func unbindSession(mutableState historyi.MutableState, workerQueue string) (*api.UpdateWorkflowAction, error) {
	if !mutableState.IsWorkflowExecutionRunning() {
		return nil, consts.ErrWorkflowCompleted
	}
	// TODO (Shivam): Matching also unbinds when a task waiting on the bound worker's queue no longer matches the
	// workflow's target version. A stale copy of a task can then unbind a workflow that was bound to this worker again
	// since. A copy of a workflow task that has already started on the bound worker can likewise unbind the workflow while
	// the worker runs it, moving the workflow off a live worker for no reason. Send the task's scheduled event ID and
	// stamp, and leave the binding alone when the task is no longer current or has started.
	if mutableState.SessionWorkerQueue() != workerQueue {
		return &api.UpdateWorkflowAction{Noop: true}, nil
	}
	if mutableState.HasExclusiveBinding() && !mutableState.CanClearExclusiveBinding() {
		return nil, serviceerror.NewFailedPrecondition("workflow is bound to a single-session worker and cannot be unbound from it")
	}
	unbound, err := mutableState.UpdateWorkerBinding(nil, "")
	if err != nil {
		return nil, err
	}
	return &api.UpdateWorkflowAction{
		Noop: !unbound,
		// Session activities wait while the workflow is unbound; a workflow task lets a session worker bind it.
		CreateWorkflowTask: unbound && mutableState.HasPendingSessionActivities(),
	}, nil
}
