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
	return unbind(ctx, request, shardContext, workflowConsistencyChecker, false)
}

func unbind(
	ctx context.Context,
	request *historyservice.UnbindSessionRequest,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
	scheduleWorkflowTask bool,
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
			return unbindSession(workflowLease.GetMutableState(), request.GetWorkerQueue(), scheduleWorkflowTask)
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

// UnbindFromDeadWorker unbinds a workflow from its multi-session worker once Matching reports that worker dead, rather
// than waiting for another worker to start the task, so the workflow shows as unbound right away. Callers run it
// in-process, as a query clears a dead sticky queue. A completed workflow has nothing to unbind.
// With scheduleWorkflowTask, a caller that has no task to move, such as a query, also schedules a workflow task, so a
// worker on the normal queue picks the workflow up and, if it services sessions, binds it. The workflow stays bound if
// a workflow task is started, since its worker may be alive; otherwise that task times out, and its retry's push
// finds the worker dead and moves the workflow.
func UnbindFromDeadWorker(
	ctx context.Context,
	request *historyservice.UnbindSessionRequest,
	shardContext historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
	scheduleWorkflowTask bool,
) error {
	_, err := unbind(ctx, request, shardContext, workflowConsistencyChecker, scheduleWorkflowTask)
	if err == consts.ErrWorkflowCompleted {
		return nil
	}
	return err
}

func unbindSession(mutableState historyi.MutableState, workerQueue string, scheduleWorkflowTask bool) (*api.UpdateWorkflowAction, error) {
	if !mutableState.IsWorkflowExecutionRunning() {
		return nil, consts.ErrWorkflowCompleted
	}
	if mutableState.SessionWorkerQueue() != workerQueue {
		return &api.UpdateWorkflowAction{Noop: true}, nil
	}
	if mutableState.HasExclusiveBinding() {
		// Only a multi-session worker's queue is drained; a single-session binding is never released.
		return nil, serviceerror.NewFailedPrecondition("workflow is bound to a single-session worker and cannot be unbound from it")
	}
	if scheduleWorkflowTask && mutableState.HasStartedWorkflowTask() {
		// The worker reported dead has started a workflow task since, so it may be alive: unbinding now would refuse the
		// session activities that task schedules. The task's own timeout moves the workflow if the worker is dead.
		return &api.UpdateWorkflowAction{Noop: true}, nil
	}
	unbound, err := mutableState.UpdateNonExclusiveWorkerBinding(nil, "")
	if err != nil {
		return nil, err
	}
	return &api.UpdateWorkflowAction{
		Noop: !unbound,
		// Session activities wait while the workflow is unbound; a workflow task lets a session worker bind it.
		CreateWorkflowTask: unbound && (scheduleWorkflowTask || mutableState.HasPendingSessionActivities()),
	}, nil
}
