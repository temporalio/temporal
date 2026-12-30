package workercontroller

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/handover"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/common/resource"
)

// workflowTarget is the CHASM-to-workflow handover target: a pending WCI workflow, reached through history.
type workflowTarget struct {
	historyClient resource.HistoryClient
}

var _ handover.Target[WorkflowTargetRequest] = workflowTarget{}

// NewWorkflowTarget is the CHASM-to-workflow target, for the conformance test.
func NewWorkflowTarget(historyClient resource.HistoryClient) handover.Target[WorkflowTargetRequest] {
	return workflowTarget{historyClient: historyClient}
}

func (t workflowTarget) Prepare(ctx context.Context, target WorkflowTargetRequest) (handover.Outcome, error) {
	_, err := t.historyClient.StartWorkflowExecution(ctx, target.Start)
	// Another run owns the ID. It may be our activated run after a continue-as-new, which carries the token and
	// accepts the activation; any other run rejects it there.
	if _, ok := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); ok || err == nil {
		return handover.Accepted, nil
	}
	return handover.Unclear, err
}

func (t workflowTarget) Activate(ctx context.Context, target WorkflowTargetRequest) (handover.Outcome, error) {
	req, updateID := activationRequest(target)
	outcome, err := updateMigrationWorkflow(ctx, t.historyClient, target, iface.UpdateActivateMigration, updateID, req)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		// Expired and completed before activation, or gone since.
		return handover.Rejected, err
	}
	if err != nil {
		return handover.Unclear, err
	}
	if failure := outcome.GetFailure(); failure != nil {
		return handover.Rejected, errors.New(failure.GetMessage())
	}
	return handover.Accepted, nil
}

func (t workflowTarget) Abort(ctx context.Context, target WorkflowTargetRequest) (handover.Outcome, error) {
	outcome, err := updateMigrationWorkflow(ctx, t.historyClient, target, iface.UpdateAbortMigration,
		iface.UpdateAbortMigration+":"+target.Token, &iface.MigrationTokenRequest{Token: target.Token})
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		// No run to abort: it never started, or already completed.
		return handover.Accepted, nil
	}
	if err != nil {
		return handover.Unclear, err
	}
	// The run holds another token or has already activated.
	if failure := outcome.GetFailure(); failure != nil {
		return handover.Rejected, errors.New(failure.GetMessage())
	}
	return handover.Accepted, nil
}
