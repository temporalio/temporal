package removesignalmutablestate

import (
	"context"

	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

func Invoke(
	ctx context.Context,
	req *historyservice.RemoveSignalMutableStateRequest,
	shard historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) (resp *historyservice.RemoveSignalMutableStateResponse, retError error) {
	nsEntry, err := api.GetActiveNamespace(shard, namespace.ID(req.GetNamespaceId()), req.WorkflowExecution.WorkflowId)
	if err != nil {
		return nil, err
	}
	// INV-CHAOS1 (chaos shape 2): with replicated signals, a SignalExternal can be delivered twice to the
	// target -- once by the sender's transfer task on the new active after a forced failover, once as the
	// reapplied copy from the old active's losing branch. The request id is the only thing that recognizes
	// the second copy (SIG-4 reapply dedupe), so it must outlive the delivery: keep it. The set stays
	// bounded by the per-execution signal limit (and CHASM signal backlinks already ignore this deletion).
	if cfg := shard.GetConfig(); cfg.EnableSyncReplication(nsEntry.Name().String()) &&
		cfg.EnableSyncReplicationSignals(nsEntry.Name().String()) {
		return &historyservice.RemoveSignalMutableStateResponse{}, nil
	}

	err = api.GetAndUpdateWorkflowWithNew(
		ctx,
		nil,
		definition.NewWorkflowKey(
			req.NamespaceId,
			req.WorkflowExecution.WorkflowId,
			req.WorkflowExecution.RunId,
		),
		func(workflowLease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			mutableState := workflowLease.GetMutableState()
			if !mutableState.IsWorkflowExecutionRunning() {
				return nil, consts.ErrWorkflowCompleted
			}

			mutableState.DeleteSignalRequested(req.GetRequestId())
			// This is a no-op if signals are stored in CHASM, since we'll ignore the deletion request,
			// see DeleteSignalRequested implementation.
			// TODO(long-nt-tran): Clean up code once ChasmSignalBacklinksEnabled is fully rolled out.
			return &api.UpdateWorkflowAction{
				Noop:               mutableState.ChasmSignalBacklinksEnabled(),
				CreateWorkflowTask: false,
			}, nil
		},
		nil,
		shard,
		workflowConsistencyChecker,
	)
	if err != nil {
		return nil, err
	}
	return &historyservice.RemoveSignalMutableStateResponse{}, nil
}
