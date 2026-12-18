package history

import (
	"context"
	"sync"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/namespace"
	commonsyncreplication "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
)

// syncReplicationChildVersionCheck applies dispatchVersionCheck to the start-child transfer task of a
// replicated child (one carrying a child-dispatch barrier). Non-replicated children are unaffected.
func (t *transferQueueActiveTaskExecutor) syncReplicationChildVersionCheck(
	mutableState historyi.MutableState,
	task *tasks.StartChildExecutionTask,
) error {
	if len(syncreplication.ChildTaskBarriers(mutableState.GetExecutionInfo(), task.InitiatedEventID)) == 0 {
		return nil
	}
	lastWriteVersion, err := mutableState.GetLastWriteVersion()
	if err != nil {
		return err
	}
	key := definition.NewWorkflowKey(task.NamespaceID, task.WorkflowID, task.RunID)
	return syncreplication.CheckDispatchVersion(t.shardContext, key, lastWriteVersion,
		syncreplication.ChildDispatchKey(task.InitiatedEventID))
}

// earlyParentClosePolicyDone remembers runs whose parent close policy was applied early (PC-2 =
// act immediately), so a close task that stays held does not re-send the actions on every retry.
// Losing it (restart) only re-sends idempotent actions (terminate of a closed child is NotFound;
// a second cancel request is a no-op).
var earlyParentClosePolicyDone sync.Map // definition.WorkflowKey -> struct{}

// syncReplicationEarlyParentClosePolicy implements decision PC-2 = "act immediately"
// (history.syncReplicationParentClosePolicyWaitsForClose=false): while a replicated run's close is
// held by the G20 close gate, its parent close policy (terminate / request-cancel children) is
// applied anyway; the parent notification and every other close consumer stay held. With the default
// (true) it does nothing. The dispatchVersionCheck rule applies: a stale view never acts.
func (t *transferQueueActiveTaskExecutor) syncReplicationEarlyParentClosePolicy(ctx context.Context, task *tasks.CloseExecutionTask) {
	nsEntry, err := t.registry.GetNamespaceByID(namespace.ID(task.NamespaceID))
	if err != nil || t.config.SyncReplicationPCPWaitsForClose(nsEntry.Name().String()) || task.DeleteAfterClose {
		return
	}
	key := definition.NewWorkflowKey(task.NamespaceID, task.WorkflowID, task.RunID)
	if _, done := earlyParentClosePolicyDone.Load(key); done {
		return
	}
	weContext, release, err := getWorkflowExecutionContextForTask(ctx, t.shardContext, t.cache, task)
	if err != nil {
		return
	}
	ms, err := loadMutableStateForTransferTask(ctx, t.shardContext, weContext, task, t.metricHandler, t.logger)
	if err != nil || ms == nil || ms.IsWorkflowExecutionRunning() || ms.GetExecutionInfo().GetResetRunId() != "" {
		release(nil) // a reset keeps its children (see processCloseExecution); leave it to the normal path
		return
	}
	lastWriteVersion, err := ms.GetLastWriteVersion()
	children := copyChildWorkflowInfos(ms.GetPendingChildExecutionInfos())
	release(nil)
	if err != nil || len(children) == 0 {
		return
	}
	if syncreplication.CheckDispatchVersion(t.shardContext, key, lastWriteVersion, "close/parent-close-policy") != nil {
		return
	}
	if err := t.processParentClosePolicy(ctx, nsEntry.Name().String(),
		&commonpb.WorkflowExecution{WorkflowId: task.WorkflowID, RunId: task.RunID}, children); err == nil {
		earlyParentClosePolicyDone.Store(key, struct{}{})
	}
}

// syncReplicationUnconfirmedLoser reports whether a closed run is a sync-replicated run that LOST
// conflict resolution (terminated "due to version conflict" by the NDC path) before its sync start
// was ever confirmed. Such a run was never observable: its start was held, nothing ran, and the
// winning run of the same workflow id is the real one. Its close must not be delivered to a parent:
// found by the harness (pc-partition-force-failover seed 3): during a partition the old active
// created child run X (sync start, unconfirmed); after the forced failover the new active created
// child run Y for the same initiation; on heal X lost and was terminated, X's close task ran on the
// new active and the parent recorded "child X started + terminated" (failing the parent) while Y,
// the current run, was orphaned. The parent's own start-child task resolves to Y instead (or
// records StartChildWorkflowExecutionFailed if the id now belongs to an unrelated run).
func syncReplicationUnconfirmedLoser(info *persistencespb.WorkflowExecutionInfo, completionEvent *historypb.HistoryEvent) bool {
	attrs := completionEvent.GetWorkflowExecutionTerminatedEventAttributes()
	if attrs == nil || attrs.GetReason() != common.FailureReasonWorkflowTerminationDueToVersionConflict ||
		attrs.GetIdentity() != consts.IdentityHistoryService {
		return false
	}
	start, ok := info.GetReplicationBarriers()[commonsyncreplication.KeyStart]
	return ok && !start.GetConfirmed() && !start.GetAsyncReleased()
}

// syncReplicationPolicyPendingInfo marks a standby close task whose parent-close-policy effects are
// not yet visible on this cluster (the task stays pending; after a failover it runs as active and
// applies the policy).
type syncReplicationPolicyPendingInfo struct{ child string }

// syncReplicationVerifyParentClosePolicy is the standby side of the parent close policy for a
// sync-replicated run, mirroring the existing parent-notification verification. Found by the harness
// (pc-partition-force-failover seed 6): the old active closed the parent, the close replicated, the
// old active terminated the TERMINATE-policy child locally, then a partition + forced failover lost
// that termination; the new active had already acked its standby close task (standby verified only
// the parent notification), so nobody applied the policy and the child ran on forever.
// Returns non-nil while some TERMINATE child is still running here, or some REQUEST_CANCEL child is
// running without a cancel request. Called under the parent lock: it only describes the children (other workflows).
func (t *transferQueueStandbyTaskExecutor) syncReplicationVerifyParentClosePolicy(
	ctx context.Context,
	children map[int64]*persistencespb.ChildExecutionInfo,
) (any, error) {
	for _, ci := range children {
		if ci.GetParentClosePolicy() == enumspb.PARENT_CLOSE_POLICY_ABANDON || ci.GetStartedWorkflowId() == "" {
			continue
		}
		resp, err := t.historyRawClient.DescribeWorkflowExecution(ctx, &historyservice.DescribeWorkflowExecutionRequest{
			NamespaceId: ci.GetNamespaceId(),
			Request: &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: ci.GetNamespace(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: ci.GetStartedWorkflowId()},
			},
		})
		switch err.(type) {
		case nil:
		case *serviceerror.NotFound, *serviceerror.NamespaceNotFound:
			continue // nothing to close here
		default:
			return nil, &verificationErr{msg: "sync replication: parent close policy verification failed", err: err}
		}
		info := resp.GetWorkflowExecutionInfo()
		if info.GetFirstRunId() != "" && ci.GetStartedRunId() != "" && info.GetFirstRunId() != ci.GetStartedRunId() {
			continue // the id now belongs to an unrelated chain
		}
		if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			continue
		}
		if ci.GetParentClosePolicy() == enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL && resp.GetWorkflowExtendedInfo().GetCancelRequested() {
			continue
		}
		return &syncReplicationPolicyPendingInfo{child: ci.GetStartedWorkflowId()}, nil
	}
	return nil, nil
}
