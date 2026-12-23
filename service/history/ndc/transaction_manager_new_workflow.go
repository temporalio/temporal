//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination transaction_manager_new_workflow_mock.go

package ndc

import (
	"context"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
)

type (
	transactionMgrForNewWorkflow interface {
		dispatchForNewWorkflow(
			ctx context.Context,
			archetypeID chasm.ArchetypeID,
			targetWorkflow Workflow,
		) error
	}

	nDCTransactionMgrForNewWorkflowImpl struct {
		shardContext                historyi.ShardContext
		transactionMgr              TransactionManager
		bypassVersionSemanticsCheck bool
		taskRefresher               workflow.TaskRefresher
	}
)

var _ transactionMgrForNewWorkflow = (*nDCTransactionMgrForNewWorkflowImpl)(nil)

func newTransactionMgrForNewWorkflow(
	shardContext historyi.ShardContext,
	transactionMgr TransactionManager,
	bypassVersionSemanticsCheck bool,
	taskRefresher workflow.TaskRefresher,
) *nDCTransactionMgrForNewWorkflowImpl {

	return &nDCTransactionMgrForNewWorkflowImpl{
		shardContext:                shardContext,
		transactionMgr:              transactionMgr,
		bypassVersionSemanticsCheck: bypassVersionSemanticsCheck,
		taskRefresher:               taskRefresher,
	}
}

func (r *nDCTransactionMgrForNewWorkflowImpl) dispatchForNewWorkflow(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	targetWorkflow Workflow,
) error {

	// NOTE: this function does NOT mutate current workflow or target workflow,
	//  workflow mutation is done in methods within executeTransaction function

	targetMutableState := targetWorkflow.GetMutableState()
	targetExecutionInfo := targetMutableState.GetExecutionInfo()
	targetExecutionState := targetMutableState.GetExecutionState()
	namespaceID := namespace.ID(targetExecutionInfo.NamespaceId)
	workflowID := targetExecutionInfo.WorkflowId
	targetRunID := targetExecutionState.RunId

	// we need to check the current workflow execution
	currentRunID, err := r.transactionMgr.GetCurrentWorkflowRunID(
		ctx,
		namespaceID,
		workflowID,
		archetypeID,
	)
	if err != nil {
		// error out or workflow already created
		return err
	}
	if currentRunID == targetRunID {
		return consts.ErrDuplicate
	}

	if currentRunID == "" {
		// Preserve non-current snapshots without promoting them to current. A zombie must never own the
		// current execution record. A completed or corrupted run with a known successor must also remain
		// non-current; otherwise a deleted successor could cause the older run to be resurrected.
		targetState := targetExecutionState.GetState()
		targetHasSuccessor := targetExecutionInfo.GetNewExecutionRunId() != "" ||
			targetExecutionInfo.GetSuccessorRunId() != ""
		switch {
		case targetState == enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			targetState == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED && targetHasSuccessor,
			targetState == enumsspb.WORKFLOW_EXECUTION_STATE_CORRUPTED && targetHasSuccessor:
			return r.executeTransaction(
				ctx,
				archetypeID,
				nDCTransactionPolicyCreateBypassCurrent,
				nil, // no current workflow: the current record was deleted
				targetWorkflow,
			)
		}
		// current record does not exist, create as brand new
		return r.executeTransaction(
			ctx,
			archetypeID,
			nDCTransactionPolicyCreateAsCurrent,
			nil,
			targetWorkflow,
		)
	}

	// there exists a current workflow, need additional check
	currentWorkflow, err := r.transactionMgr.LoadWorkflow(
		ctx,
		namespaceID,
		workflowID,
		currentRunID,
		archetypeID,
	)
	if err != nil {
		return err
	}

	targetWorkflowIsNewer, err := targetWorkflow.HappensAfter(currentWorkflow)
	if err != nil {
		return err
	}

	if !targetWorkflowIsNewer {
		// target workflow is older than current workflow, need to suppress the target workflow
		return r.executeTransaction(
			ctx,
			archetypeID,
			nDCTransactionPolicyCreateAsZombie,
			currentWorkflow,
			targetWorkflow,
		)
	}

	// target workflow is newer than current workflow
	if !currentWorkflow.GetMutableState().IsWorkflowExecutionRunning() {
		// current workflow is completed
		// proceed to create workflow
		return r.executeTransaction(
			ctx,
			archetypeID,
			nDCTransactionPolicyCreateAsCurrent,
			currentWorkflow,
			targetWorkflow,
		)
	}

	// current workflow is still running, need to suppress the current workflow
	return r.executeTransaction(
		ctx,
		archetypeID,
		nDCTransactionPolicySuppressCurrentAndCreateAsCurrent,
		currentWorkflow,
		targetWorkflow,
	)
}

func (r *nDCTransactionMgrForNewWorkflowImpl) createAsCurrent(
	ctx context.Context,
	currentWorkflow Workflow,
	targetWorkflow Workflow,
) error {

	targetWorkflowSnapshot, targetWorkflowEventsSeq, err := targetWorkflow.GetMutableState().CloseTransactionAsSnapshot(
		ctx,
		historyi.TransactionPolicyPassive,
	)
	if err != nil {
		return err
	}

	// target workflow to be created as current
	if currentWorkflow != nil {
		// current workflow exists, need to do compare and swap
		createMode := persistence.CreateWorkflowModeUpdateCurrent
		prevRunID := currentWorkflow.GetMutableState().GetExecutionState().GetRunId()
		prevLastWriteVersion, _, err := currentWorkflow.GetVectorClock()
		if err != nil {
			return err
		}
		return targetWorkflow.GetContext().CreateWorkflowExecution(
			ctx,
			r.shardContext,
			createMode,
			prevRunID,
			prevLastWriteVersion,
			targetWorkflow.GetMutableState(),
			targetWorkflowSnapshot,
			targetWorkflowEventsSeq,
			historyi.TransactionPolicyPassive,
		)
	}

	// current workflow does not exists, create as brand new
	createMode := persistence.CreateWorkflowModeBrandNew
	prevRunID := ""
	prevLastWriteVersion := int64(0)
	return targetWorkflow.GetContext().CreateWorkflowExecution(
		ctx,
		r.shardContext,
		createMode,
		prevRunID,
		prevLastWriteVersion,
		targetWorkflow.GetMutableState(),
		targetWorkflowSnapshot,
		targetWorkflowEventsSeq,
		historyi.TransactionPolicyPassive,
	)
}

func (r *nDCTransactionMgrForNewWorkflowImpl) createAsZombie(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	currentWorkflow Workflow,
	targetWorkflow Workflow,
) error {

	targetWorkflowPolicy, err := targetWorkflow.SuppressBy(
		currentWorkflow,
		r.shardContext.GetMetricsHandler(),
	)
	if err != nil {
		return err
	}
	if !r.bypassVersionSemanticsCheck && targetWorkflowPolicy != historyi.TransactionPolicyPassive {
		return serviceerror.NewInternal("transactionMgrForNewWorkflow createAsZombie encountered target workflow policy not being passive")
	}

	// release lock on current workflow, since current cluster maybe the active cluster
	// and events maybe reapplied to current workflow
	currentWorkflow.GetReleaseFn()(nil)

	return r.persistBypassCurrent(ctx, archetypeID, targetWorkflow, targetWorkflowPolicy)
}

// createBypassCurrent persists the incoming execution state as-is without creating or updating the
// current execution record. Unlike createAsZombie, it deliberately performs no suppression and no
// workflow state transition.
func (r *nDCTransactionMgrForNewWorkflowImpl) createBypassCurrent(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	targetWorkflow Workflow,
) error {
	return r.persistBypassCurrent(ctx, archetypeID, targetWorkflow, historyi.TransactionPolicyPassive)
}

func (r *nDCTransactionMgrForNewWorkflowImpl) persistBypassCurrent(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	targetWorkflow Workflow,
	targetWorkflowPolicy historyi.TransactionPolicy,
) error {

	ms := targetWorkflow.GetMutableState()

	// A replication task can create a run that this cluster already has as a non-current run: a
	// redelivered or late first SyncVersionedTransition task (IsFirstSync rebuilds the run from event 1),
	// or a start-events task for a run that reached this cluster another way (e.g. a sync replication
	// pull). Every event of such a run is already applied here, and the current run may share its
	// prefix (a reset or a retry of it), so reapplying the rebuilt run's events would deliver its
	// signals (and other reapplicable events) a second time (INV-CHAOS1). The persist below would fail
	// with WorkflowConditionFailedError anyway, but only after the reapply. Check first, and report a
	// duplicate so callers fall through to their existing-run handling.
	exists, err := r.transactionMgr.CheckWorkflowExists(
		ctx,
		namespace.ID(ms.GetExecutionInfo().GetNamespaceId()),
		ms.GetExecutionInfo().GetWorkflowId(),
		ms.GetExecutionState().GetRunId(),
		archetypeID,
	)
	if err != nil {
		return err
	}
	if exists {
		return consts.ErrDuplicate
	}

	// Skip reapplication when the run was sent by the workflow's active cluster: that cluster
	// already has every event in the run, so reapplying would only send its own events back to it.
	reapplyEvents := !r.isSentByActiveCluster(ctx, ms)

	// Read the candidates before closing the transaction, which clears them.
	var eventReapplyCandidates []*historypb.HistoryEvent
	if reapplyEvents {
		eventReapplyCandidates = ms.GetReapplyCandidateEvents()
	}
	targetWorkflowSnapshot, targetWorkflowEventsSeq, err := ms.CloseTransactionAsSnapshot(
		ctx,
		targetWorkflowPolicy,
	)
	if err != nil {
		return err
	}

	if reapplyEvents {
		if err := r.reapplyTargetEvents(ctx, targetWorkflow, targetWorkflowEventsSeq, eventReapplyCandidates); err != nil {
			return err
		}
	}

	// The target workflow is non-current, so do not create or update the current record.
	createMode := persistence.CreateWorkflowModeBypassCurrent
	prevRunID := ""
	prevLastWriteVersion := int64(0)
	err = targetWorkflow.GetContext().CreateWorkflowExecution(
		ctx,
		r.shardContext,
		createMode,
		prevRunID,
		prevLastWriteVersion,
		ms,
		targetWorkflowSnapshot,
		targetWorkflowEventsSeq,
		historyi.TransactionPolicyPassive,
	)
	switch err.(type) {
	case nil:
		return nil
	case *persistence.WorkflowConditionFailedError:
		// workflow already created
		return nil
	default:
		return err
	}
}

// isSentByActiveCluster reports whether the replicated run was sent by the cluster that is active
// for its workflow. It returns false when the source is unknown, which keeps reapplication.
func (r *nDCTransactionMgrForNewWorkflowImpl) isSentByActiveCluster(
	ctx context.Context,
	ms historyi.MutableState,
) bool {
	sourceClusterName := replicationTaskInfoFromContext(ctx).sourceClusterName
	if sourceClusterName == "" {
		return false
	}
	executionInfo := ms.GetExecutionInfo()
	namespaceEntry, err := r.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(executionInfo.GetNamespaceId()))
	if err != nil {
		return false
	}
	return namespaceEntry.ActiveClusterName(namespace.RoutingKey{ID: executionInfo.GetWorkflowId()}) == sourceClusterName
}

func (r *nDCTransactionMgrForNewWorkflowImpl) reapplyTargetEvents(
	ctx context.Context,
	targetWorkflow Workflow,
	targetWorkflowEventsSeq []*persistence.WorkflowEvents,
	eventReapplyCandidates []*historypb.HistoryEvent,
) error {
	if len(targetWorkflowEventsSeq) != 0 {
		return targetWorkflow.GetContext().ReapplyEvents(
			ctx,
			r.shardContext,
			targetWorkflowEventsSeq,
		)
	}
	if len(eventReapplyCandidates) == 0 {
		return nil
	}
	ms := targetWorkflow.GetMutableState()
	eventsToApply := []*persistence.WorkflowEvents{
		{
			NamespaceID: ms.GetExecutionInfo().NamespaceId,
			WorkflowID:  ms.GetExecutionInfo().WorkflowId,
			RunID:       ms.GetExecutionState().RunId,
			Events:      eventReapplyCandidates,
		},
	}
	return targetWorkflow.GetContext().ReapplyEvents(
		ctx,
		r.shardContext,
		eventsToApply,
	)
}

func (r *nDCTransactionMgrForNewWorkflowImpl) suppressCurrentAndCreateAsCurrent(
	ctx context.Context,
	currentWorkflow Workflow,
	targetWorkflow Workflow,
) error {

	currentWorkflowPolicy, err := currentWorkflow.SuppressBy(
		targetWorkflow,
		r.shardContext.GetMetricsHandler(),
	)
	if err != nil {
		return err
	}
	if err := targetWorkflow.Revive(ctx, r.taskRefresher); err != nil {
		return err
	}

	return currentWorkflow.GetContext().UpdateWorkflowExecutionWithNew(
		ctx,
		r.shardContext,
		persistence.UpdateWorkflowModeUpdateCurrent,
		targetWorkflow.GetContext(),
		targetWorkflow.GetMutableState(),
		currentWorkflowPolicy,
		historyi.TransactionPolicyPassive.Ptr(),
	)
}

func (r *nDCTransactionMgrForNewWorkflowImpl) executeTransaction(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	transactionPolicy nDCTransactionPolicy,
	currentWorkflow Workflow,
	targetWorkflow Workflow,
) (retError error) {

	defer func() {
		if rec := recover(); rec != nil {
			r.cleanupTransaction(currentWorkflow, targetWorkflow, errPanic)
			panic(rec)
		} else {
			r.cleanupTransaction(currentWorkflow, targetWorkflow, retError)
		}
	}()

	switch transactionPolicy {
	case nDCTransactionPolicyCreateAsCurrent:
		return r.createAsCurrent(
			ctx,
			currentWorkflow,
			targetWorkflow,
		)

	case nDCTransactionPolicyCreateAsZombie:
		return r.createAsZombie(
			ctx,
			archetypeID,
			currentWorkflow,
			targetWorkflow,
		)

	case nDCTransactionPolicyCreateBypassCurrent:
		return r.createBypassCurrent(
			ctx,
			archetypeID,
			targetWorkflow,
		)

	case nDCTransactionPolicySuppressCurrentAndCreateAsCurrent:
		return r.suppressCurrentAndCreateAsCurrent(
			ctx,
			currentWorkflow,
			targetWorkflow,
		)

	default:
		return serviceerror.NewInternalf("transactionMgr: encountered unknown transaction type: %v", transactionPolicy)
	}
}

func (r *nDCTransactionMgrForNewWorkflowImpl) cleanupTransaction(
	currentWorkflow Workflow,
	targetWorkflow Workflow,
	err error,
) {

	if currentWorkflow != nil {
		currentWorkflow.GetReleaseFn()(err)
	}
	if targetWorkflow != nil {
		targetWorkflow.GetReleaseFn()(err)
	}
}
