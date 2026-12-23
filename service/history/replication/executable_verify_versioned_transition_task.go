package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	common2 "go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/common/persistence/versionhistory"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/softassert"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/history/consts"
)

type (
	ExecutableVerifyVersionedTransitionTask struct {
		ProcessToolBox

		definition.WorkflowKey
		ExecutableTask

		taskAttr *replicationspb.VerifyVersionedTransitionTaskAttributes
	}
)

var _ ctasks.Task = (*ExecutableVerifyVersionedTransitionTask)(nil)
var _ TrackableExecutableTask = (*ExecutableVerifyVersionedTransitionTask)(nil)

func NewExecutableVerifyVersionedTransitionTask(
	processToolBox ProcessToolBox,
	taskID int64,
	taskCreationTime time.Time,
	sourceClusterName string,
	sourceShardKey ClusterShardKey,
	replicationTask *replicationspb.ReplicationTask,
) *ExecutableVerifyVersionedTransitionTask {
	task := replicationTask.GetVerifyVersionedTransitionTaskAttributes()
	if task.ArchetypeId == chasm.UnspecifiedArchetypeID {
		task.ArchetypeId = chasm.WorkflowArchetypeID
	}
	return &ExecutableVerifyVersionedTransitionTask{
		ProcessToolBox: processToolBox,

		WorkflowKey: definition.NewWorkflowKey(task.NamespaceId, task.WorkflowId, task.RunId),
		ExecutableTask: NewExecutableTask(
			processToolBox,
			taskID,
			metrics.VerifyVersionedTransitionTaskScope,
			taskCreationTime,
			time.Now().UTC(),
			sourceClusterName,
			sourceShardKey,
			replicationTask,
		),
		taskAttr: task,
	}
}

func (e *ExecutableVerifyVersionedTransitionTask) QueueID() any {
	return e.WorkflowKey
}

func (e *ExecutableVerifyVersionedTransitionTask) Execute() (retErr error) {
	if e.TerminalState() {
		return nil
	}
	e.MarkExecutionStart()

	emitLifecycle := e.Config.EmitReplicationLifecycleEvents()
	if emitLifecycle {
		emitReplicationExecuting(e.ProcessToolBox, e.ReplicationTask(), e.WorkflowKey, wideevents.ReplTaskVerifyVersionedTransition, int32(e.Attempt()), e.SourceClusterName(), e.SourceShardKey().ShardID)
	}

	// inspectedMS is the mutable-state snapshot examined during verification, captured for the
	// best-effort "applied" lifecycle event emitted below.
	var inspectedMS *persistencespb.WorkflowMutableState
	var backfillDetails map[string]any
	defer func() {
		if emitLifecycle {
			e.emitReplicationVerifyApplied(inspectedMS, retErr, backfillDetails)
		}
	}()

	callerInfo := getReplicaitonCallerInfo(e.GetPriority())
	namespaceName, apply, nsError := e.GetNamespaceInfo(headers.SetCallerInfo(
		context.Background(),
		callerInfo,
	), e.NamespaceID, e.WorkflowID)
	if nsError != nil {
		return nsError
	} else if !apply {
		e.Logger.Warn("Skipping the replication task",
			tag.WorkflowNamespaceID(e.NamespaceID),
			tag.WorkflowID(e.WorkflowID),
			tag.WorkflowRunID(e.RunID),
			tag.TaskID(e.TaskID()),
		)
		metrics.ReplicationTasksSkipped.With(e.MetricsHandler).Record(
			1,
			metrics.OperationTag(metrics.VerifyVersionedTransitionTaskScope),
			metrics.NamespaceTag(namespaceName),
		)
		return nil
	}

	ctx, cancel := newTaskContext(namespaceName, e.Config.ReplicationTaskApplyTimeout(), callerInfo)
	defer cancel()
	// Events it backfills are fetched from the source, not carried by the task.
	ctx = setReplicationTaskOrigin(ctx, e.ExecutableTask, "")

	ms, err := e.getMutableState(ctx, e.RunID)
	inspectedMS = ms
	if err != nil {
		switch err.(type) {
		case *serviceerror.NotFound:
			return serviceerrors.NewSyncState(
				"missing mutable state, resend",
				e.NamespaceID,
				e.WorkflowID,
				e.RunID,
				e.taskAttr.GetArchetypeId(),
				nil,
				nil,
			)
		default:
			return err
		}
	}

	transitionHistory := ms.GetExecutionInfo().TransitionHistory
	if len(transitionHistory) == 0 {
		return serviceerrors.NewSyncState(
			"mutable state is not up to date",
			e.NamespaceID,
			e.WorkflowID,
			e.RunID,
			e.taskAttr.GetArchetypeId(),
			nil,
			ms.GetExecutionInfo().VersionHistories,
		)
	}
	err = transitionhistory.StalenessCheck(transitionHistory, e.ReplicationTask().VersionedTransition)

	// case 1: VersionedTransition is up-to-date on current mutable state
	if err == nil {
		rawTaskInfo := e.ReplicationTask().GetRawTaskInfo()
		historyCapturedAtCreation := rawTaskInfo != nil && rawTaskInfo.GetCurrentVersionHistory() != nil

		if !historyCapturedAtCreation || len(e.taskAttr.EventVersionHistory) == 0 {
			if ms.GetNextEventId() < e.taskAttr.NextEventId {
				return softassert.UnexpectedDataLoss(e.Logger, "Workflow event missed",
					fmt.Errorf("NamespaceId: %v, workflowId: %v, runId: %v, expected last eventId: %v, versionedTransition: %v",
						e.NamespaceID, e.WorkflowID, e.RunID, e.taskAttr.NextEventId-1, e.ReplicationTask().VersionedTransition))
			}
			return e.verifyNewRunExist(ctx, true)
		}

		targetHistory := &historyspb.VersionHistory{
			Items: e.taskAttr.EventVersionHistory,
		}
		currentHistory, err := versionhistory.GetCurrentVersionHistory(ms.GetExecutionInfo().VersionHistories)
		if err != nil {
			return softassert.UnexpectedDataLoss(e.Logger, "Workflow event version history is missing", err)
		}
		lcaItem, err := versionhistory.FindLCAVersionHistoryItem(currentHistory, targetHistory)
		if err != nil {
			return softassert.UnexpectedDataLoss(e.Logger, "Workflow event version history is missing", err)
		}
		lastItem, err := versionhistory.GetLastVersionHistoryItem(targetHistory)
		if err != nil {
			return err
		}
		if !versionhistory.IsEqualVersionHistoryItem(lcaItem, lastItem) {
			return softassert.UnexpectedDataLoss(e.Logger, "Workflow event missed",
				fmt.Errorf("NamespaceId: %v, workflowId: %v, runId: %v, expected last eventId: %v, expected last event version: %v, versionedTransition: %v",
					e.NamespaceID, e.WorkflowID, e.RunID, lastItem.EventId, lastItem.Version, e.ReplicationTask().VersionedTransition))
		}
		return e.verifyNewRunExist(ctx, true)
	}

	// case 2: verify task has newer VersionedTransition, need to sync state
	if transitionhistory.Compare(e.ReplicationTask().VersionedTransition, transitionhistory.LastVersionedTransition(transitionHistory)) > 0 {
		return serviceerrors.NewSyncState(
			"mutable state not up to date",
			e.NamespaceID,
			e.WorkflowID,
			e.RunID,
			e.taskAttr.GetArchetypeId(),
			transitionhistory.LastVersionedTransition(transitionHistory),
			ms.GetExecutionInfo().VersionHistories,
		)
	}
	// case 3: state transition is on non-current branch, but no event to verify
	if e.taskAttr.NextEventId == common2.EmptyEventID {
		return e.verifyNewRunExist(ctx, false)
	}

	if len(e.taskAttr.EventVersionHistory) == 0 {
		// no events to verify
		return nil
	}

	targetHistory := &historyspb.VersionHistory{
		Items: e.taskAttr.EventVersionHistory,
	}

	lcaItem, _, err := versionhistory.FindLCAVersionHistoryItemAndIndex(ms.GetExecutionInfo().VersionHistories, targetHistory)
	if err != nil {
		return err
	}
	lastItem, err := versionhistory.GetLastVersionHistoryItem(targetHistory)
	if err != nil {
		return err
	}
	// case 4: event on non-current branch are up-to-date
	if versionhistory.IsEqualVersionHistoryItem(lcaItem, lastItem) {
		return e.verifyNewRunExist(ctx, false)
	}
	// case 5: event on non-current branch are not up-to-date, we need to backfill events
	startEventVersion, err := versionhistory.GetVersionHistoryEventVersion(targetHistory, lcaItem.EventId+1)
	if err != nil {
		return err
	}
	backfillDetails = map[string]any{
		"recovery_action":     wideevents.ReplRecoveryActionResendHistory,
		"first_event_id":      lcaItem.EventId + 1,
		"first_event_version": startEventVersion,
		"last_event_id":       lastItem.EventId,
		"last_event_version":  lastItem.Version,
	}
	return e.BackFillEvents(
		ctx,
		e.SourceClusterName(),
		e.WorkflowKey,
		lcaItem.EventId+1,
		startEventVersion,
		lastItem.EventId,
		lastItem.Version,
		e.taskAttr.NewRunId,
	)
}

// verifyNewRunExist confirms the continue-as-new successor (NewRunId) is present on this cluster.
//
// onCurrentBranch distinguishes the caller. On the current branch (case 1) the successor was created
// atomically with the parent's CAN transition, which is already applied — so a miss is a genuine gap
// (created-then-removed / corruption) and remains non-retryable DataLoss so it stays visible. On a
// non-current branch (cases 3 & 4) the successor may legitimately not be materialized yet (replication
// lag, or a losing multi-cluster CAN-conflict branch), so we recover by resending it via SyncState
// rather than dead-lettering.
func (e *ExecutableVerifyVersionedTransitionTask) verifyNewRunExist(ctx context.Context, onCurrentBranch bool) error {
	if len(e.taskAttr.NewRunId) == 0 {
		return nil
	}
	_, err := e.getMutableState(ctx, e.taskAttr.NewRunId)
	switch err.(type) {
	case nil:
		return nil
	case *serviceerror.NotFound:
		if onCurrentBranch {
			return softassert.UnexpectedDataLoss(e.Logger, "workflow new run not found",
				fmt.Errorf("NamespaceId: %v, workflowId: %v, runId: %v, newRunId: %v",
					e.NamespaceID, e.WorkflowID, e.RunID, e.taskAttr.NewRunId))
		}
		// Non-current branch: re-pull the new run from the source, mirroring the parent-resend in
		// Execute (cases 2 & 5) and #7757. SyncState handles every outcome (present->create,
		// source-missing->cleanup, transient->retry) without dead-lettering; genuinely unrecoverable
		// cases still DLQ via the bounded retry policy.
		return serviceerrors.NewSyncState(
			"new run not replicated yet",
			e.NamespaceID,
			e.WorkflowID,
			e.taskAttr.NewRunId,
			e.taskAttr.GetArchetypeId(),
			nil,
			nil,
		)
	default:
		return err
	}
}

func (e *ExecutableVerifyVersionedTransitionTask) getMutableState(ctx context.Context, runId string) (_ *persistencespb.WorkflowMutableState, retError error) {
	shardContext, err := e.ShardController.GetShardByNamespaceWorkflow(
		namespace.ID(e.NamespaceID),
		e.WorkflowID,
	)
	if err != nil {
		return nil, err
	}
	wfContext, release, err := e.WorkflowCache.GetOrCreateChasmExecution(
		ctx,
		shardContext,
		namespace.ID(e.NamespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: e.WorkflowID,
			RunId:      runId,
		},
		e.taskAttr.GetArchetypeId(),
		locks.PriorityHigh,
	)
	if err != nil {
		return nil, err
	}
	defer func() { release(retError) }()
	ms, err := wfContext.LoadMutableState(ctx, shardContext)
	if err != nil {
		return nil, err
	}

	return ms.CloneToProto(), nil
}

func (e *ExecutableVerifyVersionedTransitionTask) HandleErr(err error) error {
	metrics.ReplicationTasksErrorByType.With(e.MetricsHandler).Record(
		1,
		metrics.OperationTag(metrics.VerifyVersionedTransitionTaskScope),
		metrics.NamespaceTag(e.NamespaceName()),
		metrics.ServiceErrorTypeTag(err),
	)
	if errors.Is(err, consts.ErrDuplicate) {
		e.MarkTaskDuplicated()
		return nil
	}
	e.Logger.Error("VerifyVersionedTransition replication task encountered error",
		tag.WorkflowNamespaceID(e.NamespaceID),
		tag.WorkflowID(e.WorkflowID),
		tag.WorkflowRunID(e.RunID),
		tag.TaskID(e.TaskID()),
		tag.Error(err),
	)
	details := map[string]any{}
	if _, ok := err.(*serviceerrors.SyncState); ok {
		details["recovery_action"] = wideevents.ReplRecoveryActionSyncState
	}
	emitExecutableTaskError(e.ExecutableTask, wideevents.ReplOperationStandbyVerification, "Standby versioned transition verification failed", err, details)
	switch taskErr := err.(type) {
	case *serviceerrors.SyncState:
		callerInfo := getReplicaitonCallerInfo(e.GetPriority())
		namespaceName, _, nsError := e.GetNamespaceInfo(headers.SetCallerInfo(
			context.Background(),
			callerInfo,
		), e.NamespaceID, e.WorkflowID)
		if nsError != nil {
			return err
		}
		ctx, cancel := newTaskContext(namespaceName, e.Config.ReplicationTaskApplyTimeout(), callerInfo)
		defer cancel()

		if doContinue, syncStateErr := e.SyncState(
			ctx,
			taskErr,
			ResendAttempt,
		); syncStateErr != nil || !doContinue {
			if syncStateErr != nil {
				e.Logger.Error("VerifyVersionedTransition replication task encountered error during sync state",
					tag.WorkflowNamespaceID(e.NamespaceID),
					tag.WorkflowID(e.WorkflowID),
					tag.WorkflowRunID(e.RunID),
					tag.TaskID(e.TaskID()),
					tag.Error(syncStateErr),
				)
				emitExecutableTaskError(e.ExecutableTask, wideevents.ReplOperationStandbyVerificationSyncState, "Standby verification recovery failed during sync state", syncStateErr, nil)
				return err
			}
			return nil
		}
		return e.Execute()
	case *serviceerror.NotFound:
		e.Logger.Error(
			"workflow not found in source cluster, proceed to cleanup",
			tag.WorkflowNamespaceID(e.NamespaceID),
			tag.WorkflowID(e.WorkflowID),
			tag.WorkflowRunID(e.RunID),
		)
		// workflow is not found in source cluster, cleanup workflow in target cluster.
		// This handles workflow deletion from source cluster and this is optional as deletion operation will replicate to target clusters.
		deletionTask := NewExecutableDeleteExecutionTask(e.ProcessToolBox, e.TaskID(), e.TaskCreationTime(), e.SourceClusterName(), e.SourceShardKey(), e.ReplicationTask())
		return deletionTask.Execute()
	default:
		return err
	}
}
