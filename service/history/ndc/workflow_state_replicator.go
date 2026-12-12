//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination workflow_state_replicator_mock.go

package ndc

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	otellog "go.opentelemetry.io/otel/log"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/historybuilder"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
)

type (
	WorkflowStateReplicator interface {
		SyncWorkflowState(
			ctx context.Context,
			request *historyservice.ReplicateWorkflowStateRequest,
		) error
		ReplicateVersionedTransition(
			ctx context.Context,
			archetypeID chasm.ArchetypeID,
			versionedTransition *replicationspb.VersionedTransitionArtifact,
			sourceClusterName string,
		) error
	}

	WorkflowStateReplicatorImpl struct {
		shardContext                 historyi.ShardContext
		namespaceRegistry            namespace.Registry
		workflowCache                wcache.Cache
		clusterMetadata              cluster.Metadata
		executionMgr                 persistence.ExecutionManager
		historySerializer            serialization.Serializer
		transactionMgr               TransactionManager
		persistenceRateLimiter       quotas.RequestRateLimiter
		persistenceRateLimiterConfig dynamicconfig.TypedPropertyFnWithNamespaceFilter[dynamicconfig.HistoryReplicationRateLimiterSettings]
		logger                       log.Logger
		eventLogger                  otellog.Logger
		taskRefresher                workflow.TaskRefresher
		testHooks                    testhooks.TestHooks
	}

	replicationTaskInfoContextKey struct{}

	replicationTaskInfo struct {
		isForceReplication bool
		workflowStatus     enumspb.WorkflowExecutionStatus
		// sourceClusterName is the cluster that sent the replicated state.
		sourceClusterName string
	}
)

func NewWorkflowStateReplicator(
	shardContext historyi.ShardContext,
	workflowCache wcache.Cache,
	eventsReapplier EventsReapplier,
	eventSerializer serialization.Serializer,
	persistenceRateLimiter quotas.RequestRateLimiter,
	logger log.Logger,
	eventLogger otellog.Logger,
	testHooks testhooks.TestHooks,
) *WorkflowStateReplicatorImpl {

	logger = log.With(logger, tag.ComponentWorkflowStateReplicator)
	return &WorkflowStateReplicatorImpl{
		shardContext:                 shardContext,
		namespaceRegistry:            shardContext.GetNamespaceRegistry(),
		workflowCache:                workflowCache,
		clusterMetadata:              shardContext.GetClusterMetadata(),
		executionMgr:                 shardContext.GetExecutionManager(),
		historySerializer:            eventSerializer,
		transactionMgr:               NewTransactionManager(shardContext, workflowCache, eventsReapplier, logger, false),
		persistenceRateLimiter:       persistenceRateLimiter,
		persistenceRateLimiterConfig: shardContext.GetConfig().HistoryReplicationRateLimiter,
		logger:                       logger,
		eventLogger:                  eventLogger,
		taskRefresher:                workflow.NewTaskRefresher(shardContext),
		testHooks:                    testHooks,
	}
}

func (r *WorkflowStateReplicatorImpl) SyncWorkflowState(
	ctx context.Context,
	request *historyservice.ReplicateWorkflowStateRequest,
) (retError error) {
	executionInfo := request.GetWorkflowState().GetExecutionInfo()
	executionState := request.GetWorkflowState().GetExecutionState()
	namespaceID := namespace.ID(executionInfo.GetNamespaceId())
	wid := executionInfo.GetWorkflowId()
	rid := executionState.GetRunId()
	defer func() {
		if retError != nil {
			r.emitReplicationApplyError(
				ctx, wideevents.ReplTaskSyncWorkflowState, request.GetRemoteCluster(), executionInfo, executionState,
				"snapshot", "Failed to apply replicated workflow state", retError)
		}
	}()
	if executionState.State != enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
		return serviceerror.NewInternal("Replicate non completed workflow state is not supported.")
	}
	ctx = withReplicationTaskInfo(ctx, replicationTaskInfo{
		isForceReplication: request.GetIsForceReplication(),
		workflowStatus:     executionState.GetStatus(),
		sourceClusterName:  request.GetRemoteCluster(),
	})

	// SyncWorkflowState is not used by new state-based replication stack,
	// but CHASM only uses state-based replication, so we can continue to use
	// GetOrCreateWorkflowExecution here.
	wfCtx, releaseFn, err := r.workflowCache.GetOrCreateWorkflowExecution(
		ctx,
		r.shardContext,
		namespaceID,
		&commonpb.WorkflowExecution{
			WorkflowId: wid,
			RunId:      rid,
		},
		locks.PriorityHigh,
	)
	if err != nil {
		return err
	}
	defer func() {
		if rec := recover(); rec != nil {
			releaseFn(errPanic)
			panic(rec)
		}
		releaseFn(retError)
	}()

	// Handle existing workflows
	ms, err := wfCtx.LoadMutableState(ctx, r.shardContext)
	switch err.(type) {
	case *serviceerror.NotFound:
		// no-op, continue to replicate workflow state
	case nil:
		if len(request.WorkflowState.ExecutionInfo.TransitionHistory) != 0 {
			return r.applySnapshotWhenWorkflowExist(ctx, namespaceID, wid, rid, chasm.WorkflowArchetypeID, wfCtx, releaseFn, ms, request.WorkflowState, nil, nil, request.RemoteCluster)
		}
		// workflow exists, do resend if version histories are not match.
		localVersionHistory, err := versionhistory.GetCurrentVersionHistory(ms.GetExecutionInfo().GetVersionHistories())
		if err != nil {
			return err
		}
		localHistoryLastItem, err := versionhistory.GetLastVersionHistoryItem(localVersionHistory)
		if err != nil {
			return err
		}
		incomingVersionHistory, err := versionhistory.GetCurrentVersionHistory(request.GetWorkflowState().GetExecutionInfo().GetVersionHistories())
		if err != nil {
			return err
		}
		incomingHistoryLastItem, err := versionhistory.GetLastVersionHistoryItem(incomingVersionHistory)
		if err != nil {
			return err
		}
		if !versionhistory.IsEqualVersionHistoryItem(localHistoryLastItem, incomingHistoryLastItem) {
			return serviceerrors.NewRetryReplication(
				"Failed to sync workflow state due to version history mismatch",
				namespaceID.String(),
				wid,
				rid,
				localHistoryLastItem.GetEventId(),
				localHistoryLastItem.GetVersion(),
				common.EmptyEventID,
				common.EmptyVersion,
			)
		}

		// release the workflow lock here otherwise SyncHSM will deadlock
		releaseFn(nil)

		engine, err := r.shardContext.GetEngine(ctx)
		if err != nil {
			return err
		}

		// we don't care about activity state here as activity can't run after workflow is closed.
		return engine.SyncHSM(ctx, &historyi.SyncHSMRequest{
			WorkflowKey: ms.GetWorkflowKey(),
			StateMachineNode: &persistencespb.StateMachineNode{
				Children: executionInfo.SubStateMachinesByType,
			},
			EventVersionHistory: incomingVersionHistory,
		})
	default:
		return err
	}
	skipParentVerification := request.GetIsForceReplication() && request.GetIsCloseTransferTaskAcked()
	return r.applySnapshotWhenWorkflowNotExist(
		ctx,
		namespaceID,
		wid,
		rid,
		chasm.WorkflowArchetypeID,
		wfCtx,
		releaseFn,
		request.GetWorkflowState(),
		request.RemoteCluster,
		nil,
		false,
		skipParentVerification,
		nil,
	)
}

func (r *WorkflowStateReplicatorImpl) getWorkflowContext(
	ctx context.Context,
	namespaceID namespace.ID,
	execution *commonpb.WorkflowExecution,
	archetypeID chasm.ArchetypeID,
) (historyi.WorkflowContext, historyi.ReleaseWorkflowContextFunc, error) {
	hook, ok := testhooks.Get(
		r.testHooks,
		testhooks.HistoryPassiveReplicationTest,
		namespaceID,
	)
	if ok && hook.UseTransientWorkflowContextForReplication(ctx) {
		metrics.HistoryPassiveReplicationTestHookCounter.With(r.shardContext.GetMetricsHandler()).Record(
			1,
			metrics.OperationTag("ReplicateVersionedTransition"),
		)
		wfCtx := workflow.NewContext(
			r.shardContext.GetConfig(),
			definition.NewWorkflowKey(namespaceID.String(), execution.GetWorkflowId(), execution.GetRunId()),
			archetypeID,
			r.logger,
			r.shardContext.GetThrottledLogger(),
			r.shardContext.GetMetricsHandler(),
			nil,
			r.testHooks,
		)
		if err := wfCtx.Lock(ctx, locks.PriorityHigh); err != nil {
			return nil, nil, err
		}
		var releaseOnce sync.Once
		return wfCtx, func(error) {
			releaseOnce.Do(func() {
				wfCtx.Clear()
				wfCtx.Unlock()
			})
		}, nil
	}
	return r.workflowCache.GetOrCreateChasmExecution(
		ctx,
		r.shardContext,
		namespaceID,
		execution,
		archetypeID,
		locks.PriorityHigh,
	)
}

//nolint:revive // cognitive complexity 37 (> max enabled 25)
func (r *WorkflowStateReplicatorImpl) ReplicateVersionedTransition(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	versionedTransitionArtifact *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
) (retError error) {
	if versionedTransitionArtifact.StateAttributes == nil {
		return serviceerror.NewInvalidArgument("both snapshot and mutation are nil")
	}

	_, snapshot, executionState, executionInfo, err := parseVersionedTransitionAttributes(versionedTransitionArtifact)
	if err != nil {
		return err
	}
	ctx = withReplicationTaskInfo(ctx, replicationTaskInfo{
		isForceReplication: versionedTransitionArtifact.GetIsForceReplication(),
		workflowStatus:     executionState.GetStatus(),
		sourceClusterName:  sourceClusterName,
	})

	namespaceID := namespace.ID(executionInfo.GetNamespaceId())
	wid := executionInfo.GetWorkflowId()
	rid := executionState.GetRunId()

	// emitLifecycle gates the best-effort applied/error lifecycle event; computed once here so the
	// gate lives at the call site, like the other replication lifecycle emitters.
	emitLifecycle := r.eventLogger != nil && r.shardContext.GetConfig().EmitReplicationLifecycleEvents()
	// ms is the mutable state being applied; appliedMS is a snapshot of its post-apply state taken
	// under the workflow lock (see the releaseFn wrapper below) for the deferred emit. Reading the
	// live ms after the lock is released would race with the next writer.
	var ms historyi.MutableState
	var appliedMS *persistencespb.WorkflowMutableState
	captureMutableState := func(createdMS historyi.MutableState) { ms = createdMS }
	origin := wideevents.ReplicationTaskOriginFromContext(ctx)
	defer func() {
		if emitLifecycle && retError == nil {
			r.emitReplicationVersionedTransitionApplied(namespaceID, wid, rid, appliedMS, sourceClusterName, origin)
		} else if emitLifecycle {
			r.emitReplicationVersionedTransitionApplyError(
				ctx, wideevents.ReplTaskSyncVersionedTransition, sourceClusterName, executionInfo, executionState,
				versionedTransitionArtifact, "Failed to apply replicated versioned transition", retError)
		}
	}()

	wfCtx, releaseFn, err := r.getWorkflowContext(
		ctx,
		namespaceID,
		&commonpb.WorkflowExecution{WorkflowId: wid, RunId: rid},
		archetypeID,
	)
	if err != nil {
		return err
	}
	if emitLifecycle {
		// Snapshot the post-apply mutable state at release time: the only point that is both after
		// the apply (which mutates ms in place) and still under the workflow lock, since the apply
		// releases via the transaction manager.
		innerReleaseFn := releaseFn
		releaseFn = func(err error) {
			if err == nil && appliedMS == nil && ms != nil {
				appliedMS = ms.CloneToProto()
			}
			innerReleaseFn(err)
		}
	}
	defer func() {
		if rec := recover(); rec != nil {
			releaseFn(errPanic)
			panic(rec)
		}
		releaseFn(retError)
	}()
	if versionedTransitionArtifact.IsFirstSync {
		// this is the first replication task for this workflow
		// TODO: Handle reset case to reduce the amount of history events write
		continueProcess, err := r.handleFirstReplicationTask(ctx, archetypeID, wfCtx, versionedTransitionArtifact, sourceClusterName, captureMutableState)
		if err != nil || !continueProcess {
			return err
		}
	}

	ms, err = wfCtx.LoadMutableState(ctx, r.shardContext)
	switch err.(type) {
	case *serviceerror.NotFound:
		return r.applySnapshot(ctx, namespaceID, wid, rid, archetypeID, wfCtx, releaseFn, nil, versionedTransitionArtifact, sourceClusterName, captureMutableState)
	case nil:
		localTransitionHistory := ms.GetExecutionInfo().TransitionHistory
		if len(localTransitionHistory) == 0 {
			// This could happen when versioned transition feature is just enabled
			// TODO: Revisit these logic when working on roll out/back plan
			if snapshot == nil {
				return serviceerrors.NewSyncState(
					"failed to apply versioned transition due to missing snapshot",
					namespaceID.String(),
					wid,
					rid,
					archetypeID,
					nil,
					ms.GetExecutionInfo().VersionHistories,
				)
			}
			localCurrentHistory, err := versionhistory.GetCurrentVersionHistory(ms.GetExecutionInfo().VersionHistories)
			if err != nil {
				return err
			}
			localLastHistoryItem, err := versionhistory.GetLastVersionHistoryItem(localCurrentHistory)
			if err != nil {
				return err
			}
			sourceCurrentHistory, err := versionhistory.GetCurrentVersionHistory(executionInfo.VersionHistories)
			if err != nil {
				return err
			}
			sourceLastHistoryItem, err := versionhistory.GetLastVersionHistoryItem(sourceCurrentHistory)
			if err != nil {
				return err
			}
			sourceTransitionHistory := executionInfo.TransitionHistory
			localLastWriteVersion, err := ms.GetLastWriteVersion()
			if err != nil {
				return err
			}
			sourceLastWriteVersion := transitionhistory.LastVersionedTransition(sourceTransitionHistory).NamespaceFailoverVersion

			if localLastWriteVersion > sourceLastWriteVersion {
				// local is newer, try backfill events
				releaseFn(nil)
				return r.backFillEvents(ctx, namespaceID, wid, rid, executionInfo.VersionHistories, versionedTransitionArtifact.EventBatches, versionedTransitionArtifact.NewRunInfo, sourceClusterName, transitionhistory.LastVersionedTransition(sourceTransitionHistory))
			}
			if localLastWriteVersion < sourceLastWriteVersion ||
				localLastHistoryItem.GetEventId() <= sourceLastHistoryItem.EventId {
				return r.applySnapshot(ctx, namespaceID, wid, rid, archetypeID, wfCtx, releaseFn, ms, versionedTransitionArtifact, sourceClusterName, nil)
			}
			return consts.ErrDuplicate
		}

		sourceTransitionHistory := executionInfo.TransitionHistory
		err = transitionhistory.StalenessCheck(localTransitionHistory, transitionhistory.LastVersionedTransition(sourceTransitionHistory))
		switch {
		case err == nil:
			return consts.ErrDuplicate
		case errors.Is(err, consts.ErrStaleState):
			// local is stale, try to apply mutable state update
			if snapshot != nil {
				return r.applySnapshot(ctx, namespaceID, wid, rid, archetypeID, wfCtx, releaseFn, ms, versionedTransitionArtifact, sourceClusterName, nil)
			}
			return r.applyMutation(ctx, namespaceID, wid, rid, archetypeID, wfCtx, ms, releaseFn, versionedTransitionArtifact, sourceClusterName)
		case errors.Is(err, consts.ErrStaleReference):
			releaseFn(nil)
			return r.backFillEvents(ctx, namespaceID, wid, rid, executionInfo.VersionHistories, versionedTransitionArtifact.EventBatches, versionedTransitionArtifact.NewRunInfo, sourceClusterName, transitionhistory.LastVersionedTransition(sourceTransitionHistory))
		default:
			return err
		}
	default:
		return err
	}
}

// emitReplicationVersionedTransitionApplied emits a best-effort "applied" ReplicationLifecycle
// event summarizing post-apply mutable state. ms may be nil (e.g. a fresh apply via the NotFound
// path) in which case only identity fields are populated. It never affects control flow.
func (r *WorkflowStateReplicatorImpl) emitReplicationVersionedTransitionApplied(
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	ms *persistencespb.WorkflowMutableState,
	sourceClusterName string,
	origin wideevents.ReplicationTaskOrigin,
) {
	var nsName string
	if name, err := r.namespaceRegistry.GetNamespaceName(namespaceID); err == nil {
		nsName = name.String()
	}

	payload := wideevents.ReplicationLifecyclePayload{
		Phase:         wideevents.ReplicationApplied,
		TaskType:      wideevents.ReplTaskSyncVersionedTransition,
		Shard:         r.shardContext.GetShardID(),
		Namespace:     nsName,
		NamespaceID:   namespaceID.String(),
		WorkflowID:    workflowID,
		RunID:         runID,
		Outcome:       "applied",
		SourceCluster: sourceClusterName,
		SourceShard:   origin.ShardID,
		SourceTaskID:  origin.TaskID,
	}
	if origin.ApplyArtifactSource != "" {
		payload.Details = map[string]any{"apply_artifact_source": origin.ApplyArtifactSource}
	}
	if ms != nil {
		info := ms.GetExecutionInfo()
		state := ms.GetExecutionState()
		payload.State = state.GetState().String()
		payload.Status = state.GetStatus().String()
		payload.AppliedNextEventID = ms.GetNextEventId()
		if th := info.GetTransitionHistory(); len(th) > 0 {
			entries := make([]wideevents.VersionedTransitionEntry, 0, len(th))
			for _, vt := range th {
				entries = append(entries, wideevents.VersionedTransitionEntry{
					FailoverVersion: vt.GetNamespaceFailoverVersion(),
					TransitionCount: vt.GetTransitionCount(),
				})
			}
			payload.TransitionHistory = entries
			last := th[len(th)-1]
			payload.FailoverVersion = last.GetNamespaceFailoverVersion()
			payload.TransitionCount = last.GetTransitionCount()
		}
		if currentHistory, err := versionhistory.GetCurrentVersionHistory(info.GetVersionHistories()); err == nil {
			if lastItem, itemErr := versionhistory.GetLastVersionHistoryItem(currentHistory); itemErr == nil {
				payload.LastEventID = lastItem.GetEventId()
				payload.LastEventVersion = lastItem.GetVersion()
			}
			items := currentHistory.GetItems()
			history := make([]wideevents.VersionHistoryEntry, 0, len(items))
			for _, item := range items {
				history = append(history, wideevents.VersionHistoryEntry{
					EventID: item.GetEventId(),
					Version: item.GetVersion(),
				})
			}
			payload.EventVersionHistory = history
		}
		populateAppliedExecutionSummary(&payload, info)
		payload.PopulateParentInfo(info)
	}

	wideevents.Emit(r.eventLogger, payload)
}

func (r *WorkflowStateReplicatorImpl) emitReplicationVersionedTransitionApplyError(
	ctx context.Context,
	taskType string,
	sourceClusterName string,
	info *persistencespb.WorkflowExecutionInfo,
	state *persistencespb.WorkflowExecutionState,
	artifact *replicationspb.VersionedTransitionArtifact,
	message string,
	err error,
) {
	artifactKind := wideevents.ArtifactKindMutation
	if artifact.GetSyncWorkflowStateSnapshotAttributes() != nil {
		artifactKind = wideevents.ArtifactKindSnapshot
	}
	r.emitReplicationApplyError(ctx, taskType, sourceClusterName, info, state, artifactKind, message, err)
}

// emitReplicationApplyError extracts artifact identity before delegating to the apply-side adapter.
func (r *WorkflowStateReplicatorImpl) emitReplicationApplyError(
	ctx context.Context,
	taskType string,
	sourceClusterName string,
	info *persistencespb.WorkflowExecutionInfo,
	state *persistencespb.WorkflowExecutionState,
	artifactKind string,
	message string,
	err error,
) {
	payload := wideevents.ReplicationLifecyclePayload{
		TaskType:    taskType,
		NamespaceID: info.GetNamespaceId(),
		WorkflowID:  info.GetWorkflowId(),
		RunID:       state.GetRunId(),
	}
	if vt := transitionhistory.LastVersionedTransition(info.GetTransitionHistory()); vt != nil {
		payload.FailoverVersion = vt.GetNamespaceFailoverVersion()
		payload.TransitionCount = vt.GetTransitionCount()
	}
	details := map[string]any{
		"artifact_kind": artifactKind,
	}
	if errors.Is(err, consts.ErrDuplicate) {
		details["classification"] = wideevents.ReplErrorClassificationDuplicate
	}
	r.emitReplicationError(ctx, payload, sourceClusterName, wideevents.ReplOperationPassiveApply, message, err, details)
}

// emitReplicationError supplies fields authoritative on the applying cluster.
func (r *WorkflowStateReplicatorImpl) emitReplicationError(
	ctx context.Context,
	payload wideevents.ReplicationLifecyclePayload,
	sourceClusterName string,
	operation string,
	message string,
	err error,
	details map[string]any,
) {
	if r.eventLogger == nil || !r.shardContext.GetConfig().EmitReplicationLifecycleEvents() {
		return
	}

	origin := wideevents.ReplicationTaskOriginFromContext(ctx)
	if name, nsErr := r.namespaceRegistry.GetNamespaceName(namespace.ID(payload.NamespaceID)); nsErr == nil {
		payload.Namespace = name.String()
	}
	payload.Shard = r.shardContext.GetShardID()
	if sourceClusterName == "" {
		sourceClusterName = origin.ClusterName
	}
	payload.SourceCluster = sourceClusterName
	payload.SourceShard = origin.ShardID
	payload.SourceTaskID = origin.TaskID
	payload.Details = map[string]any{
		"target_cluster": r.clusterMetadata.GetCurrentClusterName(),
	}
	if origin.ApplyArtifactSource != "" {
		payload.Details["apply_artifact_source"] = origin.ApplyArtifactSource
	}
	wideevents.EmitReplicationError(r.eventLogger, payload, operation, message, err, details)
}

// populateAppliedExecutionSummary fills the post-apply mutable-state summary fields shared across
// applied lifecycle hooks. It is best-effort and nil-safe.
func populateAppliedExecutionSummary(
	payload *wideevents.ReplicationLifecyclePayload,
	info *persistencespb.WorkflowExecutionInfo,
) {
	payload.NewExecutionRunID = info.GetNewExecutionRunId()
	payload.ResetRunID = info.GetResetRunId()
	payload.SignalCount = info.GetSignalCount()
	payload.ActivityCount = info.GetActivityCount()
	payload.UserTimerCount = info.GetUserTimerCount()
	payload.ChildExecutionCount = info.GetChildExecutionCount()
	payload.UpdateCount = info.GetUpdateCount()
}

func parseVersionedTransitionAttributes(
	versionedTransition *replicationspb.VersionedTransitionArtifact,
) (
	mutation *replicationspb.SyncWorkflowStateMutationAttributes,
	snapshot *replicationspb.SyncWorkflowStateSnapshotAttributes,
	executionState *persistencespb.WorkflowExecutionState,
	executionInfo *persistencespb.WorkflowExecutionInfo,
	err error,
) {
	switch artifactType := versionedTransition.StateAttributes.(type) {
	case *replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes:
		snapshot = versionedTransition.GetSyncWorkflowStateSnapshotAttributes()
		executionState = snapshot.State.ExecutionState
		executionInfo = snapshot.State.ExecutionInfo
	case *replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes:
		mutation = versionedTransition.GetSyncWorkflowStateMutationAttributes()
		executionState = mutation.StateMutation.ExecutionState
		executionInfo = mutation.StateMutation.ExecutionInfo
	default:
		err = serviceerror.NewInvalidArgumentf("unknown artifact type %T", artifactType)
	}
	return
}

func (r *WorkflowStateReplicatorImpl) handleFirstReplicationTask(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
	captureMutableState func(historyi.MutableState),
) (continueProcess bool, retErr error) {
	mutation, snapshot, executionState, executionInfo, err := parseVersionedTransitionAttributes(versionedTransition)
	if err != nil {
		return false, err
	}

	// Separate logic based on whether there's a new run
	if versionedTransition.NewRunInfo == nil {
		return r.handleFirstReplicationTaskWithoutNewRun(
			ctx,
			archetypeID,
			wfCtx,
			executionInfo,
			executionState,
			mutation,
			snapshot,
			versionedTransition,
			sourceClusterName,
			captureMutableState,
		)
	}

	return r.handleFirstReplicationTaskWithNewRun(
		ctx,
		archetypeID,
		wfCtx,
		executionInfo,
		executionState,
		versionedTransition,
		sourceClusterName,
	)
}

func (r *WorkflowStateReplicatorImpl) handleFirstReplicationTaskWithoutNewRun(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	executionInfo *persistencespb.WorkflowExecutionInfo,
	executionState *persistencespb.WorkflowExecutionState,
	mutation *replicationspb.SyncWorkflowStateMutationAttributes,
	snapshot *replicationspb.SyncWorkflowStateSnapshotAttributes,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
	captureMutableState func(historyi.MutableState),
) (continueProcess bool, retErr error) {
	nsEntry, err := r.namespaceRegistry.GetNamespaceByID(namespace.ID(executionInfo.NamespaceId))
	if err != nil {
		return false, err
	}

	localMutableState := workflow.NewMutableState(
		r.shardContext,
		r.shardContext.GetEventsCache(),
		r.logger,
		nsEntry,
		executionInfo.WorkflowId,
		executionState.RunId,
		timestamp.TimeValue(executionState.StartTime),
	)
	if archetypeID == chasm.WorkflowArchetypeID {
		err = localMutableState.SetHistoryTree(executionInfo.WorkflowExecutionTimeout, executionInfo.WorkflowRunTimeout, executionState.RunId)
		if err != nil {
			return false, err
		}
	}

	newBranchToken, err := r.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespace.ID(executionInfo.NamespaceId),
		executionInfo.WorkflowId,
		executionState.RunId,
		sourceClusterName,
		wfCtx,
		localMutableState,
		executionInfo.VersionHistories,
		versionedTransition.EventBatches,
		true,
		"",
	)
	if err != nil {
		return false, err
	}

	defer func() {
		r.recordOrphanedBranchOnError(ctx, namespace.ID(executionInfo.NamespaceId), executionInfo.WorkflowId, executionState.RunId, archetypeID, newBranchToken, retErr)
	}()

	if mutation != nil {
		err = localMutableState.ApplyMutation(mutation.StateMutation)
	} else {
		err = localMutableState.ApplySnapshot(snapshot.State)
	}
	if err != nil {
		return false, err
	}

	err = r.taskRefresher.Refresh(ctx, localMutableState, false)
	if err != nil {
		return false, err
	}

	err = r.transactionMgr.CreateWorkflow(
		ctx,
		archetypeID,
		NewWorkflow(
			r.clusterMetadata,
			wfCtx,
			localMutableState,
			wcache.NoopReleaseFn,
		),
	)
	if errors.Is(err, consts.ErrDuplicate) {
		// CreateWorkflow returns ErrDuplicate when the run is already current, before it persists anything.
		// The existing run references the branch of an earlier attempt. The branch created above has a new
		// branch ID, so no execution references it.
		r.deleteDuplicateFirstSyncBranch(ctx, executionInfo, executionState, newBranchToken)
		return true, nil
	}
	if err == nil && captureMutableState != nil {
		captureMutableState(localMutableState)
	}

	return false, err
}

func (r *WorkflowStateReplicatorImpl) deleteDuplicateFirstSyncBranch(
	ctx context.Context,
	executionInfo *persistencespb.WorkflowExecutionInfo,
	executionState *persistencespb.WorkflowExecutionState,
	branchToken []byte,
) {
	if len(branchToken) == 0 {
		return
	}
	err := r.executionMgr.DeleteHistoryBranch(ctx, &persistence.DeleteHistoryBranchRequest{
		ShardID:     r.shardContext.GetShardID(),
		BranchToken: branchToken,
	})
	if err != nil {
		metrics.ReplicationOrphanedHistoryBranch.With(r.shardContext.GetMetricsHandler()).Record(1)
		r.emitReplicationError(ctx, wideevents.ReplicationLifecyclePayload{
			TaskType:    wideevents.ReplTaskSyncVersionedTransition,
			NamespaceID: executionInfo.GetNamespaceId(),
			WorkflowID:  executionInfo.GetWorkflowId(),
			RunID:       executionState.GetRunId(),
		}, "", wideevents.ReplOperationHistoryBranchCleanup, "Failed to delete history branch of duplicate first replication task; branch may be orphaned", err, map[string]any{
			"branch_token": base64.StdEncoding.EncodeToString(branchToken),
		})
	}
}

func (r *WorkflowStateReplicatorImpl) handleFirstReplicationTaskWithNewRun(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	executionInfo *persistencespb.WorkflowExecutionInfo,
	executionState *persistencespb.WorkflowExecutionState,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
) (continueProcess bool, retErr error) {
	if archetypeID != chasm.WorkflowArchetypeID {
		return false, serviceerror.NewInvalidArgument("Non workflow should not have new run")
	}
	nsEntry, err := r.namespaceRegistry.GetNamespaceByID(namespace.ID(executionInfo.NamespaceId))
	if err != nil {
		return false, err
	}

	// Build current run's mutable state with first batch of history events
	localMutableState := workflow.NewMutableState(
		r.shardContext,
		r.shardContext.GetEventsCache(),
		r.logger,
		nsEntry,
		executionInfo.WorkflowId,
		executionState.RunId,
		timestamp.TimeValue(executionState.StartTime),
	)

	err = localMutableState.SetHistoryTree(executionInfo.WorkflowExecutionTimeout, executionInfo.WorkflowRunTimeout, executionState.RunId)
	if err != nil {
		return false, err
	}

	// Get first batch of history events
	firstEventsBatch, err := r.getFirstHistoryEventsBatch(
		ctx,
		namespace.ID(executionInfo.NamespaceId),
		executionInfo.WorkflowId,
		executionState.RunId,
		versionedTransition,
		sourceClusterName,
	)
	if err != nil {
		return false, err
	}

	// Apply the first batch to build mutable state
	newRunStateBuilder := workflow.NewMutableStateRebuilder(r.shardContext, r.logger, localMutableState)
	_, err = newRunStateBuilder.ApplyEvents(
		ctx,
		namespace.ID(executionInfo.NamespaceId),
		uuid.NewString(),
		&commonpb.WorkflowExecution{
			WorkflowId: executionInfo.WorkflowId,
			RunId:      executionState.RunId,
		},
		firstEventsBatch,
		nil,
		"",
	)
	if err != nil {
		return false, err
	}

	localMutableState.InitTransitionHistory()

	// Try to create this current run workflow
	err = r.transactionMgr.CreateWorkflow(
		ctx,
		archetypeID,
		NewWorkflow(
			r.clusterMetadata,
			wfCtx,
			localMutableState,
			wcache.NoopReleaseFn,
		),
	)

	// If creation succeeds or workflow already exists, continue with handleExistingWorkflow
	if err == nil || errors.Is(err, consts.ErrDuplicate) {
		return true, nil
	}

	// Other errors should be returned
	return false, err
}

// getFirstHistoryEventsBatch retrieves the first batch of history events
// It first checks versionedTransition's EventBatch, and if the first event is event 1, uses that batch.
// Otherwise, it retrieves the first batch from the remote cluster.
func (r *WorkflowStateReplicatorImpl) getFirstHistoryEventsBatch(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
) ([][]*historypb.HistoryEvent, error) {
	// Check if EventBatches contains the first event
	if len(versionedTransition.EventBatches) > 0 {
		// Deserialize the first batch
		firstBatchBlob := versionedTransition.EventBatches[0]
		historyEvents, err := r.historySerializer.DeserializeEvents(firstBatchBlob)
		if err != nil {
			return nil, err
		}

		// Check if the first event is event ID 1
		if len(historyEvents) > 0 && historyEvents[0].EventId == 1 {
			return [][]*historypb.HistoryEvent{historyEvents}, nil
		}
	}

	// Need to retrieve first batch from remote cluster
	adminClient, err := r.shardContext.GetRemoteAdminClient(sourceClusterName)
	if err != nil {
		return nil, err
	}

	response, err := adminClient.GetWorkflowExecutionRawHistoryV2(ctx, &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId: namespaceID.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      runID,
		},
		StartEventId:      1,
		StartEventVersion: 0,
		EndEventId:        2, // Get only the first batch
		EndEventVersion:   0,
		MaximumPageSize:   1,
	})
	if err != nil {
		return nil, err
	}

	if len(response.HistoryBatches) == 0 {
		return nil, serviceerror.NewInternal("no history batches returned from remote cluster")
	}

	// Deserialize the first batch from remote
	historyEvents, err := r.historySerializer.DeserializeEvents(response.HistoryBatches[0])
	if err != nil {
		return nil, err
	}

	// Validate that the first event starts from event ID 1
	if len(historyEvents) == 0 || historyEvents[0].EventId != 1 {
		return nil, serviceerror.NewInternal("first history event batch from remote cluster does not start from event ID 1")
	}

	return [][]*historypb.HistoryEvent{historyEvents}, nil
}

func (r *WorkflowStateReplicatorImpl) recordOrphanedBranchOnError(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	archetypeID chasm.ArchetypeID,
	newBranchToken []byte,
	err error,
) {
	if err != nil && len(newBranchToken) > 0 {
		// Don't delete the branch - Workflow may created successfully even CreateWorkflow returning error
		metrics.ReplicationOrphanedHistoryBranch.With(r.shardContext.GetMetricsHandler()).Record(1)
		r.logger.Warn("skipping history branch cleanup on error - branch may be orphaned",
			tag.Error(err),
			tag.ArchetypeID(archetypeID),
			tag.WorkflowNamespaceID(namespaceID.String()),
			tag.WorkflowID(workflowID),
			tag.WorkflowRunID(runID),
			tag.ShardID(r.shardContext.GetShardID()))
		r.emitReplicationError(ctx, wideevents.ReplicationLifecyclePayload{
			TaskType:    wideevents.ReplTaskSyncVersionedTransition,
			NamespaceID: namespaceID.String(),
			WorkflowID:  workflowID,
			RunID:       runID,
		}, "", wideevents.ReplOperationHistoryBranchCleanup, "History branch cleanup skipped after apply error; branch may be orphaned", err, map[string]any{
			"archetype_id": archetypeID,
		})
	}
}

func (r *WorkflowStateReplicatorImpl) applyMutation(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	localMutableState historyi.MutableState,
	releaseFn historyi.ReleaseWorkflowContextFunc,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
) (retErr error) {
	mutation := versionedTransition.GetSyncWorkflowStateMutationAttributes()
	if mutation == nil {
		return serviceerror.NewInvalidArgument("mutation is nil")
	}
	if localMutableState == nil {
		return serviceerrors.NewSyncState(
			"failed to apply mutation due to missing local mutable state",
			namespaceID.String(),
			workflowID,
			runID,
			archetypeID,
			nil,
			nil,
		)
	}
	localTransitionHistory := transitionhistory.CopyVersionedTransitions(localMutableState.GetExecutionInfo().TransitionHistory)
	localVersionedTransition := transitionhistory.LastVersionedTransition(localTransitionHistory)
	sourceTransitionHistory := mutation.StateMutation.ExecutionInfo.TransitionHistory

	// make sure mutation range is extension of local range
	if transitionhistory.StalenessCheck(localTransitionHistory, mutation.ExclusiveStartVersionedTransition) != nil ||
		transitionhistory.StalenessCheck(sourceTransitionHistory, localVersionedTransition) != nil {
		return serviceerrors.NewSyncState(
			fmt.Sprintf("Failed to apply mutation due to version check failed. local transition history: %v, source transition history: %v, exclusiveStartVersionedTransition: %v",
				localTransitionHistory, sourceTransitionHistory, mutation.ExclusiveStartVersionedTransition),
			namespaceID.String(),
			workflowID,
			runID,
			archetypeID,
			localVersionedTransition,
			localMutableState.GetExecutionInfo().VersionHistories,
		)
	}

	// A current-run update can persist the closing batch together with the successor's first batch.
	// Task refresh needs the close time before the closing batch is persisted.
	var continueAsNewRunID string
	newRunInfo := versionedTransition.GetNewRunInfo()
	if newRunInfo.GetEventBatch() != nil &&
		mutation.GetStateMutation().GetExecutionInfo().GetCloseTime() != nil &&
		localMutableState.IsCurrentWorkflowGuaranteed() {
		continueAsNewRunID = newRunInfo.GetRunId()
	}
	newBranchToken, err := r.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespaceID,
		workflowID,
		runID,
		sourceClusterName,
		wfCtx,
		localMutableState,
		mutation.StateMutation.ExecutionInfo.VersionHistories,
		versionedTransition.EventBatches,
		false,
		continueAsNewRunID,
	)
	defer func() {
		r.recordOrphanedBranchOnError(ctx, namespaceID, workflowID, runID, archetypeID, newBranchToken, retErr)
	}()
	if err != nil {
		return err
	}

	prevPendingChildIds := localMutableState.GetPendingChildIds()

	err = localMutableState.ApplyMutation(mutation.StateMutation)
	if err != nil {
		return err
	}

	var newRunWorkflow Workflow
	if newRunInfo != nil {
		newRunWorkflow, err = r.getNewRunWorkflow(ctx, namespaceID, workflowID, archetypeID, localMutableState, newRunInfo)
		if err != nil {
			return err
		}
	}
	nextVersionedTransition := transitionhistory.CopyVersionedTransition(localVersionedTransition)
	nextVersionedTransition.TransitionCount++
	err = r.taskRefresher.PartialRefresh(ctx, localMutableState, nextVersionedTransition, prevPendingChildIds, versionedTransition.IsCloseTransferTaskAcked && versionedTransition.IsForceReplication)
	if err != nil {
		return err
	}

	targetWorkflow := NewWorkflow(
		r.clusterMetadata,
		wfCtx,
		localMutableState,
		releaseFn,
	)
	return r.transactionMgr.UpdateWorkflow(
		ctx,
		false,
		archetypeID,
		targetWorkflow,
		newRunWorkflow,
	)
}

func (r *WorkflowStateReplicatorImpl) applySnapshot(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	releaseFn historyi.ReleaseWorkflowContextFunc,
	localMutableState historyi.MutableState,
	versionedTransition *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
	captureMutableState func(historyi.MutableState),
) error {
	attribute := versionedTransition.GetSyncWorkflowStateSnapshotAttributes()
	if attribute == nil || attribute.State == nil {
		var versionHistories *historyspb.VersionHistories
		if localMutableState != nil {
			versionHistories = localMutableState.GetExecutionInfo().VersionHistories
		}
		return serviceerrors.NewSyncState(
			"failed to apply snapshot due to missing snapshot attributes",
			namespaceID.String(),
			workflowID,
			runID,
			archetypeID,
			nil,
			versionHistories,
		)
	}
	snapshot := attribute.State
	if localMutableState == nil {
		return r.applySnapshotWhenWorkflowNotExist(
			ctx,
			namespaceID,
			workflowID,
			runID,
			archetypeID,
			wfCtx,
			releaseFn,
			snapshot,
			sourceClusterName,
			versionedTransition.NewRunInfo,
			true,
			versionedTransition.IsCloseTransferTaskAcked && versionedTransition.IsForceReplication,
			captureMutableState,
		)
	}
	return r.applySnapshotWhenWorkflowExist(
		ctx,
		namespaceID,
		workflowID,
		runID,
		archetypeID,
		wfCtx,
		releaseFn,
		localMutableState,
		snapshot,
		versionedTransition.EventBatches,
		versionedTransition.NewRunInfo,
		sourceClusterName,
	)
}

func (r *WorkflowStateReplicatorImpl) applySnapshotWhenWorkflowExist(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	archetypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	releaseFn historyi.ReleaseWorkflowContextFunc,
	localMutableState historyi.MutableState,
	sourceMutableState *persistencespb.WorkflowMutableState,
	eventBlobs []*commonpb.DataBlob,
	newRunInfo *replicationspb.NewRunInfo,
	sourceClusterName string,
) (retErr error) {
	skipParentVerification, err := workflow.CanSkipParentVerification(r.shardContext, localMutableState, sourceMutableState.ExecutionInfo.VersionHistories)
	if err != nil {
		return err
	}
	var isBranchSwitched bool
	var localTransitionHistory []*persistencespb.VersionedTransition
	var localVersionedTransition *persistencespb.VersionedTransition
	if len(localMutableState.GetExecutionInfo().TransitionHistory) != 0 {
		localTransitionHistory = transitionhistory.CopyVersionedTransitions(localMutableState.GetExecutionInfo().TransitionHistory)
		localVersionedTransition = transitionhistory.LastVersionedTransition(localTransitionHistory)
		sourceTransitionHistory := sourceMutableState.ExecutionInfo.TransitionHistory
		err := transitionhistory.StalenessCheck(sourceTransitionHistory, localVersionedTransition)
		switch {
		case err == nil:
			// no branch switch
		case errors.Is(err, consts.ErrStaleState):
			return serviceerrors.NewSyncState(
				fmt.Sprintf("apply snapshot encountered stale snapshot. local transition history: %v, source transition history: %v", localTransitionHistory, sourceTransitionHistory),
				namespaceID.String(),
				workflowID,
				runID,
				archetypeID,
				localVersionedTransition,
				localMutableState.GetExecutionInfo().VersionHistories,
			)
		case errors.Is(err, consts.ErrStaleReference):
			// local versioned transition is stale
			isBranchSwitched = true
		default:
			return err
		}
	} else {
		localCurrentHistory, err := versionhistory.GetCurrentVersionHistory(localMutableState.GetExecutionInfo().VersionHistories)
		if err != nil {
			return err
		}
		sourceCurrentHistory, err := versionhistory.GetCurrentVersionHistory(sourceMutableState.ExecutionInfo.VersionHistories)
		if err != nil {
			return err
		}
		if !versionhistory.IsVersionHistoryItemsInSameBranch(localCurrentHistory.Items, sourceCurrentHistory.Items) {
			isBranchSwitched = true
		}
	}

	newBranchToken, err := r.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespaceID,
		workflowID,
		runID,
		sourceClusterName,
		wfCtx,
		localMutableState,
		sourceMutableState.ExecutionInfo.VersionHistories,
		eventBlobs,
		false,
		"",
	)
	defer func() {
		r.recordOrphanedBranchOnError(ctx, namespaceID, workflowID, runID, archetypeID, newBranchToken, retErr)
	}()
	if err != nil {
		return err
	}

	prevPendingChildIds := localMutableState.GetPendingChildIds()

	err = localMutableState.ApplySnapshot(sourceMutableState)
	if err != nil {
		return err
	}

	var newRunWorkflow Workflow
	if newRunInfo != nil {
		newRunWorkflow, err = r.getNewRunWorkflow(ctx, namespaceID, workflowID, archetypeID, localMutableState, newRunInfo)
		if err != nil {
			return err
		}
	}
	targetWorkflow := NewWorkflow(
		r.clusterMetadata,
		wfCtx,
		localMutableState,
		releaseFn,
	)
	if isBranchSwitched || len(localTransitionHistory) == 0 {
		// TODO: If branch switched, maybe refresh from LCA?
		err = r.taskRefresher.Refresh(ctx, localMutableState, skipParentVerification)
		if err != nil {
			return err
		}
	} else {
		nextVersionedTransition := transitionhistory.CopyVersionedTransition(localVersionedTransition)
		nextVersionedTransition.TransitionCount++
		err = r.taskRefresher.PartialRefresh(ctx, localMutableState, nextVersionedTransition, prevPendingChildIds, skipParentVerification)
		if err != nil {
			return err
		}
	}

	return r.transactionMgr.UpdateWorkflow(
		ctx,
		isBranchSwitched,
		archetypeID,
		targetWorkflow,
		newRunWorkflow,
	)
}

func (r *WorkflowStateReplicatorImpl) backFillEvents(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	sourceVersionHistories *historyspb.VersionHistories,
	eventBatches []*commonpb.DataBlob,
	newRunInfo *replicationspb.NewRunInfo,
	sourceClusterName string,
	destinationVersionedTransition *persistencespb.VersionedTransition,
) error {
	if len(eventBatches) == 0 {
		return nil
	}

	var events [][]*historypb.HistoryEvent
	for _, blob := range eventBatches {
		e, err := r.historySerializer.DeserializeEvents(blob)
		if err != nil {
			return err
		}
		events = append(events, e)
	}

	var newRunEvents []*historypb.HistoryEvent
	var newRunID string
	var err error
	if newRunInfo != nil {
		newRunEvents, err = r.historySerializer.DeserializeEvents(newRunInfo.EventBatch)
		if err != nil {
			return err
		}
		newRunID = newRunInfo.RunId
	}

	engine, err := r.shardContext.GetEngine(ctx)
	if err != nil {
		return err
	}
	sourceCurrentVersionHistory, err := versionhistory.GetCurrentVersionHistory(sourceVersionHistories)
	if err != nil {
		return err
	}
	return engine.BackfillHistoryEvents(ctx, &historyi.BackfillHistoryEventsRequest{
		WorkflowKey:         definition.NewWorkflowKey(namespaceID.String(), workflowID, runID),
		SourceClusterName:   sourceClusterName,
		VersionedHistory:    destinationVersionedTransition,
		VersionHistoryItems: sourceCurrentVersionHistory.Items,
		Events:              events,
		NewEvents:           newRunEvents,
		NewRunID:            newRunID,
	})
}

func (r *WorkflowStateReplicatorImpl) getNewRunWorkflow(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	archetypeID chasm.ArchetypeID,
	originalMutableState historyi.MutableState,
	newRunInfo *replicationspb.NewRunInfo,
) (Workflow, error) {
	// TODO: Refactor. Copied from mutableStateRebuilder.applyNewRunHistory
	newMutableState, err := r.getNewRunMutableState(ctx, namespaceID, workflowID, newRunInfo.RunId, originalMutableState, newRunInfo.EventBatch, true)
	if err != nil {
		return nil, err
	}
	newExecutionInfo := newMutableState.GetExecutionInfo()
	newExecutionState := newMutableState.GetExecutionState()
	newContext := workflow.NewContext(
		r.shardContext.GetConfig(),
		definition.NewWorkflowKey(
			newExecutionInfo.NamespaceId,
			newExecutionInfo.WorkflowId,
			newExecutionState.RunId,
		),
		archetypeID,
		r.logger,
		r.shardContext.GetThrottledLogger(),
		r.shardContext.GetMetricsHandler(),
		nil, // no pagination buffer limiter as it is a transient context
		testhooks.TestHooks{},
	)

	return NewWorkflow(
		r.clusterMetadata,
		newContext,
		newMutableState,
		wcache.NoopReleaseFn,
	), nil
}

func (r *WorkflowStateReplicatorImpl) getNewRunMutableState(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	newRunID string,
	originalMutableState historyi.MutableState,
	newRunEventsBlob *commonpb.DataBlob,
	isStateBased bool,
) (historyi.MutableState, error) {
	newRunHistory, err := r.historySerializer.DeserializeEvents(newRunEventsBlob)
	if err != nil {
		return nil, err
	}
	sameWorkflowChain := false
	newRunFirstEvent := newRunHistory[0]
	if newRunFirstEvent.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
		newRunFirstRunID := newRunFirstEvent.GetWorkflowExecutionStartedEventAttributes().FirstExecutionRunId
		sameWorkflowChain = newRunFirstRunID == originalMutableState.GetExecutionInfo().FirstExecutionRunId
	}

	var newRunMutableState historyi.MutableState
	if sameWorkflowChain {
		newRunMutableState, err = workflow.NewMutableStateInChain(
			r.shardContext,
			r.shardContext.GetEventsCache(),
			r.logger,
			originalMutableState.GetNamespaceEntry(),
			workflowID,
			newRunID,
			timestamp.TimeValue(newRunHistory[0].GetEventTime()),
			originalMutableState,
		)
		if err != nil {
			return nil, err
		}
	} else {
		newRunMutableState = workflow.NewMutableState(
			r.shardContext,
			r.shardContext.GetEventsCache(),
			r.logger,
			originalMutableState.GetNamespaceEntry(),
			workflowID,
			newRunID,
			timestamp.TimeValue(newRunHistory[0].GetEventTime()),
		)
	}

	newRunStateBuilder := workflow.NewMutableStateRebuilder(r.shardContext, r.logger, newRunMutableState)

	_, err = newRunStateBuilder.ApplyEvents(
		ctx,
		namespaceID,
		uuid.NewString(),
		&commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      newRunID,
		},
		[][]*historypb.HistoryEvent{newRunHistory},
		nil,
		"",
	)
	if err != nil {
		return nil, err
	}

	if isStateBased {
		newRunMutableState.InitTransitionHistory()
	}

	return newRunMutableState, nil
}

// this function does not handle reset case, so it should only be used for the case where workflow run is found at local cluster
// TODO: Future improvement:
// we may need to some checkpoint mechanism for backfilling to handle large histories.
// One idea can be: create a temp branch in version histories and use that to record how many events have been backfilled.
//
//nolint:revive // cognitive complexity 27 (> max enabled 25)
func (r *WorkflowStateReplicatorImpl) bringLocalEventsUpToSourceCurrentBranch(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	sourceClusterName string,
	wfCtx historyi.WorkflowContext,
	localMutableState historyi.MutableState,
	sourceVersionHistories *historyspb.VersionHistories,
	eventBlobs []*commonpb.DataBlob,
	isNewMutableState bool,
	continueAsNewRunID string,
) ([]byte, error) {
	startTime := time.Now().UTC()
	nsName := namespace.EmptyName.String()
	defer func() {
		metrics.ReplicationBackfillEventsLatency.With(r.shardContext.GetMetricsHandler()).
			Record(time.Since(startTime), metrics.NamespaceTag(nsName))
	}()

	sourceVersionHistory, err := versionhistory.GetCurrentVersionHistory(sourceVersionHistories)
	if err != nil {
		return nil, err
	}
	localVersionHistories := localMutableState.GetExecutionInfo().GetVersionHistories()
	localVersionHistory, err := versionhistory.GetCurrentVersionHistory(localVersionHistories)
	if err != nil {
		return nil, err
	}

	if versionhistory.IsEmptyVersionHistory(sourceVersionHistory) {
		// we don't need to insert events but need to switch localMutableState to use
		// an empty version history if it is not already using one.
		if !versionhistory.IsEmptyVersionHistory(localVersionHistory) {
			newIndex := versionhistory.AddEmptyVersionHistory(localVersionHistories)
			localVersionHistories.CurrentVersionHistoryIndex = newIndex
		}
		return nil, nil
	}

	originalIndex := localVersionHistories.CurrentVersionHistoryIndex
	index, isNewBranch, err := r.getBranchToAppend(
		ctx,
		wfCtx,
		localMutableState,
		sourceVersionHistory,
		isNewMutableState)
	if err != nil {
		return nil, err
	}
	deferClosingBatch := continueAsNewRunID != "" && !isNewBranch && index == originalIndex
	localVersionHistories.CurrentVersionHistoryIndex = index
	var newBranchToken []byte
	if isNewBranch {
		newBranchToken = localVersionHistories.Histories[index].BranchToken
	}
	versionHistoryToAppend, err := versionhistory.GetVersionHistory(localVersionHistories, index)
	if err != nil {
		return newBranchToken, err
	}
	var localLastItem *historyspb.VersionHistoryItem
	if isNewMutableState {
		localLastItem = &historyspb.VersionHistoryItem{
			EventId: 0,
			Version: 0,
		}
	} else {
		localLastItem, err = versionhistory.GetLastVersionHistoryItem(versionHistoryToAppend)
		if err != nil {
			return newBranchToken, err
		}
		// LastFirstEventTxnId still points at the branch we moved off. Chain onto this branch instead.
		if isNewBranch || index != originalIndex {
			lastTxnID, err := r.lastTransactionID(ctx, versionHistoryToAppend.GetBranchToken(), localLastItem.GetEventId())
			if err != nil {
				return newBranchToken, err
			}
			localMutableState.GetExecutionInfo().LastFirstEventTxnId = lastTxnID
		}
	}

	sourceLastItem, err := versionhistory.GetLastVersionHistoryItem(sourceVersionHistory)
	if err != nil {
		return newBranchToken, err
	}
	if versionhistory.IsEqualVersionHistoryItem(localLastItem, sourceLastItem) {
		localMutableState.SetHistoryBuilder(historybuilder.NewImmutableForUpdateNextEventID(sourceLastItem))
		return newBranchToken, nil
	}

	startEventID := localLastItem.GetEventId() // exclusive
	startEventVersion := localLastItem.GetVersion()
	endEventID := sourceLastItem.GetEventId() // inclusive
	endEventVersion := sourceLastItem.GetVersion()
	expectedEventID := startEventID + 1

	eventsConsecutiveCheck := func(currentEventId, currentEventVersion int64) error {
		if expectedEventID != currentEventId {
			return fmt.Errorf("%w Expected %v, but got %v", ErrEventSlicesNotConsecutive, expectedEventID, currentEventId)
		}
		version, err := versionhistory.GetVersionHistoryEventVersion(sourceVersionHistory, currentEventId)
		if err != nil {
			return serviceerror.NewInternalf("Failed to get version for event id %v from history %v", currentEventId, sourceVersionHistory)
		}
		if version != currentEventVersion {
			return serviceerror.NewInternalf("Event Version does not match. Expected %v, but got %v", version, currentEventVersion)
		}
		expectedEventID = currentEventId + 1
		return nil
	}
	var historyEvents [][]*historypb.HistoryEvent
	for _, blob := range eventBlobs {
		events, err := r.historySerializer.DeserializeEvents(blob)
		if err != nil {
			return newBranchToken, err
		}
		historyEvents = append(historyEvents, events)
	}

	ns, err := r.namespaceRegistry.GetNamespaceByID(namespaceID)
	if err != nil {
		return newBranchToken, err
	}
	nsName = ns.Name().String()
	// In standby cluster, use a background low priority which is higher than the standby task processing
	callerType := headers.CallerTypeBackgroundLow
	if ns.ActiveClusterName(namespace.RoutingKey{ID: workflowID}) == r.clusterMetadata.GetCurrentClusterName() {
		// In active cluster, use lowest priority to minimize the impact to live traffic
		callerType = headers.CallerTypePreemptable
	}
	quotaRequest := quotas.NewRequest(
		"AppendRawHistoryNodes",
		1,
		nsName,
		callerType,
		0,
		"",
	)

	prevTxnID := localMutableState.GetExecutionInfo().LastFirstEventTxnId
	fetchFromRemoteAndAppend := func(
		startID, // exclusive
		startVersion,
		endID, // exclusive
		endVersion int64) error {
		remoteHistoryIterator := collection.NewPagingIterator(r.getHistoryFromRemotePaginationFn(
			ctx,
			sourceClusterName,
			namespaceID,
			workflowID,
			runID,
			startID,
			startVersion,
			endID,
			endVersion),
		)
		for remoteHistoryIterator.HasNext() {
			historyBlob, err := remoteHistoryIterator.Next()
			if err != nil {
				return err
			}

			txnID, err := r.shardContext.GenerateTaskID()
			if err != nil {
				return err
			}
			events, err := r.historySerializer.DeserializeEvents(historyBlob.rawHistory)
			if err != nil {
				return err
			}
			for _, event := range events {
				err := eventsConsecutiveCheck(event.EventId, event.Version)
				if err != nil {
					return err
				}
				localMutableState.AddReapplyCandidateEvent(event)
				r.addEventToCache(localMutableState.GetWorkflowKey(), event)
			}
			if r.shouldRateLimitHistoryAppend(ctx, nsName) {
				if err := r.persistenceRateLimiter.Wait(ctx, quotaRequest); err != nil {
					return err
				}
			}

			_, err = r.shardContext.AppendRawHistoryEvents(ctx, &persistence.AppendRawHistoryNodesRequest{
				IsNewBranch:       isNewBranch,
				BranchToken:       versionHistoryToAppend.BranchToken,
				History:           historyBlob.rawHistory,
				PrevTransactionID: prevTxnID,
				TransactionID:     txnID,
				NodeID:            historyBlob.nodeID,
				Info: persistence.BuildHistoryGarbageCleanupInfo(
					namespaceID.String(),
					workflowID,
					runID,
				),
			})
			if err != nil {
				return err
			}
			prevTxnID = txnID
			isNewBranch = false

			localMutableState.GetExecutionInfo().ExecutionStats.HistorySize += int64(len(historyBlob.rawHistory.Data))
			if r.shardContext.GetConfig().ExternalPayloadsEnabled(nsName) {
				externalPayloadSize, externalPayloadCount, err := workflow.CalculateExternalPayloadSize(
					events,
					metrics.NoopMetricsHandler, // don't record metrics since those are not new uploads
				)
				if err != nil {
					return err
				}
				localMutableState.AddExternalPayloadSize(externalPayloadSize)
				localMutableState.AddExternalPayloadCount(externalPayloadCount)
			}
		}
		return nil
	}
	// Fill the gap between local last event and request's first event
	if len(historyEvents) > 0 && historyEvents[0][0].EventId > startEventID+1 {
		err := fetchFromRemoteAndAppend(localLastItem.EventId, localLastItem.Version, historyEvents[0][0].EventId, historyEvents[0][0].Version)
		if err != nil {
			return newBranchToken, err
		}
		startEventID = historyEvents[0][0].EventId - 1
		startEventVersion, err = versionhistory.GetVersionHistoryEventVersion(sourceVersionHistory, startEventID)
		if err != nil {
			return newBranchToken, err
		}
	}

	// Add events from the request.
	var closingBatch []*historypb.HistoryEvent
	for i, events := range historyEvents {
		if events[0].EventId <= startEventID {
			continue
		}
		for _, event := range events {
			err := eventsConsecutiveCheck(event.EventId, event.Version)
			if err != nil {
				return newBranchToken, err
			}
			localMutableState.AddReapplyCandidateEvent(event)
			r.addEventToCache(localMutableState.GetWorkflowKey(), event)
		}
		if r.shouldRateLimitHistoryAppend(ctx, nsName) {
			if err := r.persistenceRateLimiter.Wait(ctx, quotaRequest); err != nil {
				return newBranchToken, err
			}
		}
		lastEvent := events[len(events)-1]
		if deferClosingBatch &&
			i == len(historyEvents)-1 && lastEvent.GetEventId() == endEventID &&
			lastEvent.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId() == continueAsNewRunID {
			// The update transaction will append this batch and account for its history size.
			closingBatch = events
			startEventID = endEventID
			break
		}
		txnID, err := r.shardContext.GenerateTaskID()
		if err != nil {
			return newBranchToken, err
		}
		_, err = r.shardContext.AppendRawHistoryEvents(ctx, &persistence.AppendRawHistoryNodesRequest{
			IsNewBranch:       isNewBranch,
			BranchToken:       versionHistoryToAppend.BranchToken,
			History:           eventBlobs[i],
			PrevTransactionID: prevTxnID,
			TransactionID:     txnID,
			NodeID:            events[0].EventId,
			Info: persistence.BuildHistoryGarbageCleanupInfo(
				namespaceID.String(),
				workflowID,
				runID,
			),
		})
		if err != nil {
			return newBranchToken, err
		}
		prevTxnID = txnID
		isNewBranch = false
		startEventID = lastEvent.GetEventId()
		startEventVersion = lastEvent.GetVersion()
		localMutableState.GetExecutionInfo().ExecutionStats.HistorySize += int64(len(eventBlobs[i].Data))
		if r.shardContext.GetConfig().ExternalPayloadsEnabled(localMutableState.GetNamespaceEntry().Name().String()) {
			externalPayloadSize, externalPayloadCount, err := workflow.CalculateExternalPayloadSize(
				events,
				metrics.NoopMetricsHandler, // don't record metrics since those are not new uploads
			)
			if err != nil {
				return newBranchToken, err
			}
			localMutableState.AddExternalPayloadSize(externalPayloadSize)
			localMutableState.AddExternalPayloadCount(externalPayloadCount)
		}
	}
	// add more events if there is any
	if startEventID < endEventID {
		err = fetchFromRemoteAndAppend(startEventID, startEventVersion, endEventID+1, endEventVersion)
		if err != nil {
			return newBranchToken, err
		}
	}
	if expectedEventID != endEventID+1 {
		return newBranchToken, serviceerror.NewInternalf("Event not match. Expected %v, but got %v", expectedEventID, endEventID+1)
	}
	versionHistoryToAppend.Items = versionhistory.CopyVersionHistoryItems(sourceVersionHistory.Items)
	if len(closingBatch) == 0 {
		localMutableState.SetHistoryBuilder(historybuilder.NewImmutableForUpdateNextEventID(sourceLastItem))
	} else {
		localMutableState.SetHistoryBuilder(historybuilder.NewImmutable(closingBatch))
	}
	localMutableState.GetExecutionInfo().LastFirstEventTxnId = prevTxnID
	return newBranchToken, nil
}

// lastTransactionID returns the txn ID of the node containing lastEventID. Nodes are keyed by their
// first event ID, so this has to read from the start of the branch.
func (r *WorkflowStateReplicatorImpl) lastTransactionID(
	ctx context.Context,
	branchToken []byte,
	lastEventID int64,
) (int64, error) {
	lastTxnID := common.EmptyEventTaskID
	var pageToken []byte
	for {
		resp, err := r.executionMgr.ReadHistoryBranchByBatch(ctx, &persistence.ReadHistoryBranchRequest{
			ShardID:       r.shardContext.GetShardID(),
			BranchToken:   branchToken,
			MinEventID:    common.FirstEventID,
			MaxEventID:    lastEventID + 1,
			PageSize:      defaultPageSize,
			NextPageToken: pageToken,
		})
		if err != nil {
			return 0, err
		}
		if n := len(resp.TransactionIDs); n > 0 {
			lastTxnID = resp.TransactionIDs[n-1]
		}
		pageToken = resp.NextPageToken
		if len(pageToken) == 0 {
			break
		}
	}
	if lastTxnID == common.EmptyEventTaskID {
		return 0, serviceerror.NewInternalf("no history node found up to event %v", lastEventID)
	}
	return lastTxnID, nil
}

func (r *WorkflowStateReplicatorImpl) getBranchToAppend(
	ctx context.Context,
	wfCtx historyi.WorkflowContext,
	localMutableState historyi.MutableState,
	sourceVersionHistory *historyspb.VersionHistory,
	isNewMutableState bool,
) (int32, bool, error) {
	if isNewMutableState {
		return 0, true, nil
	}

	localVersionHistories := localMutableState.GetExecutionInfo().VersionHistories
	lcaItem, index, err := versionhistory.FindLCAVersionHistoryItemAndIndex(localVersionHistories, sourceVersionHistory)
	if err != nil {
		return 0, false, err
	}

	localHistory, err := versionhistory.GetVersionHistory(localVersionHistories, index)
	if err != nil {
		return 0, false, err
	}

	if versionhistory.IsLCAVersionHistoryItemAppendable(localHistory, lcaItem) {
		return index, false, nil
	}

	newVersionHistory, err := versionhistory.CopyVersionHistoryUntilLCAVersionHistoryItem(localHistory, lcaItem)
	if err != nil {
		return 0, false, err
	}

	newIndex, err := NewBranchMgr(r.shardContext, wfCtx, localMutableState, r.logger).createNewBranch(
		ctx, localHistory.GetBranchToken(), lcaItem.GetEventId(), newVersionHistory,
	)
	if err != nil {
		return 0, false, err
	}

	return newIndex, true, nil
}

func (r *WorkflowStateReplicatorImpl) applySnapshotWhenWorkflowNotExist(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	archtypeID chasm.ArchetypeID,
	wfCtx historyi.WorkflowContext,
	releaseFn historyi.ReleaseWorkflowContextFunc,
	sourceMutableState *persistencespb.WorkflowMutableState,
	sourceCluster string,
	newRunInfo *replicationspb.NewRunInfo,
	isStateBased bool,
	skipParentVerification bool,
	captureMutableState func(historyi.MutableState),
) error {
	var lastWriteVersion int64
	executionInfo := sourceMutableState.ExecutionInfo
	if transitionHistory := executionInfo.GetTransitionHistory(); len(transitionHistory) != 0 {
		lastWriteVersion = transitionhistory.LastVersionedTransition(transitionHistory).NamespaceFailoverVersion
	} else {
		// TODO: remove following logic once transition history is fully enabled.
		currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(executionInfo.VersionHistories)
		if err != nil {
			return err
		}
		lastEventItem, err := versionhistory.GetLastVersionHistoryItem(currentVersionHistory)
		if err != nil {
			return err
		}
		lastWriteVersion = lastEventItem.GetVersion()
	}

	ns, err := r.namespaceRegistry.GetNamespaceByID(namespaceID)
	if err != nil {
		return err
	}

	mutableState, err := workflow.NewSanitizedMutableState(
		r.shardContext,
		r.shardContext.GetEventsCache(),
		r.logger,
		ns,
		sourceMutableState,
		lastWriteVersion,
	)
	if err != nil {
		return err
	}

	if err := r.backfillHistory(
		ctx,
		sourceCluster,
		namespaceID,
		workflowID,
		runID,
		mutableState,
		isStateBased,
	); err != nil {
		return err
	}

	if newRunInfo != nil {
		err = r.createNewRunWorkflow(
			ctx,
			namespaceID,
			workflowID,
			archtypeID,
			newRunInfo,
			mutableState,
			isStateBased,
		)
		if err != nil {
			return err
		}
	}

	taskRefresher := workflow.NewTaskRefresher(r.shardContext)
	err = taskRefresher.Refresh(ctx, mutableState, skipParentVerification)
	if err != nil {
		return err
	}
	if captureMutableState != nil {
		captureMutableState(mutableState)
	}
	return r.transactionMgr.CreateWorkflow(
		ctx,
		archtypeID,
		NewWorkflow(
			r.clusterMetadata,
			wfCtx,
			mutableState,
			releaseFn,
		),
	)
}

func (r *WorkflowStateReplicatorImpl) createNewRunWorkflow(
	ctx context.Context,
	namespaceID namespace.ID,
	workflowID string,
	archetypeID chasm.ArchetypeID,
	newRunInfo *replicationspb.NewRunInfo,
	originalMutableState historyi.MutableState,
	isStateBased bool,
) error {
	// CHASM runs don't have new run, so we can continue using GetOrCreateWorkflowExecution here.
	newRunWfContext, newRunReleaseFn, newRunErr := r.workflowCache.GetOrCreateWorkflowExecution(
		ctx,
		r.shardContext,
		namespaceID,
		&commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      newRunInfo.GetRunId(),
		},
		locks.PriorityHigh,
	)
	if newRunErr != nil {
		return newRunErr
	}
	defer func() {
		if rec := recover(); rec != nil {
			newRunReleaseFn(errPanic)
			panic(rec)
		}
		newRunReleaseFn(newRunErr)

	}()
	_, newRunErr = newRunWfContext.LoadMutableState(ctx, r.shardContext)
	switch newRunErr.(type) {
	case nil:
		return nil
	case *serviceerror.NotFound:
		newRunMutableState, err := r.getNewRunMutableState(
			ctx,
			namespaceID,
			workflowID,
			newRunInfo.GetRunId(),
			originalMutableState,
			newRunInfo.EventBatch,
			isStateBased,
		)
		if err != nil {
			return err
		}
		return r.transactionMgr.CreateWorkflow(
			ctx,
			archetypeID,
			NewWorkflow(
				r.clusterMetadata,
				newRunWfContext,
				newRunMutableState,
				newRunReleaseFn,
			),
		)
	default:
		return newRunErr
	}
}

func (r *WorkflowStateReplicatorImpl) backfillHistory(
	ctx context.Context,
	remoteClusterName string,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	mutableState *workflow.MutableStateImpl,
	isStateBased bool,
) (retError error) {
	versionHistories := mutableState.GetExecutionInfo().VersionHistories
	isEmpty, err := versionhistory.IsCurrentVersionHistoryEmpty(versionHistories)
	if err != nil || isEmpty {
		return err
	}

	currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(versionHistories)
	if err != nil {
		return err
	}
	lastEventItem, err := versionhistory.GetLastVersionHistoryItem(currentVersionHistory)
	if err != nil {
		return err
	}

	// The following sanitizes the branch token from the source cluster to this target cluster by re-initializing it.
	branchInfo, err := r.shardContext.GetExecutionManager().GetHistoryBranchUtil().ParseHistoryBranchInfo(
		currentVersionHistory.GetBranchToken(),
	)
	if err != nil {
		return err
	}

	archetypeID := mutableState.ChasmTree().ArchetypeID()
	if archetypeID != chasm.WorkflowArchetypeID {
		return softassert.UnexpectedInternalErr(
			r.logger,
			"Backfilling history not supported for non-workflow archetype",
			nil,
			tag.ArchetypeID(archetypeID),
			tag.WorkflowNamespaceID(namespaceID.String()),
			tag.WorkflowID(workflowID),
			tag.WorkflowRunID(runID),
		)
	}

	backfillBranchToken, err := r.shardContext.GetExecutionManager().GetHistoryBranchUtil().NewHistoryBranch(
		namespaceID.String(),
		workflowID,
		runID,
		branchInfo.GetTreeId(),
		&branchInfo.BranchId,
		branchInfo.Ancestors,
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	if err != nil {
		return err
	}

	// TODO: The original run id is in the workflow started history event but not in mutable state.
	// Use the history tree id to be the original run id.
	// https://github.com/temporalio/temporal/issues/6501
	originalRunID := branchInfo.GetTreeId()
	if runID != originalRunID {
		// At this point, it already acquired the workflow lock on the run ID.
		// Get the lock of root run id to make sure no concurrent backfill history across multiple runs.
		//
		// CHASM runs have no history, so we can continue to use GetOrCreateWorkflowExecution here.
		_, rootRunReleaseFn, err := r.workflowCache.GetOrCreateWorkflowExecution(
			ctx,
			r.shardContext,
			namespaceID,
			&commonpb.WorkflowExecution{
				WorkflowId: workflowID,
				RunId:      originalRunID,
			},
			locks.PriorityHigh,
		)
		if err != nil {
			return err
		}
		defer func() {
			if rec := recover(); rec != nil {
				rootRunReleaseFn(errPanic)
				panic(rec)
			}
			rootRunReleaseFn(retError)
		}()
	}

	// Source branch IDs can refer to a losing history locally after conflict resolution.
	// Only reuse existing batches if they belong to the source's version history.
	localHistoryIterator := collection.NewPagingIterator(r.getHistoryFromLocalPaginationFn(
		ctx,
		backfillBranchToken,
		lastEventItem.EventId,
	))
	var lastBatchNodeID int64
	localHistoryMismatch := false
LocalHistoryLoop:
	for localHistoryIterator.HasNext() {
		localHistoryBatch, err := localHistoryIterator.Next()
		switch err.(type) {
		case nil:
			for _, event := range localHistoryBatch.GetEvents() {
				version, err := versionhistory.GetVersionHistoryEventVersion(currentVersionHistory, event.GetEventId())
				if err != nil || version != event.GetVersion() {
					localHistoryMismatch = true
					break LocalHistoryLoop
				}
			}
			if len(localHistoryBatch.GetEvents()) > 0 {
				lastBatchNodeID = localHistoryBatch.GetEvents()[0].GetEventId()
			}
		case *serviceerror.NotFound:
		default:
			return err
		}
	}
	if localHistoryMismatch {
		// Preserve the existing branch for other runs and copy the complete source
		// history into an independent branch without source ancestors.
		backfillBranchToken, err = r.shardContext.GetExecutionManager().GetHistoryBranchUtil().NewHistoryBranch(
			namespaceID.String(), workflowID, runID, branchInfo.GetTreeId(), nil, nil,
			0, 0, 0,
		)
		if err != nil {
			return err
		}
		lastBatchNodeID = 0
	}

	remoteHistoryIterator := collection.NewPagingIterator(r.getHistoryFromRemotePaginationFn(
		ctx,
		remoteClusterName,
		namespaceID,
		workflowID,
		runID,
		common.EmptyEventID,
		common.EmptyVersion,
		lastEventItem.EventId+1,
		lastEventItem.Version),
	)
	historyBranchUtil := r.executionMgr.GetHistoryBranchUtil()
	historyBranch, err := historyBranchUtil.ParseHistoryBranchInfo(backfillBranchToken)
	if err != nil {
		return err
	}

	nsName := namespace.EmptyName.String()
	ns, err := r.namespaceRegistry.GetNamespaceByID(namespaceID)
	if err == nil && ns != nil {
		nsName = ns.Name().String()
	}
	// In standby cluster, use a background low priority which is higher than the standby task processing
	callerType := headers.CallerTypeBackgroundLow
	if ns.ActiveClusterName(namespace.RoutingKey{ID: workflowID}) == r.clusterMetadata.GetCurrentClusterName() {
		// In active cluster, use lowest priority to minimize the impact to live traffic
		callerType = headers.CallerTypePreemptable
	}
	quotaRequest := quotas.NewRequest(
		"AppendRawHistoryNodes",
		1,
		nsName,
		callerType,
		0,
		"",
	)

	prevTxnID := common.EmptyEventTaskID
	var prevBranchID string
	sortedAncestors := sortAncestors(historyBranch.GetAncestors())
	sortedAncestorsIdx := 0
	var ancestors []*persistencespb.HistoryBranchRange
	expectedEventID := common.FirstEventID

BackfillLoop:
	for remoteHistoryIterator.HasNext() {
		historyBlob, err := remoteHistoryIterator.Next()
		if err != nil {
			return err
		}

		// The remote read can come back short or with a gap without returning an error, for example when the
		// source moves the branch to another storage tier between pages. Persisting mutable state on top of such
		// a history would lose events permanently, so every event is checked and the task retries instead.
		batch, err := r.historySerializer.DeserializeEvents(historyBlob.rawHistory)
		if err != nil {
			return err
		}
		for _, event := range batch {
			if event.GetEventId() != expectedEventID {
				return serviceerror.NewInternalf("Backfill history is not contiguous. Expected event %v, but got %v", expectedEventID, event.GetEventId())
			}
			version, err := versionhistory.GetVersionHistoryEventVersion(currentVersionHistory, event.GetEventId())
			if err != nil {
				return err
			}
			if version != event.GetVersion() {
				return serviceerror.NewInternalf("Backfill event version does not match. Expected %v, but got %v", version, event.GetVersion())
			}
			expectedEventID++

			if isStateBased {
				// If backfill suceeds but later event reapply fails, during task's next retry,
				// we still need to reapply events that have been stored in local DB.
				mutableState.AddReapplyCandidateEvent(event)
				r.addEventToCache(mutableState.GetWorkflowKey(), event)
			}
		}

		if historyBlob.nodeID <= lastBatchNodeID {
			// The history batch already in DB.
			if len(sortedAncestors) > sortedAncestorsIdx {
				currentAncestor := sortedAncestors[sortedAncestorsIdx]

				if historyBlob.nodeID >= currentAncestor.GetEndNodeId() {
					// Update ancestor.
					ancestors = append(ancestors, currentAncestor)
					sortedAncestorsIdx++
				}
			}
			continue BackfillLoop
		}

		branchID := historyBranch.GetBranchId()
		if sortedAncestorsIdx < len(sortedAncestors) {
			currentAncestor := sortedAncestors[sortedAncestorsIdx]
			if historyBlob.nodeID >= currentAncestor.GetEndNodeId() {
				// update ancestor
				ancestors = append(ancestors, currentAncestor)
				sortedAncestorsIdx++
			}
			if sortedAncestorsIdx < len(sortedAncestors) {
				// use ancestor branch id
				currentAncestor = sortedAncestors[sortedAncestorsIdx]
				branchID = currentAncestor.GetBranchId()
				if historyBlob.nodeID < currentAncestor.GetBeginNodeId() || historyBlob.nodeID >= currentAncestor.GetEndNodeId() {
					return serviceerror.NewInternalf(
						"The backfill history blob node id %d is not in acestoer range [%d, %d]",
						historyBlob.nodeID,
						currentAncestor.GetBeginNodeId(),
						currentAncestor.GetEndNodeId(),
					)
				}
			}
		}

		filteredHistoryBranch, err := historyBranchUtil.UpdateHistoryBranchInfo(
			backfillBranchToken,
			&persistencespb.HistoryBranch{
				TreeId:    historyBranch.GetTreeId(),
				BranchId:  branchID,
				Ancestors: ancestors,
			},
			runID,
		)
		if err != nil {
			return err
		}
		txnID, err := r.shardContext.GenerateTaskID()
		if err != nil {
			return err
		}

		if r.shouldRateLimitHistoryAppend(ctx, nsName) {
			if err := r.persistenceRateLimiter.Wait(ctx, quotaRequest); err != nil {
				return err
			}
		}
		_, err = r.shardContext.AppendRawHistoryEvents(ctx, &persistence.AppendRawHistoryNodesRequest{
			IsNewBranch:       prevBranchID != branchID,
			BranchToken:       filteredHistoryBranch,
			History:           historyBlob.rawHistory,
			PrevTransactionID: prevTxnID,
			TransactionID:     txnID,
			NodeID:            historyBlob.nodeID,
			Info: persistence.BuildHistoryGarbageCleanupInfo(
				namespaceID.String(),
				workflowID,
				runID,
			),
		})
		if err != nil {
			return err
		}
		prevTxnID = txnID
		prevBranchID = branchID
	}

	if expectedEventID != lastEventItem.GetEventId()+1 {
		return serviceerror.NewInternalf("Backfill history ended early. Expected events up to %v, but got up to %v", lastEventItem.GetEventId(), expectedEventID-1)
	}

	mutableState.GetExecutionInfo().LastFirstEventTxnId = prevTxnID
	return mutableState.SetCurrentBranchToken(backfillBranchToken)
}

func withReplicationTaskInfo(ctx context.Context, info replicationTaskInfo) context.Context {
	return context.WithValue(ctx, replicationTaskInfoContextKey{}, info)
}

func replicationTaskInfoFromContext(ctx context.Context) replicationTaskInfo {
	if info, ok := ctx.Value(replicationTaskInfoContextKey{}).(replicationTaskInfo); ok {
		return info
	}
	return replicationTaskInfo{}
}

func (r *WorkflowStateReplicatorImpl) shouldRateLimitHistoryAppend(ctx context.Context, nsName string) bool {
	settings := r.persistenceRateLimiterConfig(nsName)
	if !settings.Enabled {
		return false
	}
	info := replicationTaskInfoFromContext(ctx)
	switch settings.Scope {
	case dynamicconfig.HistoryReplicationRateLimiterScopeAll:
		return true
	case dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication:
		return info.isForceReplication &&
			(info.workflowStatus == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING ||
				info.workflowStatus == enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED)
	default:
		return false
	}
}

func (r *WorkflowStateReplicatorImpl) getHistoryFromLocalPaginationFn(
	ctx context.Context,
	branchToken []byte,
	lastEventID int64,
) collection.PaginationFn[*historypb.History] {

	return func(paginationToken []byte) ([]*historypb.History, []byte, error) {
		response, err := r.executionMgr.ReadHistoryBranchByBatch(ctx, &persistence.ReadHistoryBranchRequest{
			ShardID:       r.shardContext.GetShardID(),
			BranchToken:   branchToken,
			MinEventID:    common.FirstEventID,
			MaxEventID:    lastEventID + 1,
			PageSize:      100,
			NextPageToken: paginationToken,
		})
		if err != nil {
			return nil, nil, err
		}
		return slices.Clone(response.History), response.NextPageToken, nil
	}
}

func (r *WorkflowStateReplicatorImpl) getHistoryFromRemotePaginationFn(
	ctx context.Context,
	remoteClusterName string,
	namespaceID namespace.ID,
	workflowID string,
	runID string,
	startEventID int64,
	startEventVersion int64,
	endEventID int64,
	endEventVersion int64,
) collection.PaginationFn[*rawHistoryData] {

	return func(paginationToken []byte) ([]*rawHistoryData, []byte, error) {

		adminClient, err := r.shardContext.GetRemoteAdminClient(remoteClusterName)
		if err != nil {
			return nil, nil, err
		}
		response, err := adminClient.GetWorkflowExecutionRawHistoryV2(ctx, &adminservice.GetWorkflowExecutionRawHistoryV2Request{
			NamespaceId:       namespaceID.String(),
			Execution:         &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
			StartEventId:      startEventID,
			StartEventVersion: startEventVersion,
			EndEventId:        endEventID,
			EndEventVersion:   endEventVersion,
			MaximumPageSize:   1000,
			NextPageToken:     paginationToken,
		})
		if err != nil {
			return nil, nil, err
		}

		batches := make([]*rawHistoryData, 0, len(response.GetHistoryBatches()))
		for idx, blob := range response.GetHistoryBatches() {
			batches = append(batches, &rawHistoryData{
				rawHistory: blob,
				nodeID:     response.GetHistoryNodeIds()[idx],
			})
		}
		return batches, response.NextPageToken, nil
	}
}

func (r *WorkflowStateReplicatorImpl) addEventToCache(
	workflowKey definition.WorkflowKey,
	event *historypb.HistoryEvent,
) {
	switch event.EventType {
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
		enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
		enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
		r.shardContext.GetEventsCache().PutEvent(
			events.EventKey{
				NamespaceID: namespace.ID(workflowKey.NamespaceID),
				WorkflowID:  workflowKey.WorkflowID,
				RunID:       workflowKey.RunID,
				EventID:     event.GetEventId(),
				Version:     event.GetVersion(),
				ShardUUID:   r.shardContext.GetOwner(),
			},
			event,
		)
	default:
	}

}

func sortAncestors(ans []*persistencespb.HistoryBranchRange) []*persistencespb.HistoryBranchRange {
	if len(ans) > 0 {
		// sort ans based onf EndNodeID so that we can set BeginNodeID
		sort.Slice(ans, func(i, j int) bool { return ans[i].GetEndNodeId() < ans[j].GetEndNodeId() })
		ans[0].BeginNodeId = int64(1)
		for i := 1; i < len(ans); i++ {
			ans[i].BeginNodeId = ans[i-1].GetEndNodeId()
		}
	}
	return ans
}
