package ndc

import (
	"bytes"
	"context"
	"slices"

	enumspb "go.temporal.io/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/wideevents"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Conflict-resolution wide events cover state-based replication only. Its entry points install a
// collector while a replication task is applied, and the transaction manager emits the collected
// events once it commits, so support sees only conflicts that took effect. A failed commit drops
// them; the retried task detects the conflict again. Event-based replication installs no collector
// and emits nothing.

type conflictEventsContextKey struct{}

type conflictEvents struct {
	shardContext historyi.ShardContext
	taskType     string
	payloads     []wideevents.ReplicationLifecyclePayload
}

// withConflictEvents returns ctx with a collector, reusing one a caller already installed. When the
// events are disabled it returns ctx unchanged and a nil collector.
func withConflictEvents(
	ctx context.Context,
	shardContext historyi.ShardContext,
	taskType string,
) (context.Context, *conflictEvents) {
	if events, ok := ctx.Value(conflictEventsContextKey{}).(*conflictEvents); ok {
		return ctx, events
	}
	if !shardContext.GetConfig().EmitConflictResolutionEvents() {
		return ctx, nil
	}
	events := &conflictEvents{shardContext: shardContext, taskType: taskType}
	return context.WithValue(ctx, conflictEventsContextKey{}, events), events
}

// discard drops the collected events, for state that was cleared before it was committed.
func (e *conflictEvents) discard() {
	if e != nil {
		e.payloads = nil
	}
}

// discardRun drops the collected events about runID, for a run whose changes are not committed.
func (e *conflictEvents) discardRun(runID string) {
	if e == nil {
		return
	}
	e.payloads = slices.DeleteFunc(e.payloads, func(payload wideevents.ReplicationLifecyclePayload) bool {
		return payload.RunID == runID
	})
}

// flush emits the collected events if the commit succeeded, and drops them either way.
func (e *conflictEvents) flush(err error) {
	if e == nil {
		return
	}
	payloads := e.payloads
	e.payloads = nil
	if err != nil {
		return
	}
	for _, payload := range payloads {
		wideevents.Emit(e.shardContext.GetEventLogger(), payload)
	}
}

// conflictEventsFor returns the collector for ctx, or nil when the events are disabled. Callers
// check it before reading any state for an event.
func conflictEventsFor(ctx context.Context) *conflictEvents {
	if events, ok := ctx.Value(conflictEventsContextKey{}).(*conflictEvents); ok {
		return events
	}
	return nil
}

func (e *conflictEvents) add(
	ctx context.Context,
	mutableState historyi.MutableState,
	phase string,
	details map[string]any,
) {
	executionInfo := mutableState.GetExecutionInfo()
	executionState := mutableState.GetExecutionState()
	origin := wideevents.ReplicationTaskOriginFromContext(ctx)
	sourceCluster := origin.ClusterName
	if sourceCluster == "" {
		sourceCluster = replicationTaskInfoFromContext(ctx).sourceClusterName
	}
	details["event_type"] = wideevents.ConflictResolutionEventType
	details["phase"] = phase
	// Non-workflow archetypes carry their business ID as the workflow ID; name the archetype.
	if name, ok := e.shardContext.ChasmRegistry().ArchetypeDisplayName(mutableState.ChasmTree().ArchetypeID()); ok {
		details["archetype"] = name
	}
	payload := wideevents.ReplicationLifecyclePayload{
		Phase:         wideevents.ReplicationApplied,
		TaskType:      e.taskType,
		Shard:         e.shardContext.GetShardID(),
		NamespaceID:   executionInfo.GetNamespaceId(),
		WorkflowID:    executionInfo.GetWorkflowId(),
		RunID:         executionState.GetRunId(),
		State:         executionState.GetState().String(),
		Status:        executionState.GetStatus().String(),
		Outcome:       "applied",
		SourceCluster: sourceCluster,
		SourceShard:   origin.ShardID,
		SourceTaskID:  origin.TaskID,
		Details:       details,
	}
	if entry := mutableState.GetNamespaceEntry(); entry != nil {
		payload.Namespace = entry.Name().String()
	}
	payload.PopulateParentInfo(executionInfo)
	e.payloads = append(e.payloads, payload)
}

// addBranchCreatedEvent records a new history branch forked from the base branch after forkItem.
// The branch holds incoming events that diverge from the local history; it is not current yet.
func addBranchCreatedEvent(
	ctx context.Context,
	mutableState historyi.MutableState,
	baseBranchToken []byte,
	forkItem *historyspb.VersionHistoryItem,
	branchIndex int32,
) {
	events := conflictEventsFor(ctx)
	if events == nil {
		return
	}
	versionHistories := mutableState.GetExecutionInfo().GetVersionHistories()
	// A fork at the base branch's tip only extends it, as backfill does when catching up a
	// lagging cluster, so nothing diverged.
	for _, history := range versionHistories.GetHistories() {
		if !bytes.Equal(history.GetBranchToken(), baseBranchToken) {
			continue
		}
		if lastItem, err := versionhistory.GetLastVersionHistoryItem(history); err == nil && lastItem.Equal(forkItem) {
			return
		}
	}
	details := map[string]any{
		"fork_event_id": forkItem.GetEventId(),
		"fork_version":  forkItem.GetVersion(),
		"branch_index":  branchIndex,
		"branch_count":  len(versionHistories.GetHistories()),
	}
	if current, err := versionhistory.GetCurrentVersionHistory(versionHistories); err == nil {
		addLastItemDetails(details, "current_branch", current)
	}
	events.add(ctx, mutableState, wideevents.ConflictResolutionPhaseBranchCreated, details)
}

// addBranchSwitchedEvent records that the current branch moved from one branch to another, so the
// local events after the fork point are no longer part of the run's history. to is the history the
// new current branch is committed with. previousState holds the pending children of the branch
// moved off; they are orphaned if initiated off to.
func addBranchSwitchedEvent(
	ctx context.Context,
	mutableState historyi.MutableState,
	from *historyspb.VersionHistory,
	fromIndex int32,
	to *historyspb.VersionHistory,
	toIndex int32,
	newBranch bool,
	previousState historyi.MutableState,
) {
	events := conflictEventsFor(ctx)
	if events == nil {
		return
	}
	// Moving onto a branch that contains the whole previous branch, such as one backfilled while
	// catching up, drops no local events.
	if fromLastItem, err := versionhistory.GetLastVersionHistoryItem(from); err == nil &&
		versionhistory.ContainsVersionHistoryItem(to, fromLastItem) {
		return
	}
	details := map[string]any{
		"from_branch_index": fromIndex,
		"to_branch_index":   toIndex,
		"new_branch":        newBranch,
		"orphaned_children": hasOrphanedChildren(previousState, to),
	}
	if forkItem, err := versionhistory.FindLCAVersionHistoryItem(from, to); err == nil {
		details["fork_event_id"] = forkItem.GetEventId()
		details["fork_version"] = forkItem.GetVersion()
	}
	addLastItemDetails(details, "from_branch", from)
	addLastItemDetails(details, "to_branch", to)
	events.add(ctx, mutableState, wideevents.ConflictResolutionPhaseBranchSwitched, details)
}

// addRunSupersededEvent records that winner superseded loser: suppression terminated loser or
// turned it into a zombie. The event is about loser, the run whose state changed.
func addRunSupersededEvent(
	ctx context.Context,
	winner Workflow,
	loser Workflow,
	outcome string,
) {
	events := conflictEventsFor(ctx)
	if events == nil {
		return
	}
	details := map[string]any{
		"superseding_run_id": winner.GetMutableState().GetExecutionState().GetRunId(),
		"outcome":            outcome,
	}
	events.add(ctx, loser.GetMutableState(), wideevents.ConflictResolutionPhaseRunSuperseded, details)
}

// addRunTerminatedBySourceEvent records a run that the cluster that wrote it had already terminated
// for a conflict. Its termination names only the winning failover version, not the winning run, so
// the receiver's current run is recorded as current_run_id rather than as the superseding run.
func addRunTerminatedBySourceEvent(
	ctx context.Context,
	current Workflow,
	terminated Workflow,
) {
	events := conflictEventsFor(ctx)
	if events == nil {
		return
	}
	details := map[string]any{
		"current_run_id": current.GetMutableState().GetExecutionState().GetRunId(),
		"outcome":        wideevents.ConflictResolutionOutcomeTerminatedBySource,
	}
	events.add(ctx, terminated.GetMutableState(), wideevents.ConflictResolutionPhaseRunSuperseded, details)
}

func addLastItemDetails(details map[string]any, prefix string, versionHistory *historyspb.VersionHistory) {
	if lastItem, err := versionhistory.GetLastVersionHistoryItem(versionHistory); err == nil {
		details[prefix+"_last_event_id"] = lastItem.GetEventId()
		details[prefix+"_last_version"] = lastItem.GetVersion()
	}
}

// hasOrphanedChildren reports whether a pending child was initiated off branch, so making branch
// current leaves the child, if it was created, without a parent to record its result.
func hasOrphanedChildren(mutableState historyi.MutableState, branch *historyspb.VersionHistory) bool {
	for initiatedID, child := range mutableState.GetPendingChildExecutionInfos() {
		if !versionhistory.ContainsVersionHistoryItem(
			branch,
			versionhistory.NewVersionHistoryItem(initiatedID, child.GetVersion()),
		) {
			return true
		}
	}
	return false
}

// terminatedByVersionConflict reports whether the run was terminated by conflict resolution on the
// cluster that wrote it, i.e. it was already superseded there before reaching this cluster.
func terminatedByVersionConflict(ctx context.Context, mutableState historyi.MutableState) bool {
	if mutableState.GetExecutionState().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		return false
	}
	event, err := mutableState.GetCompletionEvent(ctx)
	if err != nil {
		return false
	}
	return event.GetWorkflowExecutionTerminatedEventAttributes().GetReason() == common.FailureReasonWorkflowTerminationDueToVersionConflict
}
