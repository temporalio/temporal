package history

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"

	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
	wcache "go.temporal.io/server/service/history/workflow/cache"
)

// syncReplicationCloseGate holds a task that consumes a replicated run's CLOSE (G20) until the passive
// confirms the close: close transfer tasks (parent notification, parent close policy), close/delete
// visibility, outbound callbacks of a closed run, retention deletion and archival. It returns nil when
// the task may proceed, or consts.ErrTaskRetry (an expected, non-counting retry; never DLQ'd).
// It is a no-op for running runs and for runs without a close barrier, and never holds the workflow
// lock across the barrier round trip.
func syncReplicationCloseGate(ctx context.Context, shard historyi.ShardContext, cache wcache.Cache, task tasks.Task) error {
	// Cheap pre-check before loading the run: the feature is off for the namespace (as in Unreleased,
	// turning it off releases every barrier).
	nsEntry, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(task.GetNamespaceID()))
	if enabled := shard.GetConfig().EnableSyncReplication; err != nil || enabled == nil || !enabled(nsEntry.Name().String()) {
		return nil
	}
	key := definition.NewWorkflowKey(task.GetNamespaceID(), task.GetWorkflowID(), task.GetRunID())
	weContext, release, err := getWorkflowExecutionContextForTask(ctx, shard, cache, task)
	if err != nil {
		return closeGateLoadError(err)
	}
	ms, err := weContext.LoadMutableState(ctx, shard)
	if err != nil || ms == nil {
		release(err)
		if _, notFound := errors.AsType[*serviceerror.NotFound](err); notFound {
			syncreplication.UntrackHeld(shard, key, syncreplication.AnyKey) // RT-2: the run is gone
		}
		return closeGateLoadError(err)
	}
	// A close barrier exists only on a closed run (it is added by the closing transaction).
	info := ms.GetExecutionInfo()
	pending := syncreplication.CloseBarriers(info)
	if len(pending) == 0 || ms.IsWorkflowExecutionRunning() {
		release(nil)
		if len(pending) == 0 {
			syncreplication.UntrackHeld(shard, key, syncreplication.IsKey(syncreplication.KeyClose)) // RT-2
		}
		return nil
	}
	nsEntry = ms.GetNamespaceEntry()
	held := syncreplication.Unreleased(shard, nsEntry, key, info, pending, shard.GetTimeSource().Now())
	needsMark := syncreplication.NeedsDurableMark(syncreplication.CurrentView(shard, nsEntry), key.WorkflowID, pending[0].Barrier)
	release(nil)
	if len(held) > 0 {
		if err := syncreplication.AwaitReleased(ctx, shard, nsEntry, key, "", held); err != nil {
			return err
		}
		// selfCheck: the passive's OK is not enough; re-check this cluster's own state once (the gate's
		// Unreleased only counts a confirmation whose transition is still on this cluster's lineage).
		if err := syncReplicationCloseGateRecheck(ctx, shard, cache, task); err != nil {
			return err
		}
	}
	// SRV-5-R: the active records the close's durable mark (best effort: a blocked non-active reader
	// hints for it again) so other members' local readers (close visibility) can release.
	if needsMark && syncreplication.ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		_, _ = syncreplication.WriteDurableMark(ctx, shard, api.NewWorkflowConsistencyChecker(shard, cache), key, []string{syncreplication.KeyClose})
	}
	return nil
}

func syncReplicationCloseGateRecheck(ctx context.Context, shard historyi.ShardContext, cache wcache.Cache, task tasks.Task) error {
	weContext, release, err := getWorkflowExecutionContextForTask(ctx, shard, cache, task)
	if err != nil {
		return closeGateLoadError(err)
	}
	ms, err := weContext.LoadMutableState(ctx, shard)
	if err != nil || ms == nil {
		release(err)
		return closeGateLoadError(err)
	}
	info := ms.GetExecutionInfo()
	key := definition.NewWorkflowKey(task.GetNamespaceID(), task.GetWorkflowID(), task.GetRunID())
	held := syncreplication.Unreleased(shard, ms.GetNamespaceEntry(), key, info, syncreplication.CloseBarriers(info), shard.GetTimeSource().Now())
	release(nil)
	if len(held) != 0 {
		return consts.ErrTaskRetry
	}
	return nil
}

// closeGateLoadError: the gate fails CLOSED (SRV-FAILOPEN). A transient error loading the run must not
// let a close consumer through unchecked (the task's own processing could succeed a moment later and
// act on an unconfirmed close). NotFound passes: the run is gone (or never existed here), so the
// task's own processing finds nothing to act on.
func closeGateLoadError(err error) error {
	if err == nil {
		return consts.ErrTaskRetry // no mutable state and no error: retry rather than guess
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return nil
	}
	return err
}
