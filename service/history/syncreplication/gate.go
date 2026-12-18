package syncreplication

import (
	"context"
	"fmt"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Unreleased filters pending barriers down to those still holding their consumers, using only
// local information (no remote call). Safe to call under the workflow lock.
func Unreleased(
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	key definition.WorkflowKey,
	info *persistencespb.WorkflowExecutionInfo,
	pending []Pending,
	now time.Time,
) []Pending {
	if len(pending) == 0 {
		return nil
	}
	if !shard.GetConfig().EnableSyncReplication(nsEntry.Name().String()) {
		return nil // operator kill switch: barriers stop holding
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	if planted(current, PlantedGateAlwaysRelease, key.NamespaceID) {
		return nil // PLANTED BUG (core hold)
	}
	// dispatchVersionCheck (TLA+ NoOrphanEffects): an effect is released only if this cluster's view of
	// the namespace is at least as new as the run's last write. After a forced failover an old active
	// whose namespace view is stale still believes it is active; a transition authored by the new
	// active streams in and would otherwise be released here (receiver-side) and its effect fired,
	// although the new active never released it. Hold until the view catches up.
	stale, nsVersion, runVersion := StaleView(nsEntry, key.WorkflowID, info)
	if stale {
		for _, p := range pending {
			logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, vt: p.Barrier.GetVersionedTransition(), purpose: p.Key,
				origin: p.Barrier.GetOriginCluster(), result: "stale-view",
				detail: fmt.Sprintf("namespace failover version %d < run's last write version %d", nsVersion, runVersion)})
			trackHeld(shard, key, p.Key, true)
		}
		return pending
	}
	active := ActiveHere(shard, key.NamespaceID, key.WorkflowID)
	var out []Pending
	for _, p := range pending {
		vt := p.Barrier.GetVersionedTransition()
		reason := LocalReleaseByAuthor(p.Barrier, IsConfirmed(current, key, vt), current, BarrierAuthor(shard, key, p.Key, p.Barrier), info.GetTransitionHistory(), now)
		// activeOnlyConfirm: a cluster that is not active never releases on its own confirmations; it may
		// still release on the receiving side (the transition was written elsewhere and is present here,
		// e.g. the passive's own close-visibility task of a run closed on the active).
		// selfCheck: a confirmation (in memory or durable) counts only while THIS cluster's own lineage
		// of the run still contains the barrier's transition (it may have adopted another branch).
		if reason == ReleasedConfirmed && !HasTransition(info.GetTransitionHistory(), vt) {
			logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, vt: vt, purpose: p.Key,
				origin: p.Barrier.GetOriginCluster(), result: "selfcheck",
				detail: "confirmed by the passive, but this cluster's lineage no longer contains the transition"})
			reason = NotReleased
		}
		if reason == NotReleased || (!active && reason != ReleasedReceiverSide) {
			out = append(out, p)
			continue
		}
		logDecision(shard.GetLogger(), decision{event: "gate.released", key: key, vt: vt, purpose: p.Key,
			origin: p.Barrier.GetOriginCluster(), result: string(reason),
			detail: fmt.Sprintf("active=%t nsVersion=%d runVersion=%d", active, nsVersion, runVersion)})
		trackHeld(shard, key, p.Key, false)
	}
	return out
}

// AwaitReleased runs the barrier for every still-held barrier. It must be called WITHOUT the
// workflow lock (the passive's pull calls back into this cluster's SyncWorkflowState, which takes
// the lock). It returns nil once all are confirmed, or consts.ErrTaskRetry so the caller (a queue
// task) is retried with backoff and stays held.
func AwaitReleased(
	ctx context.Context,
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	key definition.WorkflowKey,
	currentRunID string,
	held []Pending,
) error {
	if len(held) == 0 {
		return nil
	}
	nsName := nsEntry.Name().String()
	handler := shard.GetMetricsHandler()
	// Operator escape hatch (history.syncReplicationReleaseHeldAsAsync): release durably as async instead
	// of asking a passive that is gone.
	if OperatorReleaseEnabled(shard, nsName) {
		return OperatorRelease(ctx, shard, nsEntry, key, pendingKeys(held))
	}
	// dispatchVersionCheck: never confirm-and-release a transition written at a failover version newer
	// than this cluster's namespace view (stale view after a forced failover).
	if v := nsEntry.FailoverVersion(key.WorkflowID); nsEntry.IsGlobalNamespace() && v < maxBarrierVersion(held) {
		logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, purpose: held[0].Key, result: "stale-view",
			detail: fmt.Sprintf("namespace failover version %d < barrier version %d", v, maxBarrierVersion(held))})
		rescheduler.noteHeld(key.NamespaceID)
		return consts.ErrTaskRetry
	}
	for _, p := range held {
		start := time.Now()
		result, _ := Ensure(ctx, shard, handler, shard.GetLogger(), EnsureRequest{
			Purpose:        p.Key,
			Namespace:      nsEntry,
			Key:            key,
			ArchetypeID:    uint32(chasm.WorkflowArchetypeID),
			VT:             p.Barrier.GetVersionedTransition(),
			CurrentRunID:   currentRunID,
			CurrentCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
			Timeout:        shard.GetConfig().SyncReplicationEnsureRPCTimeout(nsName),
		})
		if result != enumsspb.ENSURE_REPLICATED_RESULT_OK {
			metrics.SyncReplicationGateHeld.With(handler).Record(1, metrics.NamespaceTag(nsName), metrics.StringTag("barrier", KeyKind(p.Key)))
			logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, vt: p.Barrier.GetVersionedTransition(), purpose: p.Key,
				origin: p.Barrier.GetOriginCluster(), latency: time.Since(start), result: result.String()})
			trackHeld(shard, key, p.Key, true)
			rescheduler.noteHeld(key.NamespaceID)
			return consts.ErrTaskRetry
		}
		metrics.SyncReplicationGateReleased.With(handler).Record(1, metrics.NamespaceTag(nsName), metrics.StringTag("reason", string(ReleasedConfirmed)))
		logDecision(shard.GetLogger(), decision{event: "gate.released", key: key, vt: p.Barrier.GetVersionedTransition(), purpose: p.Key,
			origin: p.Barrier.GetOriginCluster(), latency: time.Since(start), result: string(ReleasedConfirmed)})
		trackHeld(shard, key, p.Key, false)
	}
	// activeOnlyConfirm: re-check right before releasing (the OKs may have arrived after a demotion).
	if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, purpose: held[0].Key, result: "demoted",
			detail: "confirmed, but this cluster is no longer active: not released"})
		rescheduler.noteHeld(key.NamespaceID)
		return consts.ErrTaskRetry
	}
	return nil
}

// ErrWorkflowTaskHeld is returned to Matching from RecordWorkflowTaskStarted while the workflow
// task is held by a barrier. BUSY_WORKFLOW makes Matching keep the task and move on.
var ErrWorkflowTaskHeld = &serviceerror.ResourceExhausted{
	Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
	Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
	Message: "workflow task is held by a sync replication barrier",
}

// HeldError is returned from inside the RecordWorkflowTaskStarted transaction when the workflow
// task is held; it carries what the caller needs to run the barrier once the lock is released.
type HeldError struct {
	Namespace *namespace.Namespace
	Key       definition.WorkflowKey
	Pending   []Pending
}

func (e *HeldError) Error() string { return ErrWorkflowTaskHeld.Error() }

// AwaitHeldWorkflowTask runs the barrier for a HeldError (workflow lock released). It returns nil
// when the barrier is now confirmed (the caller retries the API once), else ErrWorkflowTaskHeld.
func AwaitHeldWorkflowTask(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, held *HeldError) error {
	cur, _ := currentRunID(ctx, wcc, held.Key.NamespaceID, held.Key.WorkflowID)
	if err := AwaitReleased(ctx, shard, held.Namespace, held.Key, cur, held.Pending); err != nil {
		return ErrWorkflowTaskHeld
	}
	return nil
}

// OnWorkflowTaskStarted runs inside the RecordWorkflowTaskStarted transaction. It checks the gate
// with local information only (returning *HeldError while held) and, when released, durably records confirmations and drops
// completion barriers whose consumer (this workflow task) is now running.
func OnWorkflowTaskStarted(shard historyi.ShardContext, ms historyi.MutableState, key definition.WorkflowKey) error {
	info := ms.GetExecutionInfo()
	pending := WorkflowTaskBarriers(info)
	if len(pending) == 0 {
		return nil
	}
	nsEntry := ms.GetNamespaceEntry()
	if planted(shard.GetClusterMetadata().GetCurrentClusterName(), WFTForceHeld, key.NamespaceID) {
		return &HeldError{Namespace: nsEntry, Key: key}
	}
	if held := Unreleased(shard, nsEntry, key, info, pending, shard.GetTimeSource().Now()); len(held) != 0 {
		return &HeldError{Namespace: nsEntry, Key: key, Pending: held}
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	if _, ok := info.GetReplicationBarriers()[commonsr.KeySignal]; ok {
		// pauseAdmit: the held workflow task is being dispatched; wake the queued replicated signals (they re-check
		// under the lock, so a wake-up for a transaction that does not commit is harmless).
		defer NotifyAdmit(current, key.NamespaceID, key.WorkflowID)
	}
	for _, p := range pending {
		if p.Key == KeyStart || commonsr.IsUpdateKey(p.Key) {
			// Kept (marked confirmed): the start barrier marks a sync-started run; an update barrier
			// tells later Poll/dedupe calls that the update was replicated (UPD-2).
			if !p.Barrier.GetConfirmed() && !p.Barrier.GetAsyncReleased() && IsConfirmed(current, key, p.Barrier.GetVersionedTransition()) {
				p.Barrier.Confirmed = true
			}
			continue
		}
		delete(info.ReplicationBarriers, p.Key)
	}
	return nil
}

// FailUnconfirmedActivity fails a replicated activity (OnUnavailable=FAIL) whose dispatch could
// not be confirmed by its barrier deadline. The activity never ran. It is failed with a
// non-retryable ApplicationFailure of type ReplicationUnavailable, recorded in history, so the
// workflow reacts deterministically. No-op if the barrier got released meanwhile.
func FailUnconfirmedActivity(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey, scheduledEventID int64) error {
	return api.GetAndUpdateWorkflowWithNew(ctx, nil, key, func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		ms := lease.GetMutableState()
		if !ms.IsWorkflowExecutionRunning() {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		ai, ok := ms.GetActivityInfo(scheduledEventID)
		if !ok || ai.StartedEventId != common.EmptyEventID {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		held := Unreleased(shard, ms.GetNamespaceEntry(), key, ms.GetExecutionInfo(),
			ActivityTaskBarriers(ms.GetExecutionInfo(), scheduledEventID), shard.GetTimeSource().Now())
		if len(held) == 0 {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		f := &failurepb.Failure{
			Message: "the passive replica did not confirm the activity's scheduling before its replication deadline; the activity was not dispatched",
			Source:  "Server",
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:         commonsr.ActivityUnavailableFailureType,
				NonRetryable: true,
			}},
		}
		if _, err := ms.AddActivityTaskFailedEvent(scheduledEventID, common.EmptyEventID, f,
			enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, consts.IdentityHistoryService, nil); err != nil {
			return nil, err
		}
		logDecision(shard.GetLogger(), decision{event: "activity.replication_unavailable", key: key,
			vt: held[0].Barrier.GetVersionedTransition(), purpose: held[0].Key, origin: held[0].Barrier.GetOriginCluster(),
			result: commonsr.ActivityUnavailableFailureType, detail: "FAIL-mode activity failed past its barrier deadline; never dispatched"})
		return &api.UpdateWorkflowAction{CreateWorkflowTask: true}, nil
	}, nil, shard, wcc)
}

// FailDispatchDue reports whether a held activity-dispatch barrier opted in to fail-fast
// (failDispatchAfterMs) and is past its fail-dispatch time. By default (not opted in) an unconfirmed
// dispatch stays held: only the activity's own ScheduleToStart/ScheduleToClose can time it out.
func FailDispatchDue(held []Pending, now time.Time) bool {
	for _, p := range held {
		if at := p.Barrier.GetFailDispatchAt(); at != nil && !now.Before(at.AsTime()) {
			return true
		}
	}
	return false
}

// ActiveHere reports whether this cluster's CURRENT namespace view says it is the active cluster for
// the workflow (activeOnlyConfirm: only the active may reply CONFIRMED or release a gate).
func ActiveHere(shard historyi.ShardContext, namespaceID, workflowID string) bool {
	ns, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(namespaceID))
	if err != nil {
		return false
	}
	return ns.ActiveClusterName(namespace.RoutingKey{ID: workflowID}) == shard.GetClusterMetadata().GetCurrentClusterName()
}

// GuardConfirmation applies activeOnlyConfirm to a sync start's outcome: a CONFIRMED status from a
// cluster that is no longer active becomes ReplicationUnconfirmed (the caller retries; the new
// active resolves it). Other outcomes pass through.
func GuardConfirmation(status enumsspb.SyncReplicationStatus, err error, active bool) (enumsspb.SyncReplicationStatus, error) {
	if err == nil && status == enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED && !active {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
			"this cluster is no longer active for the namespace; retry with the same request id (it resolves on the new active)")
	}
	return status, err
}

// heldConsumers tracks distinct (cluster, run, barrier) consumers currently held, for the
// sync_replication_held_tasks gauge (bounded; a lost entry only skews the gauge).
var heldConsumers = struct {
	sync.Mutex
	m map[string]struct{}
}{m: make(map[string]struct{})}

func trackHeld(shard historyi.ShardContext, key definition.WorkflowKey, purpose string, held bool) {
	k := shard.GetClusterMetadata().GetCurrentClusterName() + "|" + key.NamespaceID + "|" + key.RunID + "|" + purpose
	heldConsumers.Lock()
	if held {
		if len(heldConsumers.m) < 1_000_000 {
			heldConsumers.m[k] = struct{}{}
		}
	} else {
		delete(heldConsumers.m, k)
	}
	n := len(heldConsumers.m)
	heldConsumers.Unlock()
	metrics.SyncReplicationHeldConsumers.With(shard.GetMetricsHandler()).Record(float64(n))
	metrics.SyncReplicationConfirmedCacheSize.With(shard.GetMetricsHandler()).Record(float64(cache.size()))
}

// StaleView reports whether this cluster's namespace view is older than the run's last write: the
// namespace failover version is below the failover version of the run's last versioned transition.
func StaleView(nsEntry *namespace.Namespace, workflowID string, info *persistencespb.WorkflowExecutionInfo) (stale bool, nsVersion int64, runVersion int64) {
	h := info.GetTransitionHistory()
	if nsEntry == nil || len(h) == 0 || !nsEntry.IsGlobalNamespace() {
		return false, 0, 0
	}
	nsVersion = nsEntry.FailoverVersion(workflowID)
	runVersion = h[len(h)-1].GetNamespaceFailoverVersion()
	return nsVersion < runVersion, nsVersion, runVersion
}

func maxBarrierVersion(held []Pending) int64 {
	var v int64
	for _, p := range held {
		v = max(v, p.Barrier.GetVersionedTransition().GetNamespaceFailoverVersion())
	}
	return v
}

// BarrierAuthor derives the cluster that wrote a barrier's transition from the barrier's own versioned
// transition (the owner of its namespace failover version). The stored origin is kept for logs only;
// a mismatch is counted and logged (it was the G20-era completion-barrier origin bug).
func BarrierAuthor(shard historyi.ShardContext, key definition.WorkflowKey, purpose string, b *persistencespb.ReplicationBarrier) string {
	author := shard.GetClusterMetadata().ClusterNameForFailoverVersion(true, b.GetVersionedTransition().GetNamespaceFailoverVersion())
	if stored := b.GetOriginCluster(); stored != "" && stored != author {
		metrics.SyncReplicationBarrierOriginMismatch.With(shard.GetMetricsHandler()).Record(1, metrics.StringTag("barrier", KeyKind(purpose)))
		logDecision(shard.GetLogger(), decision{event: "gate.origin-mismatch", key: key, vt: b.GetVersionedTransition(), purpose: purpose,
			origin: stored, result: "derived=" + author, detail: "stored origin differs from the author of the barrier's transition; using the derived author"})
	}
	return author
}
