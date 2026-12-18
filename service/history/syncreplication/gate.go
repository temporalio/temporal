package syncreplication

import (
	"context"
	"fmt"
	"slices"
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
	// Membership, active cluster and failover version come from the registry's CURRENT view, not the
	// entry cached on the mutable state (SRV-MEMBER).
	view := CurrentView(shard, nsEntry)
	stale, nsVersion, runVersion := StaleView(view, key.WorkflowID, info)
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
		v := ReleaseVerdict(ReleaseInput{Shard: shard, View: view, Key: key, Purpose: p.Key, Barrier: p.Barrier,
			History: info.GetTransitionHistory(), Active: active, Now: now})
		reason := v.Reason
		if v.Why != "" {
			logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, vt: vt, purpose: p.Key,
				origin: v.Author, result: v.Why})
		}
		p.Author = v.NeedsMembersExcept
		// activeOnlyConfirm: a cluster that is not active never releases on its own confirmations; it may
		// still release on the receiving side (the transition was written elsewhere and is present here,
		// e.g. the passive's own close-visibility task of a run closed on the active).
		if reason == NotReleased || (!active && !v.PassiveLocal) {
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

// ReleaseInput is everything the release/confirm predicate looks at, read once by the caller.
type ReleaseInput struct {
	Shard   historyi.ShardContext
	View    *namespace.Namespace // CURRENT namespace view (CurrentView), never the mutable state's cached entry
	Key     definition.WorkflowKey
	Purpose string
	Barrier *persistencespb.ReplicationBarrier
	History []*persistencespb.VersionedTransition // this cluster's own transition history of the run
	Active  bool                                  // this cluster is active for the workflow in View
	Now     time.Time
}

// Verdict is the predicate's answer.
type Verdict struct {
	Reason ReleaseReason
	Author string // derived author of the barrier's transition
	// NeedsMembersExcept is set (to the author) when a receiving-side release still needs the members
	// other than the author and this cluster: the barrier round trip asks only them.
	NeedsMembersExcept string
	Why                string // non-empty when a rule turned a release into a hold (for the decision log)
	// PassiveLocal: released on a NON-active cluster from the active's durable record (or receiving
	// side), for this cluster's local readers only.
	PassiveLocal bool
}

// ReleaseVerdict is THE release/confirm predicate (SRV-PRED). Every path that releases a held consumer
// or reports CONFIRMED calls it: the task gates (Unreleased), the close gate, result long-polls
// (MaskUnconfirmedClose via Unreleased), the sync start / update replies. Rules, in order (TLA names):
//
//  1. async_released (durable, monotonic) or an ASYNC deadline passed -> released (no confirmation).
//  2. confirmed: EVERY member of the CURRENT replica set except this cluster confirmed the VT, per
//     member, from memory or the barrier's durable per-member record (SRV-MEMBER / F-HO-2). A
//     confirmation collected under an older, smaller set never covers a member that joined since.
//  3. receiving side (G13/G17): the author is the owner of the VT's own failover version (derived,
//     never the stored origin); if author != me and I have the VT, the author counts as ONE member;
//     when this cluster is active, every OTHER member (minus me and the author) must still confirm
//     (F-HO-1). With two members that set is empty.
//  4. selfCheck: a confirmation counts only while this cluster's own lineage still contains the VT.
//
// activeOnlyConfirm (G16) and dispatchVersionCheck are applied by the gate around it (they are
// per-run, not per-barrier); requesterActiveCheck / memberOnlyOK are the passive's side (passive.go).
func ReleaseVerdict(in ReleaseInput) Verdict {
	current := in.Shard.GetClusterMetadata().GetCurrentClusterName()
	vt := in.Barrier.GetVersionedTransition()
	author := BarrierAuthor(in.Shard, in.Key, in.Purpose, in.Barrier)
	durable := in.Barrier.GetConfirmedClusters()
	var confirmed bool
	if in.Active {
		confirmed = IsConfirmed(current, in.View, in.Key, vt, durable, "")
	} else if passiveReleaseFromMark(in.Shard, in.View) {
		// activeOnlyConfirm (G16): a non-active cluster never counts its own (in-memory) confirmations,
		// e.g. those it collected before it was demoted. Only the active's durable record counts, and
		// only for its local readers (the gate never dispatches effects on a non-active cluster).
		confirmed = len(RequiredConfirmers(in.View, in.Key.WorkflowID, current, "")) > 0 &&
			DurablyConfirmed(in.View, in.Key.WorkflowID, current, "", durable)
	}
	if !confirmed && in.View != nil && soleMember(in.View, in.Key.WorkflowID, current) {
		// F-HO-6: this cluster is the ONLY member of its current view (single-member namespace, or the
		// passive was removed). "Every current member has it" holds trivially: release. Every reader
		// (gates, read masking, visibility close, waiters, update outcomes) goes through this verdict, so
		// none stays masked after the member list shrinks.
		confirmed = true
	}
	v := Verdict{Reason: LocalReleaseByAuthor(in.Barrier, confirmed, current, author, in.History, in.Now), Author: author}
	if v.Reason == ReleasedReceiverSide && len(RequiredConfirmers(in.View, in.Key.WorkflowID, current, author)) > 0 {
		if in.Active {
			if !IsConfirmed(current, in.View, in.Key, vt, durable, author) {
				v.Reason, v.NeedsMembersExcept = NotReleased, author
				v.Why = "receiver-needs-members"
			}
		} else if !passiveReleaseFromMark(in.Shard, in.View) || !DurablyConfirmed(in.View, in.Key.WorkflowID, current, author, durable) {
			// A non-active cluster never asks anyone: its local readers (e.g. close visibility) release
			// only once the ACTIVE's full verdict was recorded durably (confirmed_clusters) and covers
			// every current member (SRV-5-R (d), PassiveVisibleCloseIsFinal).
			v.Reason, v.Why = NotReleased, "receiver-awaits-durable-confirmation"
		}
	}
	if v.Reason == ReleasedConfirmed && !HasTransition(in.History, vt) {
		v.Reason, v.Why = NotReleased, "selfcheck"
	}
	v.PassiveLocal = !in.Active && (v.Reason == ReleasedConfirmed || v.Reason == ReleasedReceiverSide)
	return v
}

// soleMember reports whether self is the only member of the view's replica set for the workflow.
func soleMember(view *namespace.Namespace, workflowID, self string) bool {
	names := view.ClusterNames(workflowID)
	return len(names) == 1 && names[0] == self
}

// passiveReleaseFromMark: history.syncReplicationPassiveReleaseFromMark (default on). Precondition SRV-7:
// every history host of EVERY member cluster (passives included) applies a membership change before the
// control plane catches a new member up, makes it failover-eligible, or tears an old member down. A host
// whose view is stale can release against the old set (e.g. the receiving side on {A,B}); that is safe
// only because no newly added member can become active before every host has refreshed.
func passiveReleaseFromMark(shard historyi.ShardContext, view *namespace.Namespace) bool {
	f := shard.GetConfig().SyncReplicationPassiveReleaseFromMark
	return f != nil && view != nil && f(view.Name().String())
}

// DurablyConfirmed reports whether the durable per-member record covers every current member other than
// self and the author.
func DurablyConfirmed(view *namespace.Namespace, workflowID, self, author string, durable []string) bool {
	for _, m := range RequiredConfirmers(view, workflowID, self, author) {
		if !slices.Contains(durable, m) {
			return false
		}
	}
	return true
}

// RecordDurableConfirmation writes the barrier's durable confirmation (SRV-5-R mark) inside an ACTIVE
// transaction, only when the full ReleaseVerdict says CONFIRMED: confirmed_clusters is REPLACED (never
// unioned) with the current replica set (every member, self included, has the transition). Returns
// whether it wrote. It never gates or tags anything itself.
func RecordDurableConfirmation(shard historyi.ShardContext, view *namespace.Namespace, key definition.WorkflowKey, purpose string,
	b *persistencespb.ReplicationBarrier, history []*persistencespb.VersionedTransition) bool {
	if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		return false
	}
	v := ReleaseVerdict(ReleaseInput{Shard: shard, View: view, Key: key, Purpose: purpose, Barrier: b, History: history,
		Active: true, Now: shard.GetTimeSource().Now()})
	if v.Reason != ReleasedConfirmed && v.Reason != ReleasedReceiverSide {
		return false
	}
	members := slices.Clone(view.ClusterNames(key.WorkflowID))
	slices.Sort(members)
	if slices.Equal(members, b.GetConfirmedClusters()) {
		return false
	}
	b.ConfirmedClusters = members
	b.Confirmed = true // historical marker only (never releases on its own)
	return true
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
	// A non-active cluster never issues barriers (activeOnlyEnsure). Its held consumers are local
	// readers waiting for the active's durable mark: hint the active (rate-limited, answer ignored) and
	// keep holding; the queue task retries (non-counting) for as long as it is blocked.
	if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		metrics.SyncReplicationBarrierSkippedNotActive.With(handler).Record(1, metrics.NamespaceTag(nsName))
		logDecision(shard.GetLogger(), decision{event: "active.barrier", key: key, purpose: held[0].Key,
			result: enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE.String(),
			detail: "this cluster is not active in its own namespace view: no EnsureReplicated issued"})
		if view := CurrentView(shard, nsEntry); passiveReleaseFromMark(shard, view) {
			sendRemarkHints(ctx, shard, view, key, held)
		}
		rescheduler.noteHeld(key.NamespaceID)
		return consts.ErrTaskRetry
	}
	// Every required member is unreachable (breaker): nothing can confirm now; skip the per-attempt work.
	if MembersUnreachable(shard, nsEntry, key.WorkflowID) {
		metrics.SyncReplicationOverload.With(handler).Record(1, metrics.StringTag("reason", "member-unreachable"))
		rescheduler.noteHeld(key.NamespaceID)
		return consts.ErrTaskRetry
	}
	// dispatchVersionCheck: never confirm-and-release a transition written at a failover version newer
	// than this cluster's namespace view (stale view after a forced failover).
	if v := nsEntry.FailoverVersion(key.WorkflowID); nsEntry.IsGlobalNamespace() && v < maxBarrierVersion(held) {
		logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, purpose: held[0].Key, result: "stale-view",
			detail: fmt.Sprintf("namespace failover version %d < barrier version %d", v, maxBarrierVersion(held))})
		rescheduler.noteHeld(key.NamespaceID)
		return consts.ErrTaskRetry
	}
	view := CurrentView(shard, nsEntry)
	for _, p := range held {
		start := time.Now()
		result, _ := Ensure(ctx, shard, handler, shard.GetLogger(), EnsureRequest{
			Purpose:        p.Key,
			Author:         p.Author,
			NoWait:         true, // queue task: never queue for a slot (PERF-4 re-drive limit)
			Namespace:      view,
			Key:            key,
			ArchetypeID:    uint32(chasm.WorkflowArchetypeID),
			VT:             p.Barrier.GetVersionedTransition(),
			CurrentRunID:   currentRunID,
			CurrentCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
			Timeout:        AttemptCap(shard.GetConfig().SyncReplicationEnsureRPCTimeout(nsName), nsEntry, key.WorkflowID, shard.GetClusterMetadata().GetCurrentClusterName()),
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
	view := CurrentView(shard, nsEntry)
	if _, ok := info.GetReplicationBarriers()[commonsr.KeySignal]; ok {
		// pauseAdmit: the held workflow task is being dispatched; wake the queued replicated signals (they re-check
		// under the lock, so a wake-up for a transaction that does not commit is harmless).
		defer NotifyAdmit(shard.GetClusterMetadata().GetCurrentClusterName(), key.NamespaceID, key.WorkflowID)
	}
	for _, p := range pending {
		if p.Key == KeyStart || commonsr.IsUpdateKey(p.Key) {
			// Kept (with its durable per-member confirmations): the start barrier marks a sync-started
			// run; an update barrier tells later Poll/dedupe calls that the update was replicated (UPD-2).
			if !p.Barrier.GetAsyncReleased() {
				if RecordDurableConfirmation(shard, view, key, p.Key, p.Barrier, info.GetTransitionHistory()) {
					ms.MarkSyncReplicationStateUpdated() // in-place barrier change: a real, replicated transition
				}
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

// CurrentView returns this host's CURRENT namespace view from the registry (falling back to fallback):
// the replica set, active cluster and failover version used for a release decision. The registry
// lags the control plane by at most its refresh interval (system.namespaceCacheRefreshInterval,
// default 2s) plus propagation; see docs/review-oss.md SRV-MEMBER for why that lag is bounded and safe.
func CurrentView(shard historyi.ShardContext, fallback *namespace.Namespace) *namespace.Namespace {
	id := namespace.ID("")
	if fallback != nil {
		id = fallback.ID()
	}
	if ns, err := shard.GetNamespaceRegistry().GetNamespaceByID(id); err == nil && ns != nil {
		return ns
	}
	return fallback
}

// FailDispatchRetryAfter returns the reschedule cap for a held activity task that opted in to fail-fast
// (fail_dispatch_at set): the time left until its fail-dispatch deadline plus a small epsilon, so the
// task is retried right after the deadline and the activity is failed on time instead of one queue
// backoff later (PERF-Q4a). ok is false when no held barrier has a fail-dispatch deadline.
func FailDispatchRetryAfter(held []Pending, now time.Time) (time.Duration, bool) {
	var best time.Time
	for _, p := range held {
		if at := p.Barrier.GetFailDispatchAt(); at != nil && (best.IsZero() || at.AsTime().Before(best)) {
			best = at.AsTime()
		}
	}
	if best.IsZero() {
		return 0, false
	}
	return max(best.Sub(now), 0) + failDispatchEpsilon, true
}

const failDispatchEpsilon = 50 * time.Millisecond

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
//
// RT-2: an entry is added when the gate holds a consumer and removed when the gate releases it. A held
// task can also leave the queue WITHOUT passing the gate again: its run closed (timeout, terminate,
// cancel) and the executor drops it before the gate runs, a stale reference, a failover (the task is
// processed by the standby executor), a deleted run. Those exits untrack explicitly (UntrackHeld, called
// from the executors' common exit). As a safety net, an entry not refreshed for heldEntryTTL is swept
// (a held consumer re-enters the gate at least every taskRescheduleMaxInterval = 3m) and counted in
// sync_replication_held_swept, which should stay 0.
const (
	heldEntryTTL      = 10 * time.Minute
	heldSweepInterval = 30 * time.Second
	maxHeldEntries    = 1_000_000
)

var heldConsumers = struct {
	sync.Mutex
	runs      map[string]map[string]time.Time // cluster|ns|run -> barrier key -> last seen held
	n         int
	lastSweep time.Time
	now       func() time.Time
}{runs: make(map[string]map[string]time.Time), now: time.Now}

func heldRunKey(cluster string, key definition.WorkflowKey) string {
	return cluster + "|" + key.NamespaceID + "|" + key.RunID
}

func trackHeld(shard historyi.ShardContext, key definition.WorkflowKey, purpose string, held bool) {
	n, swept := trackHeldKey(heldRunKey(shard.GetClusterMetadata().GetCurrentClusterName(), key), purpose, held)
	recordHeld(shard, n, swept)
}

func recordHeld(shard historyi.ShardContext, n, swept int) {
	if swept > 0 {
		metrics.SyncReplicationHeldSwept.With(shard.GetMetricsHandler()).Record(int64(swept))
	}
	metrics.SyncReplicationHeldConsumers.With(shard.GetMetricsHandler()).Record(float64(n))
	metrics.SyncReplicationConfirmedCacheSize.With(shard.GetMetricsHandler()).Record(float64(cache.size()))
}

// sweepLocked removes entries not refreshed for heldEntryTTL; it returns how many it removed.
func sweepLocked(now time.Time) int {
	if now.Sub(heldConsumers.lastSweep) < heldSweepInterval {
		return 0
	}
	heldConsumers.lastSweep = now
	swept := 0
	for rk, purposes := range heldConsumers.runs {
		for p, seen := range purposes {
			if now.Sub(seen) > heldEntryTTL {
				delete(purposes, p)
				swept++
			}
		}
		if len(purposes) == 0 {
			delete(heldConsumers.runs, rk)
		}
	}
	heldConsumers.n -= swept
	return swept
}

func trackHeldKey(runKey, purpose string, held bool) (n int, swept int) {
	heldConsumers.Lock()
	defer heldConsumers.Unlock()
	now := heldConsumers.now()
	swept = sweepLocked(now)
	purposes := heldConsumers.runs[runKey]
	if held {
		if _, ok := purposes[purpose]; ok {
			purposes[purpose] = now
		} else if heldConsumers.n < maxHeldEntries {
			if purposes == nil {
				purposes = make(map[string]time.Time)
				heldConsumers.runs[runKey] = purposes
			}
			purposes[purpose] = now
			heldConsumers.n++
		}
	} else if _, ok := purposes[purpose]; ok {
		delete(purposes, purpose)
		heldConsumers.n--
		if len(purposes) == 0 {
			delete(heldConsumers.runs, runKey)
		}
	}
	return heldConsumers.n, swept
}

func untrackHeldKeys(runKey string, match func(purpose string) bool) (n int, removed int) {
	heldConsumers.Lock()
	defer heldConsumers.Unlock()
	purposes := heldConsumers.runs[runKey]
	for p := range purposes {
		if match(p) {
			delete(purposes, p)
			removed++
		}
	}
	if purposes != nil && len(purposes) == 0 {
		delete(heldConsumers.runs, runKey)
	}
	heldConsumers.n -= removed
	return heldConsumers.n, removed
}

// UntrackHeld removes the held entries of a run whose barrier key matches: called when a task that
// consumes those barriers leaves the queue on any path other than "still held" (RT-2).
func UntrackHeld(shard historyi.ShardContext, key definition.WorkflowKey, match func(purpose string) bool) {
	n, removed := untrackHeldKeys(heldRunKey(shard.GetClusterMetadata().GetCurrentClusterName(), key), match)
	if removed > 0 {
		recordHeld(shard, n, 0)
	}
}

// Consumers of barrier keys, by task kind (for UntrackHeld).

// IsWorkflowTaskConsumerKey: barriers whose held consumer is the run's next workflow task.
func IsWorkflowTaskConsumerKey(k string) bool {
	switch commonsr.KeyKind(k) {
	case "start", "act-complete", "child-complete", "signal", "signal-complete", "cancel-complete", "update":
		return true
	}
	return false
}

// IsKey matches exactly one barrier key.
func IsKey(want string) func(string) bool { return func(k string) bool { return k == want } }

// AnyKey matches every barrier key of the run.
func AnyKey(string) bool { return true }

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
