package syncreplication

import (
	"context"
	"sync"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Durable confirmation marks (SRV-5-R) and the liveness re-mark hint (TLA L_cmark_reconfig_3c).
//
// confirmed_clusters on a barrier is the active's durable statement "every member of my current
// replica set has this transition". Non-active members release their LOCAL readers (close visibility)
// only on it (ReleaseVerdict). When a member is added, an existing mark no longer covers the set, so a
// blocked non-active reader sends the active a re-mark HINT (EnsureReplicated with remark=true). The
// hint never decides anything:
//   - the active runs its own full ReleaseVerdict / barrier against the members missing from ITS OWN
//     view (members never come from the hint), then rewrites confirmed_clusters;
//   - the reply is never OK (UNSPECIFIED + a message): a hint can't be mistaken for a confirmation;
//   - the reader keeps holding and keeps retrying (its queue task's backoff, non-counting) for as long
//     as it is blocked, re-resolving the active from its CURRENT view each time (NOT_ACTIVE / a stale
//     target is never "done");
//   - the mark write is an untagged, ungated transaction, allowed on closed runs.
// Safety precondition (SRV-7): a reader whose view is stale may release against the old member set;
// that is safe only because a newly added member never becomes active (failover target) before every
// history host has refreshed its namespace view and the member has caught up.

// WriteDurableMark writes confirmed_clusters for the named barriers of a run, on the ACTIVE, in its
// own transaction (closed runs included), when the full verdict says CONFIRMED. Returns the barrier
// keys it changed.
func WriteDurableMark(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker,
	key definition.WorkflowKey, barrierKeys []string) ([]string, error) {
	var changed []string
	err := api.GetAndUpdateWorkflowWithNew(ctx, nil, key, func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		ms := lease.GetMutableState()
		info := ms.GetExecutionInfo()
		view := CurrentView(shard, ms.GetNamespaceEntry())
		for _, k := range barrierKeys {
			b := info.GetReplicationBarriers()[k]
			if b == nil || b.GetAsyncReleased() {
				continue
			}
			if RecordDurableConfirmation(shard, view, key, k, b, info.GetTransitionHistory()) {
				changed = append(changed, k)
			}
		}
		if len(changed) == 0 {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		// An in-place barrier change must be a real transition, or it never replicates (008d419036).
		// The transition is untagged (a closed run's transaction tags nothing) and never gated.
		ms.MarkSyncReplicationStateUpdated()
		return &api.UpdateWorkflowAction{}, nil
	}, nil, shard, wcc)
	if len(changed) > 0 {
		metrics.SyncReplicationDurableMarkWritten.With(shard.GetMetricsHandler()).Record(int64(len(changed)))
	}
	return changed, err
}

// NeedsDurableMark reports whether a released barrier's durable mark does not cover the current
// replica set (the active should write or extend it).
func NeedsDurableMark(view *namespace.Namespace, workflowID string, b *persistencespb.ReplicationBarrier) bool {
	if b == nil || b.GetAsyncReleased() || view == nil {
		return false
	}
	for _, m := range view.ClusterNames(workflowID) {
		found := false
		for _, c := range b.GetConfirmedClusters() {
			if c == m {
				found = true
				break
			}
		}
		if !found {
			return true
		}
	}
	return false
}

// HandleRemark runs on the cluster that received a remark hint. Only the active acts: it re-runs its
// own barrier for every barrier of the run at the hinted transition, against the members missing from
// its OWN view, then rewrites the durable mark. The reply is never OK.
func HandleRemark(
	ctx context.Context,
	req *historyservice.EnsureReplicatedRequest,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
) (*historyservice.EnsureReplicatedResponse, error) {
	reply := func(msg string) *historyservice.EnsureReplicatedResponse {
		return &historyservice.EnsureReplicatedResponse{Result: enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED, Message: "remark: " + msg}
	}
	key := definition.NewWorkflowKey(req.GetNamespaceId(), req.GetExecution().GetWorkflowId(), req.GetExecution().GetRunId())
	if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		return &historyservice.EnsureReplicatedResponse{Result: enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, Message: "remark: not active here"}, nil
	}
	nsEntry, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(key.NamespaceID))
	if err != nil {
		return reply("namespace: " + err.Error()), nil
	}
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityLow)
	if err != nil {
		return reply("loading the run: " + err.Error()), nil
	}
	info := lease.GetMutableState().GetExecutionInfo()
	var pending []Pending
	for k, b := range info.GetReplicationBarriers() {
		if transitionhistory.Compare(b.GetVersionedTransition(), req.GetVersionedTransition()) == 0 {
			pending = append(pending, Pending{Key: k, Barrier: b})
		}
	}
	if len(pending) == 0 {
		lease.GetReleaseFn()(nil)
		return reply("no barrier at that transition"), nil
	}
	held := Unreleased(shard, nsEntry, key, info, pending, shard.GetTimeSource().Now())
	lease.GetReleaseFn()(nil)
	if len(held) > 0 {
		// Asks only the members missing from THIS cluster's view; never pulls (that is the receiver's job).
		if err := AwaitReleased(ctx, shard, nsEntry, key, "", held); err != nil {
			return reply("members not confirmed yet"), nil
		}
	}
	changed, err := WriteDurableMark(ctx, shard, wcc, key, pendingKeys(pending))
	if err != nil {
		return reply("writing the mark: " + err.Error()), nil
	}
	if len(changed) == 0 {
		return reply("mark already covers this cluster's replica set"), nil
	}
	return reply("mark written"), nil
}

// remarkLimiter rate-limits hints per (reader cluster, run, VT): at most one per remarkInterval. A
// dropped hint is harmless: the blocked reader's task retries and hints again.
var remarkLimiter = struct {
	sync.Mutex
	last map[string]time.Time
}{last: make(map[string]time.Time)}

const remarkInterval = time.Second

func allowRemark(k string, now time.Time) bool {
	remarkLimiter.Lock()
	defer remarkLimiter.Unlock()
	if t, ok := remarkLimiter.last[k]; ok && now.Sub(t) < remarkInterval {
		return false
	}
	if len(remarkLimiter.last) > 100_000 {
		remarkLimiter.last = make(map[string]time.Time)
	}
	remarkLimiter.last[k] = now
	return true
}

// sendRemarkHints is called by a NON-active cluster whose held consumers (local readers) wait for the
// active's durable mark. It sends one hint per barrier transition to the active of its CURRENT view and
// ignores the answer (the caller keeps holding and retries).
func sendRemarkHints(ctx context.Context, shard historyi.ShardContext, view *namespace.Namespace, key definition.WorkflowKey, held []Pending) {
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	active := view.ActiveClusterName(namespace.RoutingKey{ID: key.WorkflowID})
	if active == "" || active == current {
		return
	}
	client, err := shard.GetRemoteAdminClient(active)
	if err != nil {
		return
	}
	for _, p := range held {
		vt := p.Barrier.GetVersionedTransition()
		if !allowRemark(current+"|"+key.RunID+"|"+FormatVT(vt), time.Now()) {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, shard.GetConfig().SyncReplicationEnsureRPCTimeout(view.Name().String()))
		resp, err := client.EnsureReplicated(rctx, &adminservice.EnsureReplicatedRequest{
			NamespaceId:         key.NamespaceID,
			Execution:           executionOf(key),
			ArchetypeId:         uint32(chasm.WorkflowArchetypeID),
			VersionedTransition: vt,
			RequesterCluster:    current,
			Remark:              true,
		})
		cancel()
		metrics.SyncReplicationRemarkHints.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(view.Name().String()))
		result, detail := "error", ""
		if err == nil {
			result, detail = resp.GetResult().String(), resp.GetMessage()
		} else {
			detail = err.Error()
		}
		logDecision(shard.GetLogger(), decision{event: "passive.remark_hint", key: key, vt: vt, purpose: p.Key,
			origin: active, result: result, detail: detail})
	}
}
