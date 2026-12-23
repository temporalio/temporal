package syncreplication

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Operator escape hatch: history.syncReplicationReleaseHeldAsAsync (namespace bool, default false).
//
// For a namespace whose passive is permanently lost while barriers are in FAIL mode, an operator turns
// the switch on and every held barrier of the namespace is released DURABLY as async: the active writes
// the barrier's async_released marker in the run's mutable state (it replicates with the run), so the
// release is monotonic — switching the operator flag off again never re-holds a released barrier.
// Works for running and closed runs (G20 close barriers). Only the active cluster writes the marker.

// DurableReleaser writes async_released on the named barriers of one run (inside one transaction on
// the active). It returns the keys it actually changed. Registered per shard by the history engine.
type DurableReleaser func(ctx context.Context, key definition.WorkflowKey, barrierKeys []string) ([]string, error)

var durableReleasers sync.Map // historyi.ShardContext -> DurableReleaser

// RegisterDurableReleaser registers fn for shard (one per history engine).
func RegisterDurableReleaser(shard historyi.ShardContext, fn DurableReleaser) {
	durableReleasers.Store(shard, fn)
}

// UnregisterDurableReleaser removes shard's releaser.
func UnregisterDurableReleaser(shard historyi.ShardContext) {
	durableReleasers.Delete(shard)
}

// OperatorReleaseEnabled reports whether the operator switch is on for nsName.
func OperatorReleaseEnabled(shard historyi.ShardContext, nsName string) bool {
	f := shard.GetConfig().SyncReplicationReleaseHeldAsAsync
	return f != nil && f(nsName)
}

// MarkBarriersAsyncReleased sets async_released on every named barrier of ms that is neither
// confirmed nor already released. Monotonic (it never clears the marker). Returns the changed keys.
func MarkBarriersAsyncReleased(ms historyi.MutableState, barrierKeys []string) []string {
	var changed []string
	barriers := ms.GetExecutionInfo().GetReplicationBarriers()
	for _, k := range barrierKeys {
		b := barriers[k]
		if b == nil || b.GetAsyncReleased() || b.GetConfirmed() {
			continue
		}
		b.AsyncReleased = true
		changed = append(changed, k)
	}
	if len(changed) > 0 {
		ms.MarkSyncReplicationStateUpdated() // a real transition: replicates, receivers see the marker
	}
	return changed
}

// OperatorRelease applies the operator switch to held barriers of one run: on the active it durably
// writes async_released and returns nil (the caller's consumers are released); otherwise
// consts.ErrTaskRetry (the marker arrives by replication and releases them receiver-side).
func OperatorRelease(
	ctx context.Context,
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	key definition.WorkflowKey,
	barrierKeys []string,
) error {
	if len(barrierKeys) == 0 {
		return nil
	}
	if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
		return consts.ErrTaskRetry
	}
	v, ok := durableReleasers.Load(shard)
	if !ok {
		return consts.ErrTaskRetry
	}
	keys := slices.Clone(barrierKeys)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	changed, err := v.(DurableReleaser)(ctx, key, keys)
	if err != nil {
		logDecision(shard.GetLogger(), decision{event: "operator.async_release", key: key, purpose: keys[0], result: "error",
			detail: err.Error()})
		return consts.ErrTaskRetry
	}
	nsName := nsEntry.Name().String()
	for _, k := range changed {
		metrics.SyncReplicationOperatorAsyncRelease.With(shard.GetMetricsHandler()).Record(1,
			metrics.NamespaceTag(nsName), metrics.StringTag("barrier", KeyKind(k)))
		logDecision(shard.GetLogger(), decision{event: "operator.async_release", key: key, purpose: k,
			origin: shard.GetClusterMetadata().GetCurrentClusterName(), result: "async_released",
			detail: fmt.Sprintf("history.syncReplicationReleaseHeldAsAsync=true for namespace %s", nsName)})
		trackHeld(shard, key, k, false)
	}
	if len(changed) > 0 {
		// Other held tasks of the namespace are released by the same switch: reschedule them now.
		rescheduler.noteHeld(key.NamespaceID)
		rescheduler.confirmed(key.NamespaceID)
	}
	return nil
}

func pendingKeys(held []Pending) []string {
	out := make([]string, 0, len(held))
	for _, p := range held {
		out = append(out, p.Key)
	}
	return out
}
