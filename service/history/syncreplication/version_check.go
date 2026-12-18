package syncreplication

import (
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// DispatchVersionOK is the TLA+ "dispatchVersionCheck" rule for effects released by a gate that are
// NOT themselves a version-checked write on the run (e.g. starting a child, notifying a parent,
// terminating/canceling children by parent close policy): this cluster may fire the effect only if
// its own namespace view says it is active for the workflow AND its namespace failover version is at
// least the run's last write version.
//
// Why: after a forced failover A→B, a stale ex-active A (namespace view not refreshed yet) still runs
// its active executors. It receives B's tagged transitions through the stream, and the gate's
// receiving-side release (origin ≠ me && I have the VT) would let it act on them. Activities are safe
// only because RecordActivityTaskStarted is a version-checked write that fails on A; these effects
// need the explicit check.
func DispatchVersionOK(ns *namespace.Namespace, currentCluster, workflowID string, lastWriteVersion int64) bool {
	if ns == nil || !ns.IsGlobalNamespace() {
		return true
	}
	if ns.ActiveClusterName(namespace.RoutingKey{ID: workflowID}) != currentCluster {
		return false
	}
	return ns.FailoverVersion(workflowID) >= lastWriteVersion
}

// CheckDispatchVersion applies DispatchVersionOK with the shard's CURRENT namespace view (not the
// entry cached on the mutable state). It returns consts.ErrTaskRetry (an expected, non-counting
// retry; once the view refreshes the task is executed by the standby executor) when the effect must
// not fire here. purpose is the barrier key the effect belongs to (for the decision log).
func CheckDispatchVersion(shard historyi.ShardContext, key definition.WorkflowKey, lastWriteVersion int64, purpose string) error {
	ns, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(key.NamespaceID))
	if err != nil {
		return err
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	if DispatchVersionOK(ns, current, key.WorkflowID, lastWriteVersion) {
		return nil
	}
	metrics.SyncReplicationGateHeld.With(shard.GetMetricsHandler()).Record(1,
		metrics.NamespaceTag(ns.Name().String()), metrics.StringTag("barrier", "version-check"))
	logDecision(shard.GetLogger(), decision{event: "gate.held", key: key, purpose: purpose, result: "stale_version",
		detail: "dispatchVersionCheck: this cluster is not active at the run's last write version; effect not fired"})
	return consts.ErrTaskRetry
}
