package syncreplication

import (
	"context"
	"sync"

	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
)

// Failpoints of the sync replication protocol. All are scoped by namespace ID (and shard ID where
// the call site knows it). Protocol points are fault keys (error / Block / Pause / Call); planted
// bugs are ExactOnly switches, so no wildcard chaos rule can ever turn one on.
var (
	// PassiveEnsure wraps the passive's EnsureReplicated handler. Before() simulates a down passive;
	// After() simulates a lost acknowledgement (the passive handled it, the requester never learns).
	PassiveEnsure = failpoint.NewWrapper("syncrepl.passive.ensure", "the passive side of a sync replication barrier (EnsureReplicated)")
	// PassiveBetweenPullAndApply fires on the passive after the pull returned and before it is applied.
	// Argument: the workflow key of the run being applied (definition.WorkflowKey).
	PassiveBetweenPullAndApply = failpoint.NewFaultKey("syncrepl.passive.betweenPullAndApply",
		"Fires on the passive after a barrier pull returned the source's state and before it is applied.")
	// ActiveAfterCommitBeforeEnsure fires in a sync start after the commit (locks released) and before
	// the first barrier round trip: the S1 window (committed on the active only).
	ActiveAfterCommitBeforeEnsure = failpoint.NewFaultKey("syncrepl.active.afterCommitBeforeEnsure",
		"Fires after a sync start committed and before its first barrier round trip.")
	// ActiveAfterOKBeforeCache fires on the active after the passive answered OK and before the
	// confirmation is recorded in memory.
	ActiveAfterOKBeforeCache = failpoint.NewFaultKey("syncrepl.active.afterOKBeforeCache",
		"Fires after the passive confirmed a transition and before the active records the confirmation.")
	// ActiveBeforeReply fires in a sync start after the barrier resolved and before the reply.
	ActiveBeforeReply = failpoint.NewFaultKey("syncrepl.active.beforeReply",
		"Fires after a sync start's barrier resolved and before the response is returned.")
	// GateBeforeDispatch fires in the active task executors when a task that carries replication
	// barriers passed the gate, right before it is dispatched to Matching.
	GateBeforeDispatch = failpoint.NewFaultKey("syncrepl.gate.beforeDispatch",
		"Fires when a task held by sync replication barriers passed the gate, before dispatch.")
	// WFTBetweenPreGateAndRecord fires in RecordWorkflowTaskStarted between the out-of-lock barrier
	// run and the in-transaction re-check (check-then-act window).
	WFTBetweenPreGateAndRecord = failpoint.NewFaultKey("syncrepl.wft.betweenPreGateAndRecord",
		"Fires in RecordWorkflowTaskStarted after the barrier confirmed out of lock and before the transaction re-checks it.")

	// SignalAdmitted fires when a replicated signal that waited in the pauseAdmit FIFO is admitted, while it still
	// holds the head of the queue (before its transaction). Blocking it keeps the queue non-empty after the pause
	// lifted, to test that new arrivals cannot overtake the queue (fifoAdmit requirement 2).
	SignalAdmitted = failpoint.NewFaultKey("syncrepl.signal.admitted",
		"Fires when a paused replicated signal is admitted from the head of its workflow's FIFO, before its transaction.")

	// WFTForceHeld makes RecordWorkflowTaskStarted treat the workflow task as held (for runs that carry
	// workflow-task barriers), e.g. to hold a SPECULATIVE workflow task, which no real barrier can.
	WFTForceHeld = failpoint.NewSwitch("syncrepl.wft.forceHeld",
		"RecordWorkflowTaskStarted reports the workflow task as held by a sync replication barrier.")

	// Planted bugs (negative controls). Each disables one design rule; an oracle must catch it.
	PlantedSkipZombieCheck = failpoint.NewSwitch("syncrepl.planted.skipZombieCheck",
		"PLANTED BUG (G2): the passive answers OK for a run that is a zombie or not current.", failpoint.ExactOnly)
	PlantedDeleteOnNotFound = failpoint.NewSwitch("syncrepl.planted.deleteOnNotFound",
		"PLANTED BUG (G1): the passive deletes its copy when the source returns NotFound.", failpoint.ExactOnly)
	PlantedPullWhenActive = failpoint.NewSwitch("syncrepl.planted.pullWhenActive",
		"PLANTED BUG (G5): a cluster active for the namespace still pulls from the requester.", failpoint.ExactOnly)
	PlantedSkipRequesterActiveCheck = failpoint.NewSwitch("syncrepl.planted.skipRequesterActiveCheck",
		"PLANTED BUG (requesterActiveCheck): the passive serves a barrier for a requester it does not consider active.", failpoint.ExactOnly)
	PlantedDedupeSkipsBarrier = failpoint.NewSwitch("syncrepl.planted.dedupeSkipsBarrier",
		"PLANTED BUG (G4): a deduped sync start reports CONFIRMED without re-running the barrier.", failpoint.ExactOnly)
	PlantedGateAlwaysRelease = failpoint.NewSwitch("syncrepl.planted.gateAlwaysRelease",
		"PLANTED BUG (core hold): barriers never hold their consumers.", failpoint.ExactOnly)
	PlantedNarrowPull = failpoint.NewSwitch("syncrepl.planted.narrowPull",
		"PLANTED BUG (G15): the passive pulls only the requested run, not its own current run first.", failpoint.ExactOnly)
	PlantedSkipTagReapplyTerm = failpoint.NewSwitch("syncrepl.planted.skipTagReapplyTerm",
		"PLANTED BUG (tagReapplyTerm, IC-G1): a reapplied user terminate/cancel/options change is not tagged.", failpoint.ExactOnly)
)

// registries holds one failpoint registry per cluster name: in-process multi-cluster tests run
// several clusters in one process; a live node runs one. Nil (absent) unless failpoints are enabled.
var registries sync.Map

// SetFailpointRegistry is called once per history service with its cluster name.
func SetFailpointRegistry(cluster string, registry *failpoint.Registry) {
	if registry == nil {
		registries.Delete(cluster)
		return
	}
	registries.Store(cluster, registry)
}

// FailpointRegistry returns the registry of cluster, or nil.
func FailpointRegistry(cluster string) *failpoint.Registry {
	if r, ok := registries.Load(cluster); ok {
		return r.(*failpoint.Registry)
	}
	return nil
}

func registryOf(current string) *failpoint.Registry { return FailpointRegistry(current) }

func nsScope(namespaceID string) failpoint.ScopeValue {
	return failpointscope.NamespaceID.Is(namespaceID)
}

// fault fires a fault key for a namespace on cluster; nil when failpoints are off.
func fault(ctx context.Context, cluster string, key failpoint.FaultKey, namespaceID string, arg any) error {
	r := registryOf(cluster)
	if r == nil {
		return nil
	}
	return key.FailWith(ctx, r, arg, nsScope(namespaceID))
}

// planted reports whether a planted-bug switch is on for a namespace on cluster.
func planted(cluster string, key failpoint.Switch, namespaceID string) bool {
	r := registryOf(cluster)
	if r == nil {
		return false
	}
	return key.Trip(r, nsScope(namespaceID))
}

// GateBeforeDispatchFault is called by the task executors for tasks that carry barriers.
func GateBeforeDispatchFault(ctx context.Context, cluster, namespaceID string, key any) error {
	return fault(ctx, cluster, GateBeforeDispatch, namespaceID, key)
}

// WFTBetweenPreGateAndRecordFault is called by RecordWorkflowTaskStarted.
func WFTBetweenPreGateAndRecordFault(ctx context.Context, cluster, namespaceID string, key any) error {
	return fault(ctx, cluster, WFTBetweenPreGateAndRecord, namespaceID, key)
}

// WrapPassiveEnsure runs the passive handler inside the PassiveEnsure wrapper.
func WrapPassiveEnsure[T any](ctx context.Context, cluster, namespaceID string, request any, call func() (T, error)) (T, error) {
	r := registryOf(cluster)
	if r == nil {
		return call()
	}
	return PassiveEnsure.Wrap(ctx, r, request, call, nsScope(namespaceID))
}
