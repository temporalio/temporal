package syncreplication

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/transitionhistory"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// StartPlan is the pre-commit decision for a sync start.
type StartPlan struct {
	// Enabled is false when the request does not get sync replication at all (no header, feature
	// off, namespace not replicated); the start proceeds normally and no status is reported.
	Enabled bool
	// Spec is the start barrier to record; nil when the start proceeds untagged (degraded + ASYNC).
	Spec *Spec
	// AsyncDegraded: started without a barrier because the passive is degraded (ASYNC).
	AsyncDegraded bool
	Options       commonsr.Options
	Timeout       time.Duration
	// RequestID of the start request (selfCheck: a deduped start must still find it recorded).
	RequestID string
}

// Enabled reports whether sync replication applies to the namespace at all.
func Enabled(shard historyi.ShardContext, nsEntry *namespace.Namespace) bool {
	nsName := nsEntry.Name().String()
	return shard.GetConfig().EnableSyncReplication(nsName) &&
		shard.GetConfig().EnableTransitionHistory(nsName) &&
		nsEntry.ReplicationPolicy() == namespace.ReplicationPolicyMultiCluster
}

// PlanStart decides, before commit, how a start request is replicated. Request-id dedupe runs
// BEFORE the degraded check (G14): a retry of a request whose run exists is never rejected.
func PlanStart(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	opts commonsr.Options,
	workflowID, requestID string,
) (StartPlan, error) {
	if !Enabled(shard, nsEntry) {
		return StartPlan{}, nil
	}
	nsName := nsEntry.Name().String()
	plan := StartPlan{
		RequestID: requestID,
		Enabled:   true,
		Options:   opts,
		Timeout:   opts.Timeout(shard.GetConfig().SyncReplicationDefaultTimeout(nsName)),
	}
	spec := Spec{
		OnUnavailable: opts.OnUnavailableEnum(),
		Timeout:       plan.Timeout,
		OriginCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
	}
	if shard.GetConfig().SyncReplicationPassiveHealthy(nsName) {
		plan.Spec = &spec
		return plan, nil
	}
	dedupe, err := requestIDOnCurrentRun(ctx, wcc, nsEntry.ID().String(), workflowID, requestID)
	if err != nil {
		return StartPlan{}, err
	}
	planKey := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, "")
	if dedupe {
		// Let Invoke dedupe; FinishStart re-runs the barrier of the existing run.
		logDecision(shard.GetLogger(), decision{event: "start.plan", key: planKey, purpose: KeyStart,
			result: "dedupe_before_degraded", detail: "request id has a run; passive degraded"})
		plan.Spec = &spec
		return plan, nil
	}
	if spec.OnUnavailable == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
		metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsName))
		logDecision(shard.GetLogger(), decision{event: "start.outcome", key: planKey, purpose: KeyStart,
			result: "rejected", detail: "passive degraded; OnUnavailable=FAIL; not committed"})
		return StartPlan{}, commonsr.NewUnavailableError("passive replica is degraded; the workflow was not started")
	}
	logDecision(shard.GetLogger(), decision{event: "start.plan", key: planKey, purpose: KeyStart,
		result: "async_degraded", detail: "passive degraded; OnUnavailable=ASYNC; committed without a barrier"})
	plan.AsyncDegraded = true
	return plan, nil
}

func requestIDOnCurrentRun(ctx context.Context, wcc api.WorkflowConsistencyChecker, nsID, workflowID, requestID string) (bool, error) {
	if requestID == "" {
		return false, nil
	}
	runID, err := currentRunID(ctx, wcc, nsID, workflowID)
	if err != nil || runID == "" {
		return false, err
	}
	lease, err := wcc.GetWorkflowLease(ctx, nil, definition.NewWorkflowKey(nsID, workflowID, runID), locks.PriorityHigh)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return false, nil
		}
		return false, err
	}
	defer lease.GetReleaseFn()(nil)
	_, ok := lease.GetMutableState().GetExecutionState().GetRequestIds()[requestID]
	return ok, nil
}

// FinishStart runs after the start committed (or deduped) and the workflow lock is released.
// It waits for the passive to confirm the run's start transition, up to the barrier deadline.
func FinishStart(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	plan StartPlan,
	workflowID, runID string,
	deduped bool,
) (enumsspb.SyncReplicationStatus, error) {
	started := time.Now()
	var confirmedVT *persistencespb.VersionedTransition
	status, err := finishStart(ctx, shard, wcc, nsEntry, plan, workflowID, runID, deduped, &confirmedVT)
	// activeOnlyConfirm: re-check right before replying.
	status, err = GuardConfirmation(status, err, ActiveHere(shard, nsEntry.ID().String(), workflowID))
	// selfCheck: the responder's OK alone is not enough; this cluster's OWN state must still hold it.
	if err == nil && status == enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED && confirmedVT != nil {
		key := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
		requestID := ""
		if deduped {
			requestID = plan.RequestID
		}
		if reason := SelfCheck(ctx, wcc, key, confirmedVT, true, requestID); reason != "" {
			logDecision(shard.GetLogger(), decision{event: "start.selfcheck", key: key, vt: confirmedVT, purpose: KeyStart,
				result: "unconfirmed", detail: reason})
			status, err = enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
				"sync replication: confirmed by the passive, but this cluster's own state no longer holds it: "+reason)
		}
	}
	if plan.Enabled {
		result := statusLogValue(status, err)
		logDecision(shard.GetLogger(), decision{event: "start.outcome",
			key: definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID), purpose: KeyStart,
			origin: shard.GetClusterMetadata().GetCurrentClusterName(), latency: time.Since(started), result: result,
			detail: fmt.Sprintf("dedupe=%t onUnavailable=%s", deduped, plan.Options.OnUnavailableEnum())})
	}
	if err == nil && status != enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED {
		// Window between "barrier resolved" and "caller told".
		if ferr := fault(ctx, shard.GetClusterMetadata().GetCurrentClusterName(), ActiveBeforeReply, nsEntry.ID().String(),
			definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)); ferr != nil {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, ferr
		}
	}
	return status, err
}

func finishStart(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	plan StartPlan,
	workflowID, runID string,
	deduped bool,
	confirmedVT **persistencespb.VersionedTransition,
) (enumsspb.SyncReplicationStatus, error) {
	nsName := nsEntry.Name().String()
	handler := shard.GetMetricsHandler()
	if plan.AsyncDegraded {
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	key := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
	current := shard.GetClusterMetadata().GetCurrentClusterName()

	b, history, currentVT, err := readStartBarrier(ctx, wcc, key)
	if err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}
	recorded := b != nil
	if b == nil {
		// The request resolved to an existing run that was not started with sync replication (USE_EXISTING
		// or a dedupe). A FAIL-mode request must never succeed with a fallback status: barrier the run's
		// CURRENT state instead (no barrier is recorded, so the run's own consumers are not affected).
		if currentVT == nil {
			return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil // transition history off: nothing to barrier
		}
		b = &persistencespb.ReplicationBarrier{
			VersionedTransition: currentVT,
			Deadline:            timestamppb.New(shard.GetTimeSource().Now().Add(plan.Timeout)),
			OnUnavailable:       plan.Options.OnUnavailableEnum(),
			OriginCluster:       current,
		}
	}
	*confirmedVT = b.GetVersionedTransition()
	verdict := ReleaseVerdict(ReleaseInput{Shard: shard, View: CurrentView(shard, nsEntry), Key: key, Purpose: KeyStart, Barrier: b,
		History: history, Active: ActiveHere(shard, key.NamespaceID, key.WorkflowID), Now: shard.GetTimeSource().Now()})
	if status, done := statusOf(verdict.Reason); done {
		return status, nil
	}
	if OperatorReleaseEnabled(shard, nsName) {
		// Operator escape hatch: the passive is declared lost; release durably as async and say so.
		if recorded {
			if err := OperatorRelease(ctx, shard, nsEntry, key, []string{KeyStart}); err != nil {
				return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
					"operator async release could not be recorded on this cluster; retry with the same request id")
			}
		}
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	if deduped && planted(current, PlantedDedupeSkipsBarrier, key.NamespaceID) {
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil // PLANTED BUG (G4)
	}
	// S1 window: committed on this cluster only, no barrier round trip yet.
	if err := fault(ctx, current, ActiveAfterCommitBeforeEnsure, key.NamespaceID, key); err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}

	// ASYNC barriers release at their stored deadline, so wait at most until then. FAIL barriers never
	// release by time: every attempt (including a dedupe retry long after the original deadline) gets a
	// full barrier of its own timeout.
	deadline := b.GetDeadline().AsTime()
	if b.GetOnUnavailable() != enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		deadline = shard.GetTimeSource().Now().Add(plan.Timeout)
	}
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-50 * time.Millisecond) // leave time to reply
	}
	backoff := 25 * time.Millisecond
	for attempt := 0; ; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 && attempt > 0 {
			break
		}
		// Always make at least one attempt (a dedupe retry must re-run the barrier), bounded by the
		// request's own deadline.
		rpcTimeout := min(max(remaining, 100*time.Millisecond), shard.GetConfig().SyncReplicationEnsureRPCTimeout(nsName))
		result, _ := Ensure(ctx, shard, handler, shard.GetLogger(), EnsureRequest{
			Purpose:        KeyStart,
			Author:         verdict.NeedsMembersExcept,
			Namespace:      CurrentView(shard, nsEntry),
			Key:            key,
			ArchetypeID:    uint32(chasm.WorkflowArchetypeID),
			VT:             b.GetVersionedTransition(),
			CurrentRunID:   runID,
			CurrentCluster: current,
			Timeout:        rpcTimeout,
		})
		if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
			return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil
		}
		if result == enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE {
			break // another run is current on the passive: this run can never be confirmed (G2)
		}
		if !ActiveHere(shard, key.NamespaceID, key.WorkflowID) {
			break // demoted while waiting: fail fast (activeOnlyConfirm)
		}
		sleep := min(backoff, time.Until(deadline))
		if sleep <= 0 {
			break
		}
		select {
		case <-ctx.Done():
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, ctx.Err()
		case <-time.After(sleep):
		}
		backoff = min(backoff*2, 400*time.Millisecond)
	}

	if b.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		// The deadline-based release is durable; if we reply before the barrier's own deadline
		// (client deadline shorter), record the fallback durably first (monotonic release).
		if shard.GetTimeSource().Now().Before(b.GetDeadline().AsTime()) {
			if err := markAsyncReleased(ctx, shard, wcc, key, KeyStart); err != nil {
				return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
			}
		}
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	metrics.SyncReplicationUnconfirmed.With(handler).Record(1, metrics.NamespaceTag(nsName))
	return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
		"the workflow was committed on the active cluster but the passive did not confirm it in time; " +
			"the outcome is unknown: retry with the same request id, or describe the workflow")
}

func statusOf(r ReleaseReason) (enumsspb.SyncReplicationStatus, bool) {
	switch r {
	case ReleasedConfirmed, ReleasedReceiverSide:
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, true
	case ReleasedAsync, ReleasedDeadline:
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, true
	default:
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, false
	}
}

// readStartBarrier returns the run's start barrier (nil if the run was not started with sync
// replication), its transition history, and its current versioned transition.
func readStartBarrier(ctx context.Context, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey) (*persistencespb.ReplicationBarrier, []*persistencespb.VersionedTransition, *persistencespb.VersionedTransition, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		return nil, nil, nil, err
	}
	defer lease.GetReleaseFn()(nil)
	ms := lease.GetMutableState()
	info := ms.GetExecutionInfo()
	history := append([]*persistencespb.VersionedTransition(nil), info.GetTransitionHistory()...)
	currentVT := ms.CurrentVersionedTransition()
	b := info.GetReplicationBarriers()[KeyStart]
	if b == nil {
		return nil, history, currentVT, nil
	}
	return clone(b), history, currentVT, nil
}

func clone(b *persistencespb.ReplicationBarrier) *persistencespb.ReplicationBarrier {
	return &persistencespb.ReplicationBarrier{
		VersionedTransition: b.GetVersionedTransition(),
		Deadline:            b.GetDeadline(),
		OnUnavailable:       b.GetOnUnavailable(),
		AsyncReleased:       b.GetAsyncReleased(),
		OriginCluster:       b.GetOriginCluster(),
		Confirmed:           b.GetConfirmed(),
		ConfirmedClusters:   b.GetConfirmedClusters(),
	}
}

func markAsyncReleased(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey, barrierKey string) error {
	return api.GetAndUpdateWorkflowWithNew(ctx, nil, key, func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		ms := lease.GetMutableState()
		b := ms.GetExecutionInfo().GetReplicationBarriers()[barrierKey]
		if !ms.IsWorkflowExecutionRunning() || b == nil || b.GetAsyncReleased() || b.GetConfirmed() {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		b.AsyncReleased = true
		ms.MarkSyncReplicationStateUpdated() // new transition: the marker replicates (monotonic across failover)
		logDecision(shard.GetLogger(), decision{event: "async_released.write", key: key, vt: b.GetVersionedTransition(),
			purpose: barrierKey, origin: b.GetOriginCluster(), result: "async_released"})
		return &api.UpdateWorkflowAction{}, nil
	}, nil, shard, wcc)
}

func statusLogValue(status enumsspb.SyncReplicationStatus, err error) string {
	switch {
	case err != nil && commonsr.IsUnconfirmedError(err):
		return "unconfirmed"
	case err != nil:
		return "error"
	case status == enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED:
		return "confirmed"
	case status == enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK:
		return "async_fallback"
	default:
		return status.String()
	}
}

// MaskUnconfirmedClose implements G20 for external readers: a replicated run's close is never surfaced
// before the passive confirms it. If resp shows the run closed and its close barrier is unconfirmed,
// it runs the barrier (workflow lock released); for long polls (wait) it keeps trying until the
// caller's deadline. If still unconfirmed, it returns a copy that hides the close (status RUNNING,
// history bounded before the closing batch), so long polls keep waiting and history reads stop
// before the close.
func MaskUnconfirmedClose(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	resp *historyservice.GetMutableStateResponse,
	namespaceID string,
	wait bool,
) *historyservice.GetMutableStateResponse {
	if resp == nil || resp.GetWorkflowStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING ||
		resp.GetWorkflowStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
		return resp
	}
	// Feature off for the namespace (or a namespace that does not exist here): nothing can be held, and
	// the read path must not pay for an extra workflow lock (PERF-OFF). The gate's own kill switch
	// releases every barrier in that case, so this is exactly equivalent.
	if shard == nil || shard.GetConfig().EnableSyncReplication == nil {
		return resp
	}
	if ns, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(namespaceID)); err != nil ||
		!shard.GetConfig().EnableSyncReplication(ns.Name().String()) {
		return resp
	}
	key := definition.NewWorkflowKey(namespaceID, resp.GetExecution().GetWorkflowId(), resp.GetExecution().GetRunId())
	backoff := 50 * time.Millisecond
	respVT := transitionhistory.LastVersionedTransition(resp.GetTransitionHistory())
	rechecked := false
	for {
		held, nsEntry, curVT, err := closeHeld(ctx, shard, wcc, key)
		if err != nil {
			return resp
		}
		// The gate decision must be about the same state as resp: the run may have changed between the
		// read and the check (e.g. an unconfirmed close replaced by the new active's branch, G20). On a
		// mismatch never surface resp's close; the caller re-reads.
		if transitionhistory.Compare(curVT, respVT) != 0 {
			return maskedClose(resp)
		}
		if len(held) == 0 {
			return resp
		}
		if !wait {
			// A plain read never drives the barrier (no remote round trip on the read path): the held
			// close tasks and the waiters do.
			return maskedClose(resp)
		}
		if AwaitReleased(ctx, shard, nsEntry, key, "", held) == nil {
			if rechecked {
				// Confirmed by the passive, yet this cluster's own state still does not hold it (selfCheck).
				return maskedClose(resp)
			}
			rechecked = true
			continue // selfCheck: re-check this cluster's own state (closeHeld) before surfacing the close
		}
		deadline, ok := ctx.Deadline()
		if !wait || !ok || time.Until(deadline) < backoff+100*time.Millisecond {
			break
		}
		select {
		case <-ctx.Done():
			return maskedClose(resp)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
	return maskedClose(resp)
}

func closeHeld(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey) ([]Pending, *namespace.Namespace, *persistencespb.VersionedTransition, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityLow)
	if err != nil {
		return nil, nil, nil, err
	}
	releaseFn := lease.GetReleaseFn()
	defer releaseFn(nil)
	ms := lease.GetMutableState()
	info := ms.GetExecutionInfo()
	pending := CloseBarriers(info)
	curVT := transitionhistory.LastVersionedTransition(info.GetTransitionHistory())
	if len(pending) == 0 {
		return nil, nil, curVT, nil
	}
	return Unreleased(shard, ms.GetNamespaceEntry(), key, info, pending, shard.GetTimeSource().Now()), ms.GetNamespaceEntry(), curVT, nil
}

func maskedClose(resp *historyservice.GetMutableStateResponse) *historyservice.GetMutableStateResponse {
	masked := common.CloneProto(resp)
	masked.WorkflowStatus = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	masked.WorkflowState = enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
	if first := resp.GetLastFirstEventId(); first > 0 && first < resp.GetNextEventId() {
		masked.NextEventId = first // hide the closing batch
	}
	return masked
}

// SelfCheck (TLA selfCheck) re-checks, on THIS (requester) cluster, that its own state still satisfies a
// barrier target before replying CONFIRMED / releasing on an OK: the run exists and is not a zombie,
// (requireCurrent) it is the current run of its workflow id, its lineage still contains vt, and (when
// requestID is set) the request id is still recorded. The responder's OK alone can be satisfied by an
// independent copy, e.g. after this cluster adopted a newer branch / run and lost its own.
// Returns "" when satisfied, else the reason.
func SelfCheck(ctx context.Context, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey,
	vt *persistencespb.VersionedTransition, requireCurrent bool, requestID string) string {
	run, err := readRun(ctx, wcc, key)
	switch {
	case err != nil:
		return "reading the run: " + err.Error()
	case !run.exists:
		return "the run no longer exists here"
	case run.zombie:
		return "the run is a zombie here"
	case !HasTransition(run.history, vt):
		return "this cluster's lineage of the run no longer contains " + FormatVT(vt)
	}
	if requireCurrent {
		cur, err := currentRunID(ctx, wcc, key.NamespaceID, key.WorkflowID)
		if err != nil {
			return "reading the current run: " + err.Error()
		}
		if cur != key.RunID {
			return "the run is no longer current here (current " + cur + ")"
		}
	}
	if requestID != "" {
		if ok, err := requestIDRecorded(ctx, wcc, key, requestID); err != nil || !ok {
			return "the request id is no longer recorded on the run"
		}
	}
	return ""
}

func requestIDRecorded(ctx context.Context, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey, requestID string) (bool, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		return false, err
	}
	releaseFn := lease.GetReleaseFn()
	defer releaseFn(nil)
	st := lease.GetMutableState().GetExecutionState()
	_, ok := st.GetRequestIds()[requestID]
	return ok || st.GetCreateRequestId() == requestID, nil
}
