package syncreplication

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/grpc/metadata"
)

// Replicated client writes on APIs without a request Header (surface-client, decisions SURF-C-*).
//
// The write is committed exactly as today. Inside the same transaction (api.TransactionHook, run by
// api.UpdateWorkflowWithNew) the call tags the transition it commits:
//   - ClientWriteInput: the run's merged KeySignal barrier, which holds the next workflow task, so the
//     workflow consumes the input (cancel request, activity result, options change) only once it is
//     on both clusters — the same rule as a replicated signal (SIG-2);
//   - ClientWriteClose: the run's close barrier (G20), so every consumer of the close (parent
//     notification, parent close policy, close visibility, callbacks, result waiters) is held.
// After the workflow lock is released the handler waits for the passive to confirm (FinishSignal).
// An idempotent retry (the action decided Noop) re-runs the barrier against the run's current state.

// ClientWriteKind selects the barrier a replicated client write records.
type ClientWriteKind int

const (
	// ClientWriteInput tags the run's merged signal barrier (holds the next workflow task).
	ClientWriteInput ClientWriteKind = iota
	// ClientWriteClose tags the run's close barrier (the write closes the run).
	ClientWriteClose
)

// ClientOpsEnabled reports whether replicated client writes apply to the namespace.
func ClientOpsEnabled(shard historyi.ShardContext, nsEntry *namespace.Namespace) bool {
	return Enabled(shard, nsEntry) && shard.GetConfig().EnableSyncReplicationClientOps(nsEntry.Name().String())
}

// OptionsFromIncoming decodes the replication options of a client write from the incoming gRPC
// metadata (commonsr.RequestHeaderName, propagated by the frontend). ok=false: not requested.
func OptionsFromIncoming(ctx context.Context) (commonsr.Options, bool, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get(commonsr.RequestHeaderName)
	if len(vals) == 0 || vals[0] == "" {
		return commonsr.Options{}, false, nil
	}
	opts, ok, err := commonsr.FromHeader(commonsr.HeaderFromJSON([]byte(vals[0])))
	if err != nil {
		return commonsr.Options{}, false, serviceerror.NewInvalidArgument(err.Error())
	}
	return opts, ok, nil
}

// BeforeCommit implements api.TransactionHook: tag the transition this transaction commits.
func (c *SignalCall) BeforeCommit(ms historyi.MutableState) {
	now := time.Now()
	if c.clock != nil {
		now = c.clock()
	}
	c.Tag(ms, now)
}

// OnNoop implements api.TransactionHook: an idempotent retry re-runs the barrier on current state.
func (c *SignalCall) OnNoop(ms historyi.MutableState) {
	c.OnDedupe(ms)
}

var _ api.TransactionHook = (*SignalCall)(nil)

// PlanClientWrite decides, before commit, how a client write is replicated. It returns a nil call
// when the request does not ask for replication or the feature is off for the namespace; the caller
// then runs the API as today. alreadyApplied (optional) reports whether the run already reflects the
// write, so a retry is deduplicated BEFORE the degraded check (G14): it re-runs the barrier instead
// of being rejected.
func PlanClientWrite(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	purpose string,
	kind ClientWriteKind,
	workflowID, runID string,
	alreadyApplied func(historyi.MutableState) bool,
) (*SignalCall, error) {
	opts, isSync, err := OptionsFromIncoming(ctx)
	if err != nil || !isSync {
		return nil, err
	}
	if !ClientOpsEnabled(shard, nsEntry) {
		return nil, RejectNotEnabled(shard, nsEntry, opts, purpose)
	}
	nsName := nsEntry.Name().String()
	call := &SignalCall{
		Options: opts,
		Timeout: opts.Timeout(shard.GetConfig().SyncReplicationDefaultTimeout(nsName)),
		Policy:  SignalInFlightWait,
		Purpose: purpose,
		Kind:    kind,
		clock:   shard.GetTimeSource().Now,
	}
	spec := Spec{
		OnUnavailable: opts.OnUnavailableEnum(),
		Timeout:       call.Timeout,
		OriginCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
	}
	if shard.GetConfig().SyncReplicationPassiveHealthy(nsName) {
		call.Spec = &spec
		return call, nil
	}
	planKey := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
	if alreadyApplied != nil {
		applied, err := runMatches(ctx, wcc, nsEntry.ID().String(), workflowID, runID, alreadyApplied)
		if err != nil {
			return nil, err
		}
		if applied {
			logDecision(shard.GetLogger(), decision{event: purpose + ".plan", key: planKey, purpose: purpose,
				result: "dedupe_before_degraded", detail: "write already applied; passive degraded"})
			call.Spec = &spec
			return call, nil
		}
	}
	if spec.OnUnavailable == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
		metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsName))
		logDecision(shard.GetLogger(), decision{event: purpose + ".outcome", key: planKey, purpose: purpose,
			result: "rejected", detail: "passive degraded; OnUnavailable=FAIL; not committed"})
		return nil, commonsr.NewUnavailableError(fmt.Sprintf("passive replica is degraded; the %s was not applied", purpose))
	}
	call.AsyncDegraded = true
	return call, nil
}

func runMatches(
	ctx context.Context,
	wcc api.WorkflowConsistencyChecker,
	nsID, workflowID, runID string,
	pred func(historyi.MutableState) bool,
) (bool, error) {
	if runID == "" {
		var err error
		if runID, err = currentRunID(ctx, wcc, nsID, workflowID); err != nil || runID == "" {
			return false, err
		}
	}
	lease, err := wcc.GetWorkflowLease(ctx, nil, definition.NewWorkflowKey(nsID, workflowID, runID), locks.PriorityHigh)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return false, nil
		}
		return false, err
	}
	defer lease.GetReleaseFn()(nil)
	return pred(lease.GetMutableState()), nil
}

// FinishClientWrite runs after the write's transaction committed (or deduped) and the workflow
// lock is released: it waits for the passive to confirm. A call that never reached a run (the API
// failed before its transaction) reports UNSPECIFIED.
func FinishClientWrite(
	ctx context.Context,
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	workflowID string,
) (enumsspb.SyncReplicationStatus, error) {
	if call == nil || call.RunID == "" {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, nil
	}
	if call.WorkflowID != "" {
		workflowID = call.WorkflowID
	}
	return FinishSignal(ctx, shard, nsEntry, call, workflowID, call.RunID)
}

// BarrierCurrentState barriers the run's current state (a replicated terminate that found the run
// already closed, a replication-consistent read). It returns the run and transition it confirmed.
func BarrierCurrentState(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	workflowID, runID string,
) (enumsspb.SyncReplicationStatus, error) {
	cur, vt, err := currentState(ctx, wcc, nsEntry.ID().String(), workflowID, runID)
	if err != nil || cur == "" {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}
	call.Deduped, call.RunID, call.TargetVT, call.WorkflowID = true, cur, vt, workflowID
	return FinishSignal(ctx, shard, nsEntry, call, workflowID, cur)
}

// BarrierKey waits for the passive to confirm the run's barrier key (e.g. the start barrier of a
// reset run), or, when the barrier is gone (already confirmed and dropped), the run's current state.
func BarrierKey(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	workflowID, runID, key string,
) (enumsspb.SyncReplicationStatus, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID), locks.PriorityHigh)
	if err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}
	ms := lease.GetMutableState()
	vt := ms.CurrentVersionedTransition()
	if b, ok := ms.GetExecutionInfo().GetReplicationBarriers()[key]; ok {
		vt = b.GetVersionedTransition()
	}
	lease.GetReleaseFn()(nil)
	call.Deduped, call.RunID, call.TargetVT, call.WorkflowID = true, runID, vt, workflowID
	return FinishSignal(ctx, shard, nsEntry, call, workflowID, runID)
}

func currentState(
	ctx context.Context,
	wcc api.WorkflowConsistencyChecker,
	nsID, workflowID, runID string,
) (string, *persistencespb.VersionedTransition, error) {
	if runID == "" {
		var err error
		if runID, err = currentRunID(ctx, wcc, nsID, workflowID); err != nil || runID == "" {
			return "", nil, err
		}
	}
	lease, err := wcc.GetWorkflowLease(ctx, nil, definition.NewWorkflowKey(nsID, workflowID, runID), locks.PriorityHigh)
	if err != nil {
		return "", nil, err
	}
	defer lease.GetReleaseFn()(nil)
	ms := lease.GetMutableState()
	return ms.GetExecutionState().GetRunId(), ms.CurrentVersionedTransition(), nil
}

// ReadConsistent runs read and returns a status that says whether everything the read could have
// observed is on the passive (surface-client, SURF-C-7). The run's transition is sampled before and
// after the read; the later one is barriered. If the run's failover version changed in between (a
// failover raced the read), the read is repeated, so the confirmed transition is on the lineage the
// read observed.
//
// Degraded passive: FAIL rejects without reading (ReplicationUnavailable); ASYNC reads and reports
// async_fallback. FAIL and not confirmed in time: ReplicationUnconfirmed (the read's answer may
// include state a forced failover can roll back; retry).
func ReadConsistent(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	workflowID, runID string,
	read func() error,
) (enumsspb.SyncReplicationStatus, bool, error) {
	call, err := PlanClientWrite(ctx, shard, wcc, nsEntry, commonsr.PurposeRead, ClientWriteInput, workflowID, runID, nil)
	if err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, err
	}
	if call == nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, false, read()
	}
	if call.AsyncDegraded {
		metrics.SyncReplicationAsyncFallback.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsEntry.Name().String()))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, true, read()
	}
	nsID := nsEntry.ID().String()
	for attempt := 0; ; attempt++ {
		before, beforeVT, err := currentState(ctx, wcc, nsID, workflowID, runID)
		if err != nil {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, err
		}
		if before == "" {
			// No such workflow: the read answers (NotFound) as today; nothing to confirm.
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, read()
		}
		if err := read(); err != nil {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, err
		}
		after, afterVT, err := currentState(ctx, wcc, nsID, workflowID, runID)
		if err != nil {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, err
		}
		if before != after || beforeVT.GetNamespaceFailoverVersion() != afterVT.GetNamespaceFailoverVersion() {
			if attempt < 3 {
				continue
			}
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, true, commonsr.NewUnconfirmedError(
				"the run changed lineage or run while it was read; retry")
		}
		call.Deduped, call.RunID, call.TargetVT, call.WorkflowID = true, after, afterVT, workflowID
		status, err := FinishSignal(ctx, shard, nsEntry, call, workflowID, after)
		return status, true, err
	}
}

// TerminatedRun reports whether the run is closed with status TERMINATED (a replicated terminate
// retried after its own commit finds it so; SURF-C-2).
func TerminatedRun(ctx context.Context, wcc api.WorkflowConsistencyChecker, nsID, workflowID, runID string) bool {
	ok, err := runMatches(ctx, wcc, nsID, workflowID, runID, func(ms historyi.MutableState) bool {
		return ms.GetExecutionState().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	})
	return err == nil && ok
}

// RejectNotEnabled implements fail-closed (SURF-C-SDK1): a FAIL-mode request on a namespace where
// sync replication does not apply is rejected before commit with a definitive NOT_ENABLED
// ReplicationUnavailable. ASYNC mode returns nil (the request proceeds as today, status none).
func RejectNotEnabled(shard historyi.ShardContext, nsEntry *namespace.Namespace, opts commonsr.Options, what string) error {
	if opts.OnUnavailableEnum() != enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
		return nil
	}
	metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsEntry.Name().String()))
	logDecision(shard.GetLogger(), decision{event: what + ".outcome",
		key: definition.NewWorkflowKey(nsEntry.ID().String(), "", ""), purpose: what,
		result: "rejected", detail: "NOT_ENABLED: sync replication does not apply to the namespace; OnUnavailable=FAIL; fail closed"})
	return commonsr.NewNotEnabledError(what)
}

// RunningRunExists reports whether the workflow id has a running current run.
func RunningRunExists(ctx context.Context, wcc api.WorkflowConsistencyChecker, nsID, workflowID string) bool {
	ok, err := runMatches(ctx, wcc, nsID, workflowID, "", func(ms historyi.MutableState) bool { return ms.IsWorkflowExecutionRunning() })
	return err == nil && ok
}

// TagReappliedClientWrites implements TLA rule tagReapplyTerm (IC-G1, SURF-C-ICG1): a user
// TERMINATED / CancelRequested / OptionsUpdated event reapplied from a losing branch onto the active
// is tagged in the reapply transaction: a terminate as the run's close barrier (so G20 holds every
// consumer of the close until the passive confirms it), a cancel request / options change as the
// merged signal barrier (the consuming workflow task is held). Without it (ClientOps.tla counter-
// example): an unconfirmed replicated terminate lost by a forced failover is reapplied UNTAGGED on the
// winner, its close is observed (parent, waiters), and a second failover reopens the run
// (ObservedCloseIsFinal).
//
// Provenance (the events carry no replication marker; the sender knows the losing run):
//   - CONFIRMED (the losing run was sync-replicated): FAIL semantics, held until confirmed;
//   - ASYNC_FALLBACK (it was not): not tagged; async workflows keep today's behavior;
//   - UNSPECIFIED (unknown: NDC local reapply of an incoming branch, an older sender): ASYNC
//     semantics, held at most the default barrier timeout, so a workflow that never asked for sync
//     replication can never stay held (residual: see SURF-C-ICG1).
//
// Must run inside the active transaction that reapplies the events.
func TagReappliedClientWrites(shard historyi.ShardContext, ms historyi.MutableState, reapplied []*historypb.HistoryEvent,
	provenance enumsspb.SyncReplicationStatus) {
	nsEntry := ms.GetNamespaceEntry()
	if len(reapplied) == 0 || provenance == enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK || !ClientOpsEnabled(shard, nsEntry) ||
		planted(shard.GetClusterMetadata().GetCurrentClusterName(), PlantedSkipTagReapplyTerm, nsEntry.ID().String()) {
		return
	}
	mode := enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL
	if provenance != enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED {
		mode = enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	}
	nsName := nsEntry.Name().String()
	spec := Spec{
		OnUnavailable: mode,
		Timeout:       shard.GetConfig().SyncReplicationDefaultTimeout(nsName),
		OriginCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
	}
	now := shard.GetTimeSource().Now()
	key := definition.NewWorkflowKey(nsEntry.ID().String(), ms.GetExecutionInfo().GetWorkflowId(), ms.GetExecutionState().GetRunId())
	input := false
	for _, e := range reapplied {
		switch e.GetEventType() {
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
			if ms.IsWorkflowExecutionRunning() {
				continue // not applied (reapply skips it); nothing closed
			}
			if _, ok := ms.GetExecutionInfo().GetReplicationBarriers()[commonsr.KeyClose]; ok {
				continue
			}
			vt := commonsr.TagCloseBarrier(ms, spec, now)
			logDecision(shard.GetLogger(), decision{event: "terminate.reapply_tagged", key: key, vt: vt, purpose: commonsr.KeyClose,
				origin: spec.OriginCluster, result: "tagged", detail: "user terminate reapplied from a losing branch; close consumers held; provenance=" + provenance.String()})
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED:
			input = true
		}
	}
	if input && ms.IsWorkflowExecutionRunning() {
		vt := commonsr.MergeSignalBarrier(ms, spec, now)
		logDecision(shard.GetLogger(), decision{event: "client.reapply_tagged", key: key, vt: vt, purpose: commonsr.KeySignal,
			origin: spec.OriginCluster, result: "tagged", detail: "cancel request / options change reapplied from a losing branch; consuming workflow task held"})
	}
}

// ReplyWithoutBarrier is the reply for a committed write that has no barrier to run (RT-4: the reply
// follows the REQUEST's mode): only an ASYNC request may get ASYNC_FALLBACK; a FAIL request gets
// ReplicationUnconfirmed (committed, not confirmed), never a silent async_fallback.
func ReplyWithoutBarrier(mode enumsspb.SyncReplicationOnUnavailable) (enumsspb.SyncReplicationStatus, error) {
	if mode == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
		"the write was committed without a sync replication barrier; it is not confirmed on the passive")
}
