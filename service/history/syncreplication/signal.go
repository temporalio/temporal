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
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Replicated signals (phase 2, decisions SIG-1..SIG-5).
//
// A replicated signal is committed exactly as today. In the same transaction the run's merged
// `signal` barrier is moved to the signal's transition, which holds the workflow task that delivers
// it (SIG-2). After the workflow lock is released the handler waits for the passive to confirm the
// signal's transition (FinishSignal).
//
// Buffered events (SIG-1): if a workflow task is in flight the signal is buffered and the workflow
// cannot replicate until that task finishes (SyncWorkflowState answers WorkflowNotReady → the barrier
// answers NOT_READY). Policy "wait" (default): keep retrying; the task's completion flushes the
// signal into history and the next workflow task is held by the signal barrier, so the next pull
// sees no buffered events and confirms. Policy "reject": refuse before commit with a retryable
// ResourceExhausted (ReplicationBusy:).

const (
	// SignalInFlightWait commits and waits for the in-flight workflow task to flush the signal.
	SignalInFlightWait = "wait"
	// SignalInFlightReject rejects a replicated signal before commit while a workflow task is in flight.
	SignalInFlightReject = "reject"

	// BusyPrefix prefixes the ResourceExhausted message of a SignalInFlightReject rejection.
	BusyPrefix = serviceerrors.SyncReplicationBusyPrefix
)

// NewBusyError is the pre-commit rejection of a replicated signal while a workflow task is in flight
// (policy "reject"). Nothing was committed; the caller retries (BUSY_WORKFLOW).
func NewBusyError() error {
	return serviceerrors.NewSyncReplicationBusy("a workflow task is in flight; the replicated signal was not committed, retry")
}

// SignalsEnabled reports whether replicated signals apply to the namespace.
func SignalsEnabled(shard historyi.ShardContext, nsEntry *namespace.Namespace) bool {
	return Enabled(shard, nsEntry) && shard.GetConfig().EnableSyncReplicationSignals(nsEntry.Name().String())
}

// SignalCall carries a replicated signal through a signal API's transaction (via the context) and
// collects what the handler needs once the lock is released.
type SignalCall struct {
	Options commonsr.Options
	Timeout time.Duration
	Arrival time.Time // the client's timeout is measured from here (PERF-4)
	// Spec is the barrier to record; nil when the signal is committed untagged (degraded + ASYNC).
	Spec          *Spec
	AsyncDegraded bool
	Policy        string

	// Purpose is the barrier purpose this call waits on (logs, Ensure, operator release). Empty:
	// KeySignal. Kind selects which barrier Tag records (client writes, surface-client).
	Purpose string
	Kind    ClientWriteKind
	clock   func() time.Time

	// Filled inside the transaction.
	Applied    bool // the signal was added by this call (false: deduped / not reached)
	Deduped    bool
	TargetVT   *persistencespb.VersionedTransition
	RunID      string // the run the request resolved to
	WorkflowID string // the workflow the request resolved to (set with RunID)
}

type signalCallKey struct{}

// WithSignalCall attaches a replicated signal call to ctx (nil: plain signal).
func WithSignalCall(ctx context.Context, call *SignalCall) context.Context {
	if call == nil {
		return ctx
	}
	return context.WithValue(ctx, signalCallKey{}, call)
}

// SignalCallFrom returns the replicated signal call carried by ctx, or nil.
func SignalCallFrom(ctx context.Context) *SignalCall {
	c, _ := ctx.Value(signalCallKey{}).(*SignalCall)
	return c
}

// OnDedupe runs inside the transaction when the signal's request id is already recorded: the retry
// re-runs the barrier against the run's current state (which contains the original signal).
func (c *SignalCall) OnDedupe(ms historyi.MutableState) {
	if c == nil {
		return
	}
	c.Deduped = true
	c.TargetVT = ms.CurrentVersionedTransition()
	c.RunID = ms.GetExecutionState().GetRunId()
	c.WorkflowID = ms.GetExecutionInfo().GetWorkflowId()
}

// Admit runs inside the transaction before the signal is added. It returns the policy-"reject"
// pre-commit error while a workflow task is in flight.
func (c *SignalCall) Admit(ms historyi.MutableState) error {
	if c == nil || c.Spec == nil || c.Policy != SignalInFlightReject {
		return nil
	}
	if ms.HasStartedWorkflowTask() {
		return NewBusyError()
	}
	return nil
}

// Tag runs inside the transaction right after the signal is added: it records the signal barrier
// for this transaction's transition (holding the delivering workflow task).
func (c *SignalCall) Tag(ms historyi.MutableState, now time.Time) {
	if c == nil {
		return
	}
	c.Applied = true
	c.RunID = ms.GetExecutionState().GetRunId()
	c.WorkflowID = ms.GetExecutionInfo().GetWorkflowId()
	if c.Spec == nil {
		return
	}
	if c.Kind == ClientWriteClose {
		c.TargetVT = commonsr.TagCloseBarrier(ms, *c.Spec, now)
		return
	}
	c.TargetVT = commonsr.MergeSignalBarrier(ms, *c.Spec, now)
}

// purpose is the barrier purpose key of the call (KeySignal unless set).
func (c *SignalCall) purpose() string {
	if c.Purpose != "" {
		return c.Purpose
	}
	return commonsr.KeySignal
}

// releaseKeys are the barrier keys an operator async release drops for this call.
func (c *SignalCall) releaseKeys() []string {
	if c.Kind == ClientWriteClose {
		return []string{commonsr.KeyClose}
	}
	return []string{commonsr.KeySignal}
}

// PlanSignal decides, before commit, how a signal request is replicated. ok=false: not a replicated
// signal (no header, feature off, namespace not replicated). Request-id dedupe runs BEFORE the
// degraded check (G14).
func PlanSignal(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	opts commonsr.Options,
	workflowID, runID, requestID string,
) (*SignalCall, error) {
	if !SignalsEnabled(shard, nsEntry) {
		return nil, nil
	}
	nsName := nsEntry.Name().String()
	call := &SignalCall{
		Arrival: time.Now(),
		Options: opts,
		Timeout: opts.Timeout(shard.GetConfig().SyncReplicationDefaultTimeout(nsName)),
		Policy:  shard.GetConfig().SyncReplicationSignalInFlightPolicy(nsName),
	}
	spec := Spec{
		OnUnavailable: opts.OnUnavailableEnum(),
		Timeout:       call.Timeout,
		OriginCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
	}
	if degraded, _ := PassiveDegraded(shard, nsEntry, workflowID); !degraded {
		call.Spec = &spec
		return call, nil
	}
	planKey := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
	dedupe, err := signalRequested(ctx, wcc, nsEntry.ID().String(), workflowID, runID, requestID)
	if err != nil {
		return nil, err
	}
	if dedupe {
		logDecision(shard.GetLogger(), decision{event: "signal.plan", key: planKey, purpose: commonsr.KeySignal,
			result: "dedupe_before_degraded", detail: "signal request id recorded; passive degraded"})
		call.Spec = &spec
		return call, nil
	}
	if spec.OnUnavailable == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
		metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsName))
		logDecision(shard.GetLogger(), decision{event: "signal.outcome", key: planKey, purpose: commonsr.KeySignal,
			result: "rejected", detail: "passive degraded; OnUnavailable=FAIL; not committed"})
		return nil, commonsr.NewUnavailableError("passive replica is degraded; the signal was not sent")
	}
	call.AsyncDegraded = true
	return call, nil
}

func signalRequested(ctx context.Context, wcc api.WorkflowConsistencyChecker, nsID, workflowID, runID, requestID string) (bool, error) {
	if requestID == "" {
		return false, nil
	}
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
	return lease.GetMutableState().IsSignalRequested(requestID), nil
}

// FinishSignal runs after the signal transaction committed (or deduped) and the workflow lock is
// released. It waits for the passive to confirm the signal's transition.
func FinishSignal(
	ctx context.Context,
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	workflowID, runID string,
) (enumsspb.SyncReplicationStatus, error) {
	started := time.Now()
	key := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
	status, err := finishSignal(ctx, shard, nsEntry, call, key)
	status, err = GuardConfirmation(status, err, ActiveHere(shard, key.NamespaceID, workflowID))
	logDecision(shard.GetLogger(), decision{event: call.purpose() + ".outcome", key: key, vt: call.TargetVT, purpose: call.purpose(),
		origin: shard.GetClusterMetadata().GetCurrentClusterName(), latency: time.Since(started), result: statusLogValue(status, err),
		detail: fmt.Sprintf("dedupe=%t onUnavailable=%s", call.Deduped, call.Options.OnUnavailableEnum())})
	return status, err
}

func finishSignal(
	ctx context.Context,
	shard historyi.ShardContext,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	key definition.WorkflowKey,
) (enumsspb.SyncReplicationStatus, error) {
	nsName := nsEntry.Name().String()
	handler := shard.GetMetricsHandler()
	if call.AsyncDegraded && !call.Deduped {
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	if call.TargetVT == nil {
		// Transition history unavailable (or nothing committed): nothing to barrier. RT-4: only an
		// ASYNC request may be told async_fallback.
		return ReplyWithoutBarrier(call.Options.OnUnavailableEnum())
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	if IsConfirmed(current, CurrentView(shard, nsEntry), key, call.TargetVT, nil, "") {
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil
	}
	if OperatorReleaseEnabled(shard, nsName) {
		// Operator escape hatch: release the run's signal barrier durably as async.
		if err := OperatorRelease(ctx, shard, nsEntry, key, call.releaseKeys()); err != nil {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
				"operator async release could not be recorded on this cluster; retry with the same request id")
		}
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	async := call.Options.OnUnavailableEnum() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	deadline := replyDeadline(call.Arrival, call.Timeout)
	if async {
		// ASYNC: the reply says "fell back" only once the (merged) signal barrier's own stored deadline
		// (commit time + timeout <= now + timeout) has passed, so the release is already durable by time.
		deadline = shard.GetTimeSource().Now().Add(call.Timeout)
	}
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-50 * time.Millisecond) // leave time to reply
	}
	result, shed, ctxErr := waitConfirmedShed(ctx, shard, handler, EnsureRequest{
		Purpose:        call.purpose(),
		Namespace:      CurrentView(shard, nsEntry),
		Key:            key,
		ArchetypeID:    uint32(chasm.WorkflowArchetypeID),
		VT:             call.TargetVT,
		CurrentRunID:   key.RunID,
		CurrentCluster: current,
	}, deadline)
	if ctxErr != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
			"the signal was committed on the active cluster but the request ended before the passive confirmed it; retry with the same request id")
	}
	if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
		if shard.GetConfig().SyncReplicationSignalPauseFastReschedule(nsName) {
			// SURF-W-PAUSE-PERF: the run's held WFT can now be dispatched; re-drive it at once when replicated
			// signals are queued behind it (pauseAdmit), instead of waiting for the debounced rescheduler.
			rescheduleForAdmitWaiters(current, key.NamespaceID, key.WorkflowID)
		}
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil
	}
	if async && shed {
		// Shed by the waiter budget before the barrier's stored deadline: the merged signal barrier may also
		// carry FAIL signals, so no async_released marker can be written for this one; answer Unconfirmed
		// (PERF-4 requirement 4: never ASYNC_FALLBACK without a durable release).
		metrics.SyncReplicationUnconfirmed.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
			"sync replication overloaded on this host; the signal was committed but not confirmed: retry with the same request id")
	}
	if async {
		// The barrier's stored deadline releases the delivering workflow task (durable, monotonic).
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	metrics.SyncReplicationUnconfirmed.With(handler).Record(1, metrics.NamespaceTag(nsName))
	return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
		"the signal was committed on the active cluster but the passive did not confirm it in time; " +
			"retry with the same request id (it dedupes and re-runs the confirmation)")
}

// TagReappliedSignals implements TLA rule tagReapply: a replicated signal (its event header carries
// the replication option) reapplied from a losing branch onto the active is a replicated signal here
// too. The run's signal barrier is moved to this transaction's transition, so the workflow task that
// consumes the reapplied signal is held until the passive confirms it. Must run inside the active
// transaction that reapplies the events.
func TagReappliedSignals(shard historyi.ShardContext, ms historyi.MutableState, reapplied []*historypb.HistoryEvent) {
	nsEntry := ms.GetNamespaceEntry()
	if len(reapplied) == 0 || !SignalsEnabled(shard, nsEntry) {
		return
	}
	nsName := nsEntry.Name().String()
	var spec *Spec
	for _, e := range reapplied {
		if e.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			continue
		}
		opts, isSync, err := commonsr.FromHeader(e.GetWorkflowExecutionSignaledEventAttributes().GetHeader())
		if err != nil || !isSync {
			continue
		}
		s := Spec{
			OnUnavailable: opts.OnUnavailableEnum(),
			Timeout:       opts.Timeout(shard.GetConfig().SyncReplicationDefaultTimeout(nsName)),
			OriginCluster: shard.GetClusterMetadata().GetCurrentClusterName(),
		}
		if spec == nil || s.OnUnavailable == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
			spec = &s
		}
	}
	if spec == nil {
		return
	}
	vt := commonsr.MergeSignalBarrier(ms, *spec, shard.GetTimeSource().Now())
	logDecision(shard.GetLogger(), decision{event: "signal.reapply_tagged",
		key: definition.NewWorkflowKey(nsEntry.ID().String(), ms.GetExecutionInfo().GetWorkflowId(), ms.GetExecutionState().GetRunId()),
		vt:  vt, purpose: commonsr.KeySignal, origin: spec.OriginCluster, result: "tagged",
		detail: "replicated signal reapplied from a losing branch; consuming workflow task held until confirmed"})
}
