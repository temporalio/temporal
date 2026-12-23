package syncreplication

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Replicated Workflow Updates (phase 2; decisions UPD-1..UPD-8 in docs/decisions-phase2.md).
//
//   - Tagging (mutable state, active side): the transition that ACCEPTS an update whose Input.Header asks
//     for sync replication records barrier "upd/<id>" (or "updr/<id>" when it must not hold workflow
//     tasks); the transition that COMPLETES it moves the barrier to itself.
//   - Holding: "upd/<id>" is a workflow-task barrier (UPD-2 A): the run's next WFT waits for it.
//   - Responding (this file): UpdateWorkflowExecution / PollWorkflowExecutionUpdate / UpdateWithStart wait,
//     after the update reached the stage they report and with the workflow lock released, until the
//     passive confirms that stage (UPD-1 A).

var (
	StartSpecFrom     = commonsr.StartSpecFrom
	WithStartSpec     = commonsr.WithStartSpec
	UpdateKey         = commonsr.UpdateKey
	FindUpdateBarrier = commonsr.FindUpdateBarrier
)

// UpdatesEnabled reports whether replicated updates apply to the namespace.
func UpdatesEnabled(shard historyi.ShardContext, nsEntry *namespace.Namespace) bool {
	return Enabled(shard, nsEntry) && shard.GetConfig().EnableSyncReplicationUpdates(nsEntry.Name().String())
}

// UpdatePlan is the pre-admission decision for a replicated update.
type UpdatePlan struct {
	// Enabled is false when the request gets no sync replication (no header, feature off, namespace not
	// replicated); no status is reported.
	Enabled bool
	// AsyncDegraded: the passive is degraded and OnUnavailable=ASYNC; the update runs untagged.
	AsyncDegraded bool
	Options       commonsr.Options
	Timeout       time.Duration
	Arrival       time.Time // the client's timeout is measured from here (PERF-4)
}

// PlanUpdate decides, before admission, how an update is replicated. Update-ID dedupe runs BEFORE
// the degraded check (G14 analogue): a retry of an update the run already knows is never rejected.
// A FAIL-mode update against a degraded passive is rejected with ReplicationUnavailable before it is
// admitted (it never reaches a worker). ASYNC strips the replication request from the header so the
// update is not tagged.
func PlanUpdate(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	header *commonpb.Header,
	key definition.WorkflowKey,
	updateID string,
) (UpdatePlan, error) {
	opts, ok, err := commonsr.FromHeader(header)
	if err != nil {
		return UpdatePlan{}, serviceerror.NewInvalidArgument(err.Error())
	}
	if !ok {
		return UpdatePlan{}, nil
	}
	if !UpdatesEnabled(shard, nsEntry) {
		return UpdatePlan{}, RejectNotEnabled(shard, nsEntry, opts, "update")
	}
	nsName := nsEntry.Name().String()
	plan := UpdatePlan{Enabled: true, Options: opts, Timeout: opts.Timeout(shard.GetConfig().SyncReplicationDefaultTimeout(nsName)), Arrival: time.Now()}
	if degraded, _ := PassiveDegraded(shard, nsEntry, key.WorkflowID); !degraded {
		return plan, nil
	}
	known, err := updateKnown(ctx, wcc, key, updateID)
	if err != nil {
		return UpdatePlan{}, err
	}
	if known {
		logDecision(shard.GetLogger(), decision{event: "update.plan", key: key, purpose: UpdateKey(updateID, true),
			result: "dedupe_before_degraded", detail: "update id known to the run; passive degraded"})
		return plan, nil
	}
	if opts.OnUnavailableEnum() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
		metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsName))
		logDecision(shard.GetLogger(), decision{event: "update.outcome", key: key, purpose: UpdateKey(updateID, true),
			result: "rejected", detail: "passive degraded; OnUnavailable=FAIL; not admitted"})
		return UpdatePlan{}, commonsr.NewUnavailableError("passive replica is degraded; the update was not admitted")
	}
	logDecision(shard.GetLogger(), decision{event: "update.plan", key: key, purpose: UpdateKey(updateID, true),
		result: "async_degraded", detail: "passive degraded; OnUnavailable=ASYNC; admitted without a barrier"})
	plan.AsyncDegraded = true
	return plan, nil
}

// StripSyncRequest rewrites the replication header of an update/start so that it no longer asks for
// sync replication (ASYNC fallback when the passive is degraded): it will not be tagged.
func StripSyncRequest(header *commonpb.Header) {
	if header.GetFields()[commonsr.HeaderKey] == nil {
		return
	}
	header.Fields[commonsr.HeaderKey] = commonsr.NewHeaderPayload(commonsr.Options{Mode: "async"})
}

func updateKnown(ctx context.Context, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey, updateID string) (bool, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return false, nil
		}
		return false, err
	}
	defer lease.GetReleaseFn()(nil)
	if _, ok := lease.GetMutableState().GetExecutionInfo().GetUpdateInfos()[updateID]; ok {
		return true, nil
	}
	return lease.GetContext().UpdateRegistry(ctx).Find(ctx, updateID) != nil, nil
}

// updateTarget is what a response for an update must have confirmed.
type updateTarget struct {
	barrierKey string // the update's own barrier key ("" when the target is the run's current state)
	barrier    *persistencespb.ReplicationBarrier
	history    []*persistencespb.VersionedTransition
	runID      string
}

// readUpdateTarget picks the transition a response reporting `stage` must have on the passive:
//   - the update's own barrier (its accept, or its completion when completed) when that is exactly what
//     the response reports: precise, and released on the receiving side after a failover (G13);
//   - otherwise the run's CURRENT transition (rejections, "aborted: workflow closed" outcomes, updates
//     that were not tagged, dedupes to an untagged update) -- it covers everything the reply depends on.
//
// requireTagged: return a nil target when the update has no barrier (Poll of an untagged update).
func readUpdateTarget(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	key definition.WorkflowKey,
	updateID string,
	stage enumspb.UpdateWorkflowExecutionLifecycleStage,
	onUnavailable enumsspb.SyncReplicationOnUnavailable,
	timeout time.Duration,
	requireTagged bool,
) (*updateTarget, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		return nil, err
	}
	defer lease.GetReleaseFn()(nil)
	ms := lease.GetMutableState()
	info := ms.GetExecutionInfo()
	t := &updateTarget{
		history: append([]*persistencespb.VersionedTransition(nil), info.GetTransitionHistory()...),
		runID:   ms.GetExecutionState().GetRunId(),
	}
	k, b := FindUpdateBarrier(info, updateID)
	if b == nil && requireTagged {
		return nil, nil
	}
	ui := info.GetUpdateInfos()[updateID]
	precise := b != nil && (stage == enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED || ui.GetCompletion() != nil)
	if precise {
		t.barrierKey = k
		t.barrier = clone(b)
		return t, nil
	}
	if b != nil {
		onUnavailable = b.GetOnUnavailable()
	}
	vt := ms.CurrentVersionedTransition()
	if vt == nil {
		return nil, nil // transition history off: nothing to barrier
	}
	t.barrier = &persistencespb.ReplicationBarrier{
		VersionedTransition: vt,
		Deadline:            timestamppb.New(shard.GetTimeSource().Now().Add(timeout)),
		OnUnavailable:       onUnavailable,
		OriginCluster:       shard.GetClusterMetadata().GetCurrentClusterName(),
	}
	return t, nil
}

// UpdateResponse describes the reply whose consumers FinishUpdate holds.
type UpdateResponse struct {
	Key      definition.WorkflowKey // run the update belongs to
	UpdateID string
	Stage    enumspb.UpdateWorkflowExecutionLifecycleStage
	// RequireTagged: only barrier updates that were tagged at acceptance (PollWorkflowExecutionUpdate,
	// which carries no header). UpdateWorkflowExecution asked explicitly, so it barriers in any case.
	RequireTagged bool
}

// FinishUpdate runs after the update reached the stage its response reports, with the workflow lock
// released. It returns the status to report, or ReplicationUnconfirmed (FAIL, outcome unknown).
func FinishUpdate(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	plan UpdatePlan,
	resp UpdateResponse,
) (enumsspb.SyncReplicationStatus, error) {
	if !plan.Enabled {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, nil
	}
	started := time.Now()
	status, err := finishUpdate(ctx, shard, wcc, nsEntry, plan, resp)
	status, err = GuardConfirmation(status, err, ActiveHere(shard, nsEntry.ID().String(), resp.Key.WorkflowID))
	logDecision(shard.GetLogger(), decision{event: "update.outcome", key: resp.Key, purpose: UpdateKey(resp.UpdateID, true),
		origin: shard.GetClusterMetadata().GetCurrentClusterName(), latency: time.Since(started), result: statusLogValue(status, err),
		detail: fmt.Sprintf("stage=%s onUnavailable=%s", resp.Stage, plan.Options.OnUnavailableEnum())})
	return status, err
}

func finishUpdate(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	plan UpdatePlan,
	resp UpdateResponse,
) (enumsspb.SyncReplicationStatus, error) {
	nsName := nsEntry.Name().String()
	handler := shard.GetMetricsHandler()
	switch resp.Stage {
	case enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED:
	default:
		// ADMITTED (or long-poll expiry): no outcome and nothing durable was reported.
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, nil
	}
	if plan.AsyncDegraded {
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	t, err := readUpdateTarget(ctx, shard, wcc, resp.Key, resp.UpdateID, resp.Stage, plan.Options.OnUnavailableEnum(), plan.Timeout, resp.RequireTagged)
	if err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}
	if t == nil {
		if resp.RequireTagged {
			return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, nil
		}
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	key := definition.NewWorkflowKey(resp.Key.NamespaceID, resp.Key.WorkflowID, t.runID)
	b := t.barrier
	purpose := t.barrierKey
	if purpose == "" {
		purpose = "update-reply/" + resp.UpdateID
	}
	// RT-4: the reply follows the REQUEST's mode (decideReply). PollWorkflowExecutionUpdate carries no
	// header (RequireTagged): its mode is the update's own stored barrier mode.
	requestMode := plan.Options.OnUnavailableEnum()
	if resp.RequireTagged {
		requestMode = b.GetOnUnavailable()
	}
	dec := decideReply(ReleaseInput{Shard: shard, View: CurrentView(shard, nsEntry), Key: key, Purpose: purpose, Barrier: b,
		History: t.history, Active: ActiveHere(shard, key.NamespaceID, key.WorkflowID), Now: shard.GetTimeSource().Now()},
		requestMode, plan.Timeout)
	if dec.Done {
		if dec.Status == enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK {
			metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		}
		return dec.Status, nil
	}
	verdict := dec.Verdict
	mayMarkAsync := t.barrierKey != "" && dec.MayMarkAsync
	storedDeadline := b.GetDeadline().AsTime()
	b = dec.Barrier
	if OperatorReleaseEnabled(shard, nsName) {
		// Operator escape hatch: release the update's barrier durably as async.
		if t.barrierKey != "" {
			if err := OperatorRelease(ctx, shard, nsEntry, key, []string{t.barrierKey}); err != nil {
				return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
					"operator async release could not be recorded on this cluster; retry with the same update id")
			}
		}
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}

	deadline := b.GetDeadline().AsTime()
	if b.GetOnUnavailable() != enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		deadline = replyDeadline(plan.Arrival, plan.Timeout)
	}
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-50 * time.Millisecond)
	}
	result, ctxErr := waitConfirmed(ctx, shard, handler, EnsureRequest{
		Purpose:        purpose,
		Namespace:      CurrentView(shard, nsEntry),
		Key:            key,
		ArchetypeID:    uint32(chasm.WorkflowArchetypeID),
		VT:             b.GetVersionedTransition(),
		CurrentRunID:   key.RunID,
		CurrentCluster: current,
		Author:         verdict.NeedsMembersExcept,
	}, deadline)
	if ctxErr != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, ctxErr
	}
	if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil
	}

	if b.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		if mayMarkAsync && shard.GetTimeSource().Now().Before(storedDeadline) { // RT-4: only an ASYNC stored barrier
			// Monotonic release: the reply says async_fallback, so the barrier must never hold again.
			if err := markAsyncReleased(ctx, shard, wcc, key, t.barrierKey); err != nil {
				return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
			}
		}
		metrics.SyncReplicationAsyncFallback.With(handler).Record(1, metrics.NamespaceTag(nsName))
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil
	}
	metrics.SyncReplicationUnconfirmed.With(handler).Record(1, metrics.NamespaceTag(nsName))
	return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, commonsr.NewUnconfirmedError(
		"the update reached the reported stage on the active cluster but the passive did not confirm it in time; " +
			"the outcome is unknown: retry with the same update id")
}

// PollPlan builds the plan for PollWorkflowExecutionUpdate, which carries no header: replication is
// decided by the update's own barrier (FinishUpdate with RequireTagged).
func PollPlan(shard historyi.ShardContext, nsEntry *namespace.Namespace) UpdatePlan {
	if !UpdatesEnabled(shard, nsEntry) {
		return UpdatePlan{}
	}
	return UpdatePlan{
		Enabled: true,
		Options: commonsr.Options{OnUnavailable: "fail"},
		Timeout: shard.GetConfig().SyncReplicationDefaultTimeout(nsEntry.Name().String()),
	}
}

// CombineStatus merges the statuses of the two operations of an Update-with-Start.
func CombineStatus(a, b enumsspb.SyncReplicationStatus) enumsspb.SyncReplicationStatus {
	switch {
	case a == enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK || b == enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK:
		return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK
	case a == enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED || b == enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED:
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED
	default:
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED
	}
}

// HoldFinalClosedReply implements the UPD-6 (C) reply rule (TLA updates model, rule 2): a final
// "workflow completed / update not found" answer about a sync-replicated run (an Update or a
// PollWorkflowExecutionUpdate whose update was dropped from reapply because the winner is closed, or
// simply arrived after the close) is the same answer an admitted update gets when the close aborts it.
// It is held until the run's close is confirmed (G20 close barrier) and then returned unchanged; it is
// never turned into a retryable error forever. If the close is still unconfirmed when the caller's
// deadline (or timeout) runs out, the reply is ReplicationUnconfirmed (retry with the same update id).
func HoldFinalClosedReply(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	workflowID, runID string,
	timeout time.Duration,
	replyErr error,
) error {
	if _, ok := errors.AsType[*serviceerror.NotFound](replyErr); !ok || !UpdatesEnabled(shard, nsEntry) {
		return replyErr
	}
	nsID := nsEntry.ID().String()
	if runID == "" {
		cur, err := currentRunID(ctx, wcc, nsID, workflowID)
		if err != nil || cur == "" {
			return replyErr
		}
		runID = cur
	}
	key := definition.NewWorkflowKey(nsID, workflowID, runID)
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Add(-50*time.Millisecond).Before(deadline) {
		deadline = d.Add(-50 * time.Millisecond)
	}
	backoff := 50 * time.Millisecond
	rechecked := false
	for {
		held, entry, _, err := closeHeld(ctx, shard, wcc, key)
		if err != nil || len(held) == 0 {
			return replyErr // not a replicated close, or already confirmed: the final answer
		}
		if AwaitReleased(ctx, shard, entry, key, "", held) == nil && !rechecked {
			rechecked = true // selfCheck: re-read this cluster's own state once before replying
			continue
		}
		if time.Until(deadline) < backoff {
			break
		}
		select {
		case <-ctx.Done():
			return commonsr.NewUnconfirmedError("the workflow closed but its close is not yet confirmed by the passive; retry with the same update id")
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
	logDecision(shard.GetLogger(), decision{event: "update.closed_reply", key: key, purpose: commonsr.KeyClose, result: "unconfirmed",
		detail: "final closed-run answer held: close not confirmed in time"})
	return commonsr.NewUnconfirmedError("the workflow closed but its close is not yet confirmed by the passive; retry with the same update id")
}
