package syncreplication

import (
	"context"
	"time"

	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/server/common"
	commonsr "go.temporal.io/server/common/syncreplication"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/service/history/api"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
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
	var out []Pending
	for _, p := range pending {
		vt := p.Barrier.GetVersionedTransition()
		reason := LocalRelease(p.Barrier, IsConfirmed(current, key, vt), current, info.GetTransitionHistory(), now)
		if reason == NotReleased {
			out = append(out, p)
		}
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
	for _, p := range held {
		result, _ := Ensure(ctx, shard, handler, shard.GetLogger(), EnsureRequest{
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
			return consts.ErrTaskRetry
		}
		metrics.SyncReplicationGateReleased.With(handler).Record(1, metrics.NamespaceTag(nsName), metrics.StringTag("reason", string(ReleasedConfirmed)))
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

// PreGateWorkflowTask runs before RecordWorkflowTaskStarted takes the workflow lock: if the next
// workflow task is held, it runs the barrier (lock released) and fails with ErrWorkflowTaskHeld
// when it cannot be confirmed. This closes the window where a completion barrier is added after
// the workflow task's transfer task was already pushed to Matching.
func PreGateWorkflowTask(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey) error {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		return nil // let the real API report it
	}
	ms := lease.GetMutableState()
	nsEntry := ms.GetNamespaceEntry()
	held := Unreleased(shard, nsEntry, key, ms.GetExecutionInfo(), WorkflowTaskBarriers(ms.GetExecutionInfo()), shard.GetTimeSource().Now())
	lease.GetReleaseFn()(nil)
	if len(held) == 0 {
		return nil
	}
	cur, _ := currentRunID(ctx, wcc, key.NamespaceID, key.WorkflowID)
	if err := AwaitReleased(ctx, shard, nsEntry, key, cur, held); err != nil {
		return ErrWorkflowTaskHeld
	}
	return nil
}

// OnWorkflowTaskStarted runs inside the RecordWorkflowTaskStarted transaction. It re-checks the
// gate with local information only and, when released, durably records confirmations and drops
// completion barriers whose consumer (this workflow task) is now running.
func OnWorkflowTaskStarted(shard historyi.ShardContext, ms historyi.MutableState, key definition.WorkflowKey) error {
	info := ms.GetExecutionInfo()
	pending := WorkflowTaskBarriers(info)
	if len(pending) == 0 {
		return nil
	}
	nsEntry := ms.GetNamespaceEntry()
	if len(Unreleased(shard, nsEntry, key, info, pending, shard.GetTimeSource().Now())) != 0 {
		return ErrWorkflowTaskHeld
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	for _, p := range pending {
		if p.Key == KeyStart {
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
		return &api.UpdateWorkflowAction{CreateWorkflowTask: true}, nil
	}, nil, shard, wcc)
}

// DeadlinePassedFail reports whether a held barrier is FAIL-mode and past its deadline.
func DeadlinePassedFail(held []Pending, now time.Time) bool {
	for _, p := range held {
		if p.Barrier.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL &&
			p.Barrier.GetDeadline() != nil && !now.Before(p.Barrier.GetDeadline().AsTime()) {
			return true
		}
	}
	return false
}
