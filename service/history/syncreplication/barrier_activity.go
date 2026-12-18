package syncreplication

import (
	"context"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// BarrierActivityType is the activity type of the SDK's AwaitReplicated barrier (a no-op activity scheduled
// with replication). SDK-5: the server completes it itself once its scheduling is confirmed.
const BarrierActivityType = "__temporal_replication_barrier"

// ServerCompletesBarrier reports whether a replicated activity is the AwaitReplicated barrier that this
// server completes itself (history.syncReplicationServerCompletesBarrier).
func ServerCompletesBarrier(shard historyi.ShardContext, nsName, activityType string, replicated bool) bool {
	return replicated && activityType == BarrierActivityType && shard.GetConfig().SyncReplicationServerCompletesBarrier(nsName)
}

// CompleteBarrierActivity (SDK-5) completes a confirmed AwaitReplicated barrier activity on the server: it
// records ActivityTaskStarted + ActivityTaskCompleted (identity history-service) in one transaction and
// schedules the reacting workflow task. Its completion is NOT held again: the barrier's promise ("everything
// before me is on the passive") was proven by the dispatch confirmation, and the completion itself has no
// external effect. Runs only after the dispatch gate released (confirmed, on the active); it re-checks the
// gate locally inside the transaction (activeOnlyConfirm / selfCheck) and returns ErrTaskRetry if it no
// longer holds. A no-op if the activity is gone or already started.
func CompleteBarrierActivity(ctx context.Context, shard historyi.ShardContext, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey, scheduledEventID int64) error {
	var heldAgain bool
	err := api.GetAndUpdateWorkflowWithNew(ctx, nil, key, func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
		ms := lease.GetMutableState()
		if !ms.IsWorkflowExecutionRunning() {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		ai, ok := ms.GetActivityInfo(scheduledEventID)
		if !ok || ai.StartedEventId != common.EmptyEventID {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		info := ms.GetExecutionInfo()
		if held := Unreleased(shard, ms.GetNamespaceEntry(), key, info, ActivityTaskBarriers(info, scheduledEventID), shard.GetTimeSource().Now()); len(held) != 0 {
			heldAgain = true
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		if _, err := ms.AddActivityTaskStartedEvent(ai, scheduledEventID, "server-completed-barrier", consts.IdentityHistoryService,
			nil, nil, nil, "", nil); err != nil {
			return nil, err
		}
		// With a retry policy the started event is transient (written together with the completion), so read the
		// started id back from the activity info rather than from the returned event.
		startedAI, ok := ms.GetActivityInfo(scheduledEventID)
		if !ok {
			return nil, consts.ErrActivityTaskNotFound
		}
		if _, err := ms.AddActivityTaskCompletedEvent(scheduledEventID, startedAI.StartedEventId, &workflowservice.RespondActivityTaskCompletedRequest{
			Identity: consts.IdentityHistoryService,
		}); err != nil {
			return nil, err
		}
		// Not held a second time (see above): drop the completion barrier the close moved in.
		delete(info.ReplicationBarriers, commonsr.ActCompleteKey(scheduledEventID))
		logDecision(shard.GetLogger(), decision{event: "barrier.server_completed", key: key,
			purpose: commonsr.ActDispatchKey(scheduledEventID), result: "completed",
			detail: "AwaitReplicated barrier completed by the server after its scheduling was confirmed (SDK-5)"})
		return &api.UpdateWorkflowAction{CreateWorkflowTask: true}, nil
	}, nil, shard, wcc)
	if err != nil {
		return err
	}
	if heldAgain {
		return consts.ErrTaskRetry
	}
	return nil
}
