package history

import (
	"errors"

	"go.temporal.io/server/common/definition"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
)

// syncReplicationUntrackOnExit (RT-2) removes the sync_replication_held_tasks entries of the barrier
// consumers a transfer task stands for, whenever the task leaves the executor in any way other than
// "still held" (consts.ErrTaskRetry): dispatched, dropped because the run is no longer running, stale
// reference, not found / deleted, or processed by the standby executor after a failover (nothing is
// ever held there). Before this, a held task dropped ahead of the gate left its entry forever (observed:
// gauge stuck at 7190 after a partition + heal with nothing held).
func syncReplicationUntrackOnExit(shard historyi.ShardContext, task tasks.Task, err error, standby bool) {
	if !standby && errors.Is(err, consts.ErrTaskRetry) {
		return // still held (or retrying): the gate keeps tracking it
	}
	var match func(string) bool
	switch t := task.(type) {
	case *tasks.WorkflowTask:
		match = syncreplication.IsWorkflowTaskConsumerKey
	case *tasks.ActivityTask:
		match = syncreplication.IsKey(commonsr.ActDispatchKey(t.ScheduledEventID))
	case *tasks.StartChildExecutionTask:
		match = syncreplication.IsKey(commonsr.ChildDispatchKey(t.InitiatedEventID))
	case *tasks.SignalExecutionTask:
		match = syncreplication.IsKey(commonsr.SignalDispatchKey(t.InitiatedEventID))
	case *tasks.CancelExecutionTask:
		match = syncreplication.IsKey(commonsr.CancelDispatchKey(t.InitiatedEventID))
	case *tasks.CloseExecutionTask:
		match = syncreplication.IsKey(commonsr.KeyClose)
	case *tasks.DeleteExecutionTask:
		match = syncreplication.AnyKey // the run is gone
	default:
		return
	}
	syncreplication.UntrackHeld(shard, definition.NewWorkflowKey(task.GetNamespaceID(), task.GetWorkflowID(), task.GetRunID()), match)
}
