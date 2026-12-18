package history

import (
	"go.temporal.io/server/common/definition"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
)

// syncReplicationChildVersionCheck applies dispatchVersionCheck to the start-child transfer task of a
// replicated child (one carrying a child-dispatch barrier). Non-replicated children are unaffected.
func (t *transferQueueActiveTaskExecutor) syncReplicationChildVersionCheck(
	mutableState historyi.MutableState,
	task *tasks.StartChildExecutionTask,
) error {
	if len(syncreplication.ChildTaskBarriers(mutableState.GetExecutionInfo(), task.InitiatedEventID)) == 0 {
		return nil
	}
	lastWriteVersion, err := mutableState.GetLastWriteVersion()
	if err != nil {
		return err
	}
	key := definition.NewWorkflowKey(task.NamespaceID, task.WorkflowID, task.RunID)
	return syncreplication.CheckDispatchVersion(t.shardContext, key, lastWriteVersion,
		syncreplication.ChildDispatchKey(task.InitiatedEventID))
}
