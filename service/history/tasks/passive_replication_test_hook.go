package tasks

import "context"

// HistoryPassiveReplicationTestHook defines the test-only seams used to replace an
// active workflow update with a passive replication apply and exercise the resulting
// history tasks through standby execution. InterceptUpdate's payload is owned by
// service/history/workflow and is intentionally opaque here.
type HistoryPassiveReplicationTestHook interface {
	InterceptUpdate(context.Context, any, func() error) error
	UseTransientWorkflowContextForReplication(context.Context) bool
	ShouldExecuteTaskAsPassive(Task) bool
}
