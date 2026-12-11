package workflow

import (
	"context"
	"time"

	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/metrics"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
)

var _ historyi.ChasmTree = (*noopChasmTree)(nil)

var NoopChasmTree = &noopChasmTree{}

type noopChasmTree struct{}

func (*noopChasmTree) CloseTransaction(context.Context, bool) (chasm.NodesMutation, error) {
	return chasm.NodesMutation{}, nil
}

func (*noopChasmTree) CloseTransactionIfClean(bool) (bool, error) {
	return true, nil
}

func (*noopChasmTree) PrepareCloseTransaction(context.Context, bool) error {
	return nil
}

func (*noopChasmTree) FinishCloseTransaction(context.Context, bool) (chasm.NodesMutation, error) {
	return chasm.NodesMutation{}, nil
}

func (*noopChasmTree) Snapshot(*persistencespb.VersionedTransition) chasm.NodesSnapshot {
	return chasm.NodesSnapshot{}
}

func (*noopChasmTree) PartitionedSnapshot(*persistencespb.VersionedTransition) (chasm.NodesSnapshot, *persistencespb.ChasmLocalState) {
	return chasm.NodesSnapshot{}, nil
}

func (*noopChasmTree) ApplySystemMutation(chasm.NodesMutation) error {
	return nil
}

func (*noopChasmTree) ApplyMutation(chasm.NodesMutation) error {
	return nil
}

func (*noopChasmTree) ApplySnapshot(chasm.NodesSnapshot) error {
	return nil
}

func (*noopChasmTree) RefreshTasks() error {
	return nil
}

func (*noopChasmTree) MarkTotalTimeSkippedUpdatedInPassive() {}

func (*noopChasmTree) MarkNeedsTimeSkippingTaskRegenForWorkflows() {}

func (*noopChasmTree) FindTimeSkippingTarget(chasm.Context) *chasm.TimeSkippingTransition {
	return &chasm.TimeSkippingTransition{}
}

func (*noopChasmTree) IsStateDirty() bool {
	return false
}

func (*noopChasmTree) IsDirty() bool {
	return false
}

func (*noopChasmTree) SpeculativeTransitionFailoverVersion() (int64, bool) {
	return 0, false
}

func (*noopChasmTree) Terminate(chasm.TerminateComponentRequest, metrics.ReasonString) error {
	return nil
}

func (*noopChasmTree) Archetype() (chasm.Archetype, error) {
	return chasm.WorkflowArchetype, nil
}

func (*noopChasmTree) ArchetypeID() chasm.ArchetypeID {
	return chasm.WorkflowArchetypeID
}

func (*noopChasmTree) EachPureTask(
	deadline time.Time,
	callback func(executor chasm.NodePureTask, taskAttributes chasm.TaskAttributes, task any) (bool, error),
) error {
	return nil
}

func (*noopChasmTree) IsStale(chasm.ComponentRef) error {
	return nil
}

func (*noopChasmTree) Component(chasm.Context, chasm.ComponentRef) (chasm.Component, error) {
	return nil, serviceerror.NewInternal("Component() method invoked on noop CHASM tree")
}

func (*noopChasmTree) ComponentByPath(chasm.Context, []string) (chasm.Component, error) {
	return nil, serviceerror.NewInternal("ComponentByPath() method invoked on noop CHASM tree")
}

func (*noopChasmTree) ExecuteSideEffectTask(
	ctx context.Context,
	executionKey chasm.ExecutionKey,
	task *tasks.ChasmTask,
	validate func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
) error {
	return nil
}

func (*noopChasmTree) ExecuteSideEffectDiscardTask(
	ctx context.Context,
	executionKey chasm.ExecutionKey,
	task *tasks.ChasmTask,
	validate func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
) error {
	return nil
}

func (*noopChasmTree) ScheduleMemoryWakeup() error {
	return nil
}

func (*noopChasmTree) RunMemoryWakeup(context.Context, time.Time, int) (chasm.MemoryWakeupResult, error) {
	return chasm.MemoryWakeupResult{}, nil
}

func (*noopChasmTree) ExecuteSpeculativeSideEffectTask(
	context.Context,
	chasm.ExecutionKey,
	chasm.SpeculativeTask,
	func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
) error {
	return nil
}

func (*noopChasmTree) DeferSpeculativeTask(chasm.SpeculativeTask, time.Time) bool { return false }

func (*noopChasmTree) RequeueSpeculativeTask(chasm.SpeculativeTask, time.Time) bool {
	return false
}

func (*noopChasmTree) ValidateSideEffectTask(
	ctx context.Context,
	task *tasks.ChasmTask,
) (isTaskInTree bool, isValidByComponent bool, err error) {
	return false, false, nil
}
