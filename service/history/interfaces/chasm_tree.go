//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination chasm_tree_mock.go

package interfaces

import (
	"context"
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/tasks"
)

var _ ChasmTree = (*chasm.Node)(nil)

// TODO: Remove this interface and use *chasm.Node directly
// when chasm/tree.go implementation completes.
type ChasmTree interface {
	CloseTransaction(ctx context.Context, isActive bool) (chasm.NodesMutation, error)
	CloseTransactionIfClean(verifyOnly bool) (bool, error)
	PrepareCloseTransaction(ctx context.Context, isActive bool) error
	FinishCloseTransaction(ctx context.Context, isActive bool) (chasm.NodesMutation, error)
	Snapshot(*persistencespb.VersionedTransition) chasm.NodesSnapshot
	PartitionedSnapshot(*persistencespb.VersionedTransition) (chasm.NodesSnapshot, *persistencespb.ChasmLocalState)
	ApplySystemMutation(chasm.NodesMutation) error
	ApplyMutation(chasm.NodesMutation) error
	ApplySnapshot(chasm.NodesSnapshot) error
	RefreshTasks() error
	MarkTotalTimeSkippedUpdatedInPassive()
	MarkNeedsTimeSkippingTaskRegenForWorkflows()
	FindTimeSkippingTarget(chasm.Context) *chasm.TimeSkippingTransition
	IsStateDirty() bool
	IsDirty() bool
	SpeculativeTransitionFailoverVersion() (int64, bool)
	Terminate(chasm.TerminateComponentRequest, metrics.ReasonString) error
	Archetype() (chasm.Archetype, error)
	ArchetypeID() chasm.ArchetypeID
	EachPureTask(
		deadline time.Time,
		callback func(executor chasm.NodePureTask, taskAttributes chasm.TaskAttributes, task any) (bool, error),
	) error
	ExecuteSideEffectTask(
		ctx context.Context,
		executionKey chasm.ExecutionKey,
		task *tasks.ChasmTask,
		validate func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
	) error
	ExecuteSideEffectDiscardTask(
		ctx context.Context,
		executionKey chasm.ExecutionKey,
		task *tasks.ChasmTask,
		validate func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
	) error
	ValidateSideEffectTask(
		ctx context.Context,
		task *tasks.ChasmTask,
	) (isTaskInTree bool, isValidByComponent bool, err error)
	IsStale(chasm.ComponentRef) error
	ScheduleMemoryWakeup() error
	RunMemoryWakeup(ctx context.Context, now time.Time, maxSideEffectTasks int) (chasm.MemoryWakeupResult, error)
	ExecuteSpeculativeSideEffectTask(
		ctx context.Context,
		executionKey chasm.ExecutionKey,
		task chasm.SpeculativeTask,
		validate func(chasm.NodeBackend, chasm.Context, chasm.Component) error,
	) error
	// Adds task to queue.  Use this to add a new task or if a task is delated because of the circuit breaker
	DeferSpeculativeTask(task chasm.SpeculativeTask, at time.Time) bool
	// Requeue increment the attempt count. Use this if execution fails
	RequeueSpeculativeTask(task chasm.SpeculativeTask, at time.Time) bool
	Component(chasm.Context, chasm.ComponentRef) (chasm.Component, error)
	ComponentByPath(chasm.Context, []string) (chasm.Component, error)
}
