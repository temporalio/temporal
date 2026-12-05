//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination workflow_context_mock.go

package interfaces

import (
	"context"

	commandpb "go.temporal.io/api/command/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/workflow/update"
)

type (
	// ReleaseWorkflowContextFunc must be called to release the workflow context.
	// Make sure not to access the mutable state or workflow context after releasing back to the cache.
	// If there is any error when using the mutable state (e.g. mutable state is mutated and dirty), call release with
	// the error so the in-memory copy will be thrown away.
	ReleaseWorkflowContextFunc func(err error)

	WorkflowContext interface {
		GetWorkflowKey() definition.WorkflowKey
		GetArchetypeID() chasm.ArchetypeID

		LoadMutableState(ctx context.Context, shardContext ShardContext) (MutableState, error)
		LoadExecutionStats(ctx context.Context, shardContext ShardContext) (*persistencespb.ExecutionStats, error)
		Clear()

		Lock(ctx context.Context, lockPriority locks.Priority) error
		TryLock(lockPriority locks.Priority) bool
		Unlock()

		IsDirty() bool

		RefreshTasks(ctx context.Context, shardContext ShardContext) error

		ReapplyEvents(
			ctx context.Context,
			shardContext ShardContext,
			eventBatches []*persistence.WorkflowEvents,
		) error

		PersistWorkflowEvents(
			ctx context.Context,
			shardContext ShardContext,
			workflowEventsSlice ...*persistence.WorkflowEvents,
		) (int64, error)

		// SetCheckRunAlreadyExists makes the store confirm this run's derived run ID is unused on create.
		// Set when the run ID is derived rather than random.
		SetCheckRunAlreadyExists(verify bool)
		// CheckRunAlreadyExists reports whether the run ID is derived rather than random, so creating the run must
		// fail if it already exists.
		CheckRunAlreadyExists() bool

		// MarkDeletedOnClose records that the execution was deleted from persistence in the transaction that closed
		// it. Its closed mutable state stays cached for reads until the context is evicted.
		MarkDeletedOnClose()
		// DeletedOnClose reports whether MarkDeletedOnClose was called.
		DeletedOnClose() bool

		CreateWorkflowExecution(
			ctx context.Context,
			shardContext ShardContext,
			createMode persistence.CreateWorkflowMode,
			prevRunID string,
			prevLastWriteVersion int64,
			newMutableState MutableState,
			newWorkflow *persistence.WorkflowSnapshot,
			newWorkflowEvents []*persistence.WorkflowEvents,
			transactionPolicy TransactionPolicy,
		) error
		ConflictResolveWorkflowExecution(
			ctx context.Context,
			shardContext ShardContext,
			conflictResolveMode persistence.ConflictResolveWorkflowMode,
			resetMutableState MutableState,
			newContext WorkflowContext,
			newMutableState MutableState,
			currentContext WorkflowContext,
			currentMutableState MutableState,
			resetWorkflowTransactionPolicy TransactionPolicy,
			newWorkflowTransactionPolicy *TransactionPolicy,
			currentTransactionPolicy *TransactionPolicy,
		) error
		UpdateWorkflowExecutionAsActive(
			ctx context.Context,
			shardContext ShardContext,
		) error
		UpdateWorkflowExecutionWithNewAsActive(
			ctx context.Context,
			shardContext ShardContext,
			newContext WorkflowContext,
			newMutableState MutableState,
		) error
		UpdateWorkflowExecutionAsPassive(
			ctx context.Context,
			shardContext ShardContext,
		) error
		UpdateWorkflowExecutionWithNewAsPassive(
			ctx context.Context,
			shardContext ShardContext,
			newContext WorkflowContext,
			newMutableState MutableState,
		) error
		UpdateWorkflowExecutionWithNew(
			ctx context.Context,
			shardContext ShardContext,
			updateMode persistence.UpdateWorkflowMode,
			newContext WorkflowContext,
			newMutableState MutableState,
			updateWorkflowTransactionPolicy TransactionPolicy,
			newWorkflowTransactionPolicy *TransactionPolicy,
		) error
		// SetWorkflowExecution is an alias to SubmitClosedWorkflowSnapshot with TransactionPolicyPassive.
		SetWorkflowExecution(
			ctx context.Context,
			shardContext ShardContext,
		) error
		// SubmitClosedWorkflowSnapshot closes the current mutable state transaction with the given
		// transactionPolicy and updates the workflow execution record in the DB. Does not check the "current"
		// run status for the execution.
		// Closes the transaction as snapshot, which errors out if there are any buffered events that need
		// flushing and generally does not expect new history events to be generated (expected for closed
		// workflows).
		// NOTE: in the future, we'd like to have the ability to close the transaction as mutation to avoid the
		// overhead of overwriting the entire DB record.
		SubmitClosedWorkflowSnapshot(
			ctx context.Context,
			shardContext ShardContext,
			transactionPolicy TransactionPolicy,
		) error
		// TODO (alex-update): move this from workflow context.
		UpdateRegistry(ctx context.Context) update.Registry

		// AppendTaskCompletionPage buffers an intermediate page's commands, keyed by
		// page number. The buffer lives on the cached context and is reclaimed by
		// Clear().
		AppendTaskCompletionPage(schedID int64, attempt int32, request *workflowservice.RespondWorkflowTaskCompletedRequest) error
		// GetMergedTaskCompletionPages concatenates the buffered intermediate pages
		// (0..finalPageNumber-1) in order, clears the buffer, and returns the merged
		// commands to be prepended to the final page's own commands. On success the
		// buffer's bytes stay reserved in the pagination limiter until the caller
		// invokes the returned release func after the transaction is persisted.
		GetMergedTaskCompletionPages(schedID int64, attempt int32, request *workflowservice.RespondWorkflowTaskCompletedRequest) ([]*commandpb.Command, func(), error)
	}
)
