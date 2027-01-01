package persistence

import "go.temporal.io/api/serviceerror"

// TaskWriteNotCommittedError is internal outcome metadata for an otherwise
// retryable AddHistoryTasks error. The SQL transaction did not attempt COMMIT
// and either failed to begin or rolled back successfully.
type TaskWriteNotCommittedError struct {
	cause *serviceerror.Unavailable
}

func (e *TaskWriteNotCommittedError) Error() string { return e.cause.Error() }
func (e *TaskWriteNotCommittedError) Unwrap() error { return e.cause }

// MarkTaskWriteNotCommitted does not change existing definitive or context errors.
func MarkTaskWriteNotCommitted(err error) error {
	if unavailable, ok := err.(*serviceerror.Unavailable); ok {
		return &TaskWriteNotCommittedError{cause: unavailable}
	}
	return err
}

// UnwrapTaskWriteNotCommitted restores the original error for policies,
// metrics, and the caller after internal outcome handling is complete.
func UnwrapTaskWriteNotCommitted(err error) error {
	if outcome, ok := err.(*TaskWriteNotCommittedError); ok {
		return outcome.cause
	}
	return err
}

func OperationPossiblySucceeded(err error) bool {
	switch err.(type) {
	case *TaskWriteNotCommittedError,
		*CurrentWorkflowConditionFailedError,
		*WorkflowConditionFailedError,
		*WorkflowRunAlreadyExistsError,
		*ConditionFailedError,
		*ShardOwnershipLostError,
		*InvalidPersistenceRequestError,
		*TransactionSizeLimitError,
		*AppendHistoryTimeoutError, // this means task operations is not started
		*serviceerror.ResourceExhausted,
		*serviceerror.NotFound,
		*serviceerror.NamespaceNotFound:
		// Persistence failure that means that write was definitely not committed.
		return false
	default:
		return true
	}
}
