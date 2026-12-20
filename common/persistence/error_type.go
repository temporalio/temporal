package persistence

import (
	"fmt"

	"go.temporal.io/api/serviceerror"
)

// possiblyCommittedError is the error of a retried write whose last attempt did not commit, but which an earlier
// attempt may have committed. It does not implement Unwrap, so that nothing mistakes the outcome of the last attempt
// for the outcome of the write. LastAttemptError returns the error of the last attempt.
type possiblyCommittedError struct {
	lastErr    error
	inDoubtErr error
}

func (e *possiblyCommittedError) Error() string {
	return fmt.Sprintf("%v (an earlier attempt may have committed: %v)", e.lastErr, e.inDoubtErr)
}

// LastAttemptError returns the error of the last attempt of a write that returned err. Callers use type switches on
// that error to decide how to handle the failure. Call OperationPossiblySucceeded with err first, because the error of
// the last attempt does not tell whether an earlier attempt may have committed.
func LastAttemptError(err error) error {
	if e, ok := err.(*possiblyCommittedError); ok {
		return e.lastErr
	}
	return err
}

// OperationPossiblySucceeded returns whether a write that returned err may have committed.
func OperationPossiblySucceeded(err error) bool {
	switch err.(type) {
	case *CurrentWorkflowConditionFailedError,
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
