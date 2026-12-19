package update

import (
	"errors"

	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
)

var (
	registryClearedErr          = errors.New("update registry was cleared")
	AbortedByServerErr          = serviceerror.NewUnavailable("workflow update was aborted")
	AbortedByWorkflowClosingErr = serviceerror.NewNotFound("workflow update was aborted by closing workflow")
	workflowTaskFailErr         = serviceerror.NewWorkflowNotReady("Unable to perform workflow execution update due to unexpected workflow task failure.")
	// ErrUpdateNotCompleted is returned by UpdateStore.GetCompletedUpdate when the store has the Update
	// but it is not completed (it is admitted or accepted).
	ErrUpdateNotCompleted = serviceerror.NewInternal("update has not completed")
	// errUpdateNotLoaded is returned when the store reports an Update as not completed but the registry
	// cannot load it. The Update is in progress from the caller's point of view, so the call can be retried.
	errUpdateNotLoaded = serviceerror.NewUnavailable("workflow update is in progress but could not be loaded")
)

var (
	unprocessedUpdateFailure = &failurepb.Failure{
		Message: "Workflow Update is rejected because it wasn't processed by worker. Probably, Workflow Update is not supported by the worker.",
		Source:  "Server",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:         "UnprocessedUpdate",
			NonRetryable: true,
		}},
	}

	AcceptedUpdateCompletedWorkflowFailure = &failurepb.Failure{
		Message: "Workflow Update failed because the Workflow completed before the Update completed.",
		Source:  "Server",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:         "AcceptedUpdateCompletedWorkflow",
			NonRetryable: true,
		}},
	}
)
