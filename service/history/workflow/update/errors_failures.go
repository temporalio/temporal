package update

import (
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
)

// AbortedByServerErr is returned when the Update Registry was cleared (e.g. the workflow context was
// cleared after an error or evicted from the cache) before the Update became durable. Retrying recreates
// the Update in the Registry.
// BUSY_WORKFLOW because the condition is limited to one workflow; SYSTEM scope because it is not caused by a
// namespace limit, and so that internal service clients (see common.IsServiceClientTransientError) retry it.
var AbortedByServerErr = &serviceerror.ResourceExhausted{
	Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
	Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
	Message: "workflow update was aborted",
}

var (
	registryClearedErr          = errors.New("update registry was cleared")
	AbortedByWorkflowClosingErr = serviceerror.NewNotFound("workflow update was aborted by closing workflow")
	workflowTaskFailErr         = serviceerror.NewWorkflowNotReady("Unable to perform workflow execution update due to unexpected workflow task failure.")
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
