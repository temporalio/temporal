package chasm

import (
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MSPointer is a special CHASM type which components can use to access their Node's underlying backend (i.e. mutable
// state). It is used to expose methods needed from the mutable state without polluting the chasm.Context interface.
// When deserializing components with fields of this type, the CHASM engine will set the value to its NodeBackend.
// This should only be used by the Workflow component.
type MSPointer struct {
	backend NodeBackend
}

// NewMSPointer creates a new MSPointer instance.
func NewMSPointer(backend NodeBackend) MSPointer {
	return MSPointer{
		backend: backend,
	}
}

// LifecycleState derives the CHASM lifecycle state from the underlying mutable state's execution status.
//
// NOTE: Workflow pause is intentionally reported as Running. Reporting LifecycleStatePaused would cause
// task validation to drop tasks for non-detached sub-components (e.g. Nexus operations) while paused.
// Unknown statuses (including UNSPECIFIED) are also reported as Running so that tasks are not
// invalidated based on a status we cannot interpret.
func (m MSPointer) LifecycleState() LifecycleState {
	switch m.backend.GetExecutionState().GetStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return LifecycleStateCompleted
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return LifecycleStateFailed
	default:
		return LifecycleStateRunning
	}
}

// WorkflowRunTimeout returns the workflow run timeout duration. Returns 0 if no timeout is set.
func (m MSPointer) WorkflowRunTimeout() time.Duration {
	return m.backend.GetExecutionInfo().GetWorkflowRunTimeout().AsDuration()
}

// AddHistoryEvent adds a history event via the underlying mutable state.
func (m MSPointer) AddHistoryEvent(t enumspb.EventType, setAttributes func(*historypb.HistoryEvent)) *historypb.HistoryEvent {
	return m.backend.AddHistoryEvent(t, setAttributes)
}

// HasAnyBufferedEvent returns true if there is at least one buffered event that matches the provided filter.
func (m MSPointer) HasAnyBufferedEvent(filter func(*historypb.HistoryEvent) bool) bool {
	return m.backend.HasAnyBufferedEvent(filter)
}

func (m MSPointer) GenerateEventLoadToken(event *historypb.HistoryEvent) ([]byte, error) {
	return m.backend.GenerateEventLoadToken(event)
}

// LoadHistoryEvent loads a history event from the underlying mutable state using the given token.
func (m MSPointer) LoadHistoryEvent(ctx Context, token []byte) (*historypb.HistoryEvent, error) {
	return m.backend.LoadHistoryEvent(ctx.goContext(), token)
}

// GetNexusCompletion retrieves the Nexus operation completion data for the given request ID from the underlying mutable state.
func (m MSPointer) GetNexusCompletion(ctx Context, requestID string) (nexusrpc.CompleteOperationOptions, error) {
	return m.backend.GetNexusCompletion(ctx.goContext(), requestID)
}

// GetWorkflowTypeName retrieves the workflow type name from the underlying mutable state.
func (m MSPointer) GetWorkflowTypeName() string {
	return m.backend.GetExecutionInfo().GetWorkflowTypeName()
}

// GetNexusUpdateCompletion retrieves the Nexus operation completion data for the given update ID and request ID from the underlying mutable state.
func (m MSPointer) GetNexusUpdateCompletion(ctx Context, updateID string, requestID string) (nexusrpc.CompleteOperationOptions, error) {
	return m.backend.GetNexusUpdateCompletion(ctx.goContext(), updateID, requestID)
}

func (m MSPointer) WorkflowPriority() *commonpb.Priority {
	return m.backend.GetExecutionInfo().GetPriority()
}

func (m MSPointer) WorkflowPaused() bool {
	return m.backend.GetExecutionState().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED
}

// WorkflowActivityAttempt contains execution values needed for history and workflow pause rules.
// These values are read under the workflow lease and must not be mutated by the receiver.
type WorkflowActivityAttempt struct {
	Attempt   int32
	RequestID string
	// StartedTime is nil before a new activity attempt starts. A handoff retry retains it.
	StartedTime *timestamppb.Timestamp
	// TaskStartedTime retains the last pickup, including for force completion during queue wait.
	TaskStartedTime             *timestamppb.Timestamp
	ScheduledTime, CompleteTime *timestamppb.Timestamp
	TaskQueue                   string
	WorkerIdentity              string
	LastFailure                 *failurepb.Failure
	HeartbeatTime               *timestamppb.Timestamp
	HeartbeatDetails            *commonpb.Payloads
}

// WorkflowActivityTaskInfo contains parent-owned data needed to issue a worker task token.
type WorkflowActivityTaskInfo struct {
	ActivityID            string
	CancelRequested       bool
	StartedClock          *clockspb.VectorClock
	Version, StartVersion int64
}

// WorkflowActivityEvent projects a child execution boundary into the existing workflow history stack.
type WorkflowActivityEvent struct {
	ScheduledEventID       int64
	Type                   enumspb.EventType
	Identity               string
	Attempt                WorkflowActivityAttempt
	WorkerControlTaskQueue string
	Result                 *commonpb.Payloads
	Failure                *failurepb.Failure
	RetryState             enumspb.RetryState
	// SyntheticStart attributes the start of a force-completed activity to Identity.
	SyntheticStart bool
	// False for command cancellation, whose handler owns workflow-task scheduling.
	CreateWorkflowTask bool
}

func (m MSPointer) PrepareWorkflowActivity(
	ctx Context,
	scheduledEventID int64,
	attempt WorkflowActivityAttempt,
) (bool, error) {
	return m.backend.PrepareWorkflowActivity(ctx.goContext(), scheduledEventID, attempt)
}

// RecordWorkflowActivityEvent records the activity event under the workflow's current transaction.
func (m MSPointer) RecordWorkflowActivityEvent(ctx Context, event WorkflowActivityEvent) error {
	return m.backend.RecordWorkflowActivityEvent(ctx.goContext(), event)
}

// WorkflowActivityInfo returns parent-owned worker task metadata under the workflow lease.
func (m MSPointer) WorkflowActivityInfo(scheduledEventID int64) (WorkflowActivityTaskInfo, error) {
	return m.backend.WorkflowActivityInfo(scheduledEventID)
}

func (m MSPointer) RecordWorkflowActivityHandoff(ctx Context, token *tokenspb.Task) (metrics.Handler, bool, error) {
	return m.backend.RecordWorkflowActivityHandoff(ctx.goContext(), token)
}

func (m MSPointer) RetainWorkflowActivityFailure(
	scheduledEventID int64,
	previous, failure *failurepb.Failure,
) (*failurepb.Failure, error) {
	return m.backend.RetainWorkflowActivityFailure(scheduledEventID, previous, failure)
}
