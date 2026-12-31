//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination mutable_state_mock.go

package interfaces

import (
	"context"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workerpb "go.temporal.io/api/worker/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/historybuilder"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow/update"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// StickyClearReason is why a caller clears the workflow's sticky queue. It decides whether a binding to a multi-session
// worker is released. A workflow not bound to a session worker is always cleared. A binding to a single-session worker
// is released only when Matching refuses the workflow's task: the worker is assigned to another workflow, or it is no
// longer on the workflow's target version (to be handled with versioning and sessions, MTC-934).
type StickyClearReason int

const (
	// StickyClearForWorkflowTaskFailure means the workflow task on the sticky worker failed or timed out, including a
	// speculative task. The bound worker is still the right one, so its binding is kept.
	StickyClearForWorkflowTaskFailure StickyClearReason = iota
	// StickyClearForCacheDisabled means the worker completed a task without sticky attributes. It has no cache, but it
	// is still the bound worker, so its binding is kept.
	StickyClearForCacheDisabled
	// StickyClearForStateRebuild means this cluster's copy of the workflow was rebuilt from history or replicated from
	// the active cluster. Stickiness is local to the cluster that recorded it, so it is dropped here, but the binding is
	// part of the workflow's state and is kept.
	StickyClearForStateRebuild
	// StickyClearForStartedOffStickyQueue means a worker started the task from a queue other than the sticky queue, so
	// the sticky worker did not take it. A workflow bound to a session worker never gets here: such a start is
	// rejected, since a dead bound worker unbinds the workflow first.
	StickyClearForStartedOffStickyQueue
	// StickyClearForBoundWorkerLost means the workflow's bound session worker no longer serves it: a worker
	// without sessions started one of its tasks, or the bound worker is gone. The binding is released; the caller
	// reschedules the pending work.
	StickyClearForBoundWorkerLost
	// StickyClearForVersioning means the workflow moves to another deployment version or build ID; the bound worker may
	// be on the old one, so the binding is released. A worker on the new version binds the workflow when it starts its
	// next workflow task.
	StickyClearForVersioning
	// StickyClearForResetStickyTaskQueue means the ResetStickyTaskQueue API was called. The API refuses a workflow bound
	// to a session worker, so this clear only touches ordinary stickiness.
	StickyClearForResetStickyTaskQueue
	// StickyClearForWorkflowClose means the workflow closed. A multi-session binding is released; a single-session binding
	// is kept, so queries still reach its worker.
	StickyClearForWorkflowClose
)

type RetryActivityOptions struct {
	FailureTime time.Time
}

type RetryActivityOption func(*RetryActivityOptions)

// WithFailureTime anchors the retry backoff and expiration check at failureTime instead of the current time.
func WithFailureTime(failureTime time.Time) RetryActivityOption {
	return func(o *RetryActivityOptions) {
		o.FailureTime = failureTime
	}
}

type (
	ActivityUpdater func(*persistencespb.ActivityInfo, MutableState) error

	MutableState interface {
		AddHistoryEvent(t enumspb.EventType, setAttributes func(*historypb.HistoryEvent)) *historypb.HistoryEvent
		GenerateEventLoadToken(event *historypb.HistoryEvent) ([]byte, error)
		SetReplayEventBatchID(batchID int64)
		LoadHistoryEvent(ctx context.Context, token []byte) (*historypb.HistoryEvent, error)

		AddActivityTaskCancelRequestedEvent(int64, int64, string) (*historypb.HistoryEvent, *persistencespb.ActivityInfo, error)
		AddActivityTaskCanceledEvent(int64, int64, int64, *commonpb.Payloads, string) (*historypb.HistoryEvent, error)
		AddLocalExecutionActivityTaskCanceledEvent(int64, int64, int64, *commonpb.Payloads, string, time.Time) (*historypb.HistoryEvent, error)
		AddWorkerCommandsTasks(commands []*workerpb.WorkerCommand, controlQueue string) error
		GenerateActivityCancelCommandsForClose() error
		GenerateActivityTask(scheduledEventID int64) error
		AddActivityTaskCompletedEvent(int64, int64, *workflowservice.RespondActivityTaskCompletedRequest) (*historypb.HistoryEvent, error)
		AddLocalExecutionActivityTaskCompletedEvent(int64, int64, *workflowservice.RespondActivityTaskCompletedRequest, time.Time) (*historypb.HistoryEvent, error)
		AddActivityTaskFailedEvent(int64, int64, *failurepb.Failure, enumspb.RetryState, string, *commonpb.WorkerVersionStamp) (*historypb.HistoryEvent, error)
		AddLocalExecutionActivityTaskFailedEvent(int64, int64, *failurepb.Failure, enumspb.RetryState, string, time.Time) (*historypb.HistoryEvent, error)
		AddActivityTaskScheduledEvent(int64, *commandpb.ScheduleActivityTaskCommandAttributes, bool) (*historypb.HistoryEvent, *persistencespb.ActivityInfo, error)
		AddLocalExecutionActivityTaskScheduledEvent(int64, *commandpb.ScheduleActivityTaskCommandAttributes, time.Time) (*historypb.HistoryEvent, *persistencespb.ActivityInfo, error)
		AddActivityTaskStartedEvent(
			*persistencespb.ActivityInfo,
			int64,
			string,
			string,
			*commonpb.WorkerVersionStamp,
			*deploymentpb.Deployment,
			*taskqueuespb.BuildIdRedirectInfo,
			string, // workerControlTaskQueue
			*clockspb.VectorClock, // startedClock
		) (*historypb.HistoryEvent, error)
		AddLocalExecutionActivityTaskStartedEvent(
			*persistencespb.ActivityInfo,
			string, // requestID
			string, // identity
			*commonpb.WorkerVersionStamp,
			string, // workerControlTaskQueue
			*clockspb.VectorClock, // startedClock
			time.Time, // eventTime
		) (*historypb.HistoryEvent, error)
		AddActivityTaskTimedOutEvent(int64, int64, *failurepb.Failure, enumspb.RetryState) (*historypb.HistoryEvent, error)
		AddLocalExecutionActivityTaskTimedOutEvent(int64, int64, *failurepb.Failure, enumspb.RetryState, time.Time) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionCanceledEvent(int64, *commonpb.WorkflowExecution, *historypb.WorkflowExecutionCanceledEventAttributes) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionCompletedEvent(int64, *commonpb.WorkflowExecution, *historypb.WorkflowExecutionCompletedEventAttributes) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionFailedEvent(int64, *commonpb.WorkflowExecution, *historypb.WorkflowExecutionFailedEventAttributes) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionStartedEvent(*commonpb.WorkflowExecution, *commonpb.WorkflowType, int64, *commonpb.Header, *clockspb.VectorClock) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionTerminatedEvent(int64, *commonpb.WorkflowExecution) (*historypb.HistoryEvent, error)
		AddChildWorkflowExecutionTimedOutEvent(int64, *commonpb.WorkflowExecution, *historypb.WorkflowExecutionTimedOutEventAttributes) (*historypb.HistoryEvent, error)
		AddCompletedWorkflowEvent(int64, *commandpb.CompleteWorkflowExecutionCommandAttributes, string) (*historypb.HistoryEvent, error)
		AddContinueAsNewEvent(context.Context, int64, namespace.Name, *commandpb.ContinueAsNewWorkflowExecutionCommandAttributes, worker_versioning.IsWFTaskQueueInVersionDetector) (*historypb.HistoryEvent, MutableState, error)
		AddWorkflowTaskCompletedEvent(*WorkflowTaskInfo, *workflowservice.RespondWorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits) (*historypb.HistoryEvent, error)
		AddWorkflowTaskFailedEvent(workflowTask *WorkflowTaskInfo, cause enumspb.WorkflowTaskFailedCause, failure *failurepb.Failure, identity string, versioningStamp *commonpb.WorkerVersionStamp, binChecksum, baseRunID, newRunID string, forkEventVersion int64) (*historypb.HistoryEvent, error)
		AddWorkflowTaskScheduleToStartTimeoutEvent(workflowTask *WorkflowTaskInfo) (*historypb.HistoryEvent, error)
		AddFirstWorkflowTaskScheduled(parentClock *clockspb.VectorClock, event *historypb.HistoryEvent, bypassTaskGeneration bool) (int64, error)
		AddWorkflowTaskScheduledEvent(bypassTaskGeneration bool, workflowTaskType enumsspb.WorkflowTaskType) (*WorkflowTaskInfo, error)
		AddWorkflowTaskScheduledEventAsHeartbeat(bypassTaskGeneration bool, originalScheduledTimestamp *timestamppb.Timestamp, workflowTaskType enumsspb.WorkflowTaskType) (*WorkflowTaskInfo, error)
		// AddWorkflowTaskStartedEvent records sessionInfo, the workflow's binding once this task started, on the event.
		AddWorkflowTaskStartedEvent(int64, string, *taskqueuepb.TaskQueue, string, *commonpb.WorkerVersionStamp, *taskqueuespb.BuildIdRedirectInfo, update.Registry, bool, *deploymentpb.WorkerDeploymentVersion, int64, string, *sessionpb.SessionInfo) (*historypb.HistoryEvent, *WorkflowTaskInfo, error)
		AddWorkflowTaskTimedOutEvent(workflowTask *WorkflowTaskInfo) (*historypb.HistoryEvent, error)
		AddExternalWorkflowExecutionCancelRequested(int64, namespace.Name, namespace.ID, string, string) (*historypb.HistoryEvent, error)
		AddExternalWorkflowExecutionSignaled(int64, namespace.Name, namespace.ID, string, string, string) (*historypb.HistoryEvent, error)
		AddFailWorkflowEvent(int64, enumspb.RetryState, *commandpb.FailWorkflowExecutionCommandAttributes, string) (*historypb.HistoryEvent, error)
		AddRecordMarkerEvent(int64, *commandpb.RecordMarkerCommandAttributes) (*historypb.HistoryEvent, error)
		AddRequestCancelExternalWorkflowExecutionFailedEvent(int64, namespace.Name, namespace.ID, string, string, enumspb.CancelExternalWorkflowExecutionFailedCause) (*historypb.HistoryEvent, error)
		AddRequestCancelExternalWorkflowExecutionInitiatedEvent(int64, string, *commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes, namespace.ID) (*historypb.HistoryEvent, *persistencespb.RequestCancelInfo, error)
		AddSignalExternalWorkflowExecutionFailedEvent(int64, namespace.Name, namespace.ID, string, string, string, enumspb.SignalExternalWorkflowExecutionFailedCause) (*historypb.HistoryEvent, error)
		AddSignalExternalWorkflowExecutionInitiatedEvent(int64, string, *commandpb.SignalExternalWorkflowExecutionCommandAttributes, namespace.ID) (*historypb.HistoryEvent, *persistencespb.SignalInfo, error)
		AddSignalRequested(requestID string)
		AddStartChildWorkflowExecutionFailedEvent(int64, enumspb.StartChildWorkflowExecutionFailedCause, *historypb.StartChildWorkflowExecutionInitiatedEventAttributes) (*historypb.HistoryEvent, error)
		AddStartChildWorkflowExecutionInitiatedEvent(int64, *commandpb.StartChildWorkflowExecutionCommandAttributes, namespace.ID) (*historypb.HistoryEvent, *persistencespb.ChildExecutionInfo, error)
		AddTimeoutWorkflowEvent(enumspb.RetryState, string) (*historypb.HistoryEvent, error)
		AddTimerCanceledEvent(int64, *commandpb.CancelTimerCommandAttributes, string) (*historypb.HistoryEvent, error)
		AddTimerFiredEvent(string) (*historypb.HistoryEvent, error)
		AddLocalExecutionTimerFiredEvent(string, time.Time) (*historypb.HistoryEvent, error)
		AddTimerStartedEvent(int64, *commandpb.StartTimerCommandAttributes) (*historypb.HistoryEvent, *persistencespb.TimerInfo, error)
		AddLocalExecutionTimerStartedEvent(int64, *commandpb.StartTimerCommandAttributes, time.Time) (*historypb.HistoryEvent, *persistencespb.TimerInfo, error)
		AddUpsertWorkflowSearchAttributesEvent(int64, *commandpb.UpsertWorkflowSearchAttributesCommandAttributes) (*historypb.HistoryEvent, error)
		AddWorkflowPropertiesModifiedEvent(int64, *commandpb.ModifyWorkflowPropertiesCommandAttributes) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionCancelRequestedEvent(*historyservice.RequestCancelWorkflowExecutionRequest) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionCanceledEvent(int64, *commandpb.CancelWorkflowExecutionCommandAttributes) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionSignaled(
			signalName string,
			input *commonpb.Payloads,
			identity string,
			header *commonpb.Header,
			requestID string,
			links []*commonpb.Link,
		) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionSignaledEvent(
			signalName string,
			input *commonpb.Payloads,
			identity string,
			header *commonpb.Header,
			externalWorkflowExecution *commonpb.WorkflowExecution,
			requestID string,
			links []*commonpb.Link,
		) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionStartedEvent(*commonpb.WorkflowExecution, *historyservice.StartWorkflowExecutionRequest) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionStartedEventWithOptions(*commonpb.WorkflowExecution, *historyservice.StartWorkflowExecutionRequest, *workflowpb.ResetPoints, string, string) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionTerminatedEvent(reason string, details *commonpb.Payloads, identity string, deleteAfterTerminate bool, links []*commonpb.Link) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionOptionsUpdatedEvent(
			versioningOverride *workflowpb.VersioningOverride,
			unsetVersioningOverride bool,
			attachRequestID string,
			attachCompletionCallbacks []*commonpb.Callback,
			links []*commonpb.Link,
			identity string,
			priority *commonpb.Priority,
			timeSkippingConfig *commonpb.TimeSkippingConfig,
			timeSkippingConfigUpdated bool,
			workflowUpdateOptions []*historypb.WorkflowExecutionOptionsUpdatedEventAttributes_WorkflowUpdateOptionsUpdate,
		) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionUpdateAcceptedEvent(updateID string, acceptedRequestMessageID string, acceptedRequestSequencingEventID int64, acceptedRequest *updatepb.Request) (*historypb.HistoryEvent, error)
		AddWorkflowExecutionUpdateCompletedEvent(acceptedEventID int64, updResp *updatepb.Response) (*historypb.HistoryEvent, error)
		RejectWorkflowExecutionUpdate(updateID string, failure *failurepb.Failure) error
		AddWorkflowExecutionUpdateAdmittedEvent(request *updatepb.Request, origin enumspb.UpdateAdmittedEventOrigin) (*historypb.HistoryEvent, error)
		// ValidateCallbackAddition checks that attaching the given completion callbacks would not
		// breach the execution's aggregate callback limits. Callbacks are validated only by the
		// request handlers that introduce them, never where they are attached:
		//   - api.NewWorkflowWithSignal, for every workflow start
		//   - startworkflow, for callbacks attached to an existing workflow on conflict
		//   - updateworkflow, for an Update's callbacks, before it is sent to a worker
		// inFlight holds the callbacks of Updates admitted but not yet accepted, which must be
		// reserved against the limits; see update.Registry.InFlightCallbacks.
		ValidateCallbackAddition(inFlight []chasmworkflow.CallbackAddition, addition chasmworkflow.CallbackAddition) error
		ApplyWorkflowExecutionUpdateAdmittedEvent(event *historypb.HistoryEvent, batchId int64) error
		VisitUpdates(visitor func(updID string, updInfo *persistencespb.UpdateInfo))
		GetCompletedUpdate(ctx context.Context, updateID string) (*historypb.WorkflowExecutionUpdateCompletedEventAttributes, error)
		GetUpdateNexusSerializationContext(updateID string) *nexuspb.PropagatedSerializationContext
		CheckResettable() error
		// UpdateResetRunID saves the runID that resulted when this execution was reset.
		UpdateResetRunID(runID string)
		// IsResetRun returns true if this run is result of a reset operation.
		IsResetRun() bool
		SetChildrenInitializedPostResetPoint(children map[string]*persistencespb.ResetChildInfo)
		GetChildrenInitializedPostResetPoint() map[string]*persistencespb.ResetChildInfo
		AttachRequestID(requestID string, eventType enumspb.EventType, eventID int64)
		// AttachChasmRequestID records a request ID attached by the CHASM framework for
		// UpdateComponent idempotency. Such entries are sweepable (oldest-first) at transaction close.
		AttachChasmRequestID(requestID string)

		CloneToProto() *persistencespb.WorkflowMutableState
		RetryActivity(ai *persistencespb.ActivityInfo, failure *failurepb.Failure, opts ...RetryActivityOption) (enumspb.RetryState, error)
		RecordLastActivityCompleteTime(ai *persistencespb.ActivityInfo)
		RegenerateActivityRetryTask(ai *persistencespb.ActivityInfo, newScheduledTime time.Time) error
		GetTransientWorkflowTaskInfo(workflowTask *WorkflowTaskInfo, identity string) *historyspb.TransientWorkflowTaskInfo
		DeleteSignalRequested(requestID string)
		FlushBufferedEvents()
		GetWorkflowKey() definition.WorkflowKey
		GetActivityByActivityID(string) (*persistencespb.ActivityInfo, bool)
		GetActivityInfo(int64) (*persistencespb.ActivityInfo, bool)
		GetActivityInfoWithTimerHeartbeat(scheduledEventID int64) (*persistencespb.ActivityInfo, time.Time, bool)
		GetActivityType(context.Context, *persistencespb.ActivityInfo) (*commonpb.ActivityType, error)
		GetActivityScheduledEvent(context.Context, int64) (*historypb.HistoryEvent, error)
		GetRequesteCancelExternalInitiatedEvent(context.Context, int64) (*historypb.HistoryEvent, error)
		GetChildExecutionInfo(int64) (*persistencespb.ChildExecutionInfo, bool)
		GetChildExecutionInitiatedEvent(context.Context, int64) (*historypb.HistoryEvent, error)
		GetCompletionEvent(context.Context) (*historypb.HistoryEvent, error)
		GetWorkflowCloseTime(ctx context.Context) (time.Time, error)
		GetWorkflowExecutionDuration(ctx context.Context) (time.Duration, error)
		GetWorkflowTaskByID(scheduledEventID int64) *WorkflowTaskInfo
		GetNamespaceEntry() *namespace.Namespace
		GetStartEvent(context.Context) (*historypb.HistoryEvent, error)
		GetSignalExternalInitiatedEvent(context.Context, int64) (*historypb.HistoryEvent, error)
		GetFirstRunID(ctx context.Context) (string, error)
		GetCurrentBranchToken() ([]byte, error)
		GetCurrentVersion() int64
		GetStartVersion() (int64, error)
		GetCloseVersion() (int64, error)
		GetLastWriteVersion() (int64, error)
		GetLastEventVersion() (int64, error)
		GetExecutionInfo() *persistencespb.WorkflowExecutionInfo
		GetExecutionState() *persistencespb.WorkflowExecutionState
		GetStartedWorkflowTask() *WorkflowTaskInfo
		GetPendingWorkflowTask() *WorkflowTaskInfo
		GetLastFirstEventIDTxnID() (int64, int64)
		GetNextEventID() int64
		GetLastCompletedWorkflowTaskStartedEventId() int64
		GetPendingActivityInfos() map[int64]*persistencespb.ActivityInfo
		GetPendingTimerInfos() map[string]*persistencespb.TimerInfo
		GetPendingChildExecutionInfos() map[int64]*persistencespb.ChildExecutionInfo
		GetPendingChildIds() map[int64]struct{}
		GetPendingRequestCancelExternalInfos() map[int64]*persistencespb.RequestCancelInfo
		GetPendingSignalExternalInfos() map[int64]*persistencespb.SignalInfo
		GetPendingSignalRequestedIds() []string
		GetRequestCancelInfo(int64) (*persistencespb.RequestCancelInfo, bool)
		GetRetryBackoffDuration(failure *failurepb.Failure) (time.Duration, enumspb.RetryState)
		GetCronBackoffDuration() time.Duration
		GetSignalInfo(int64) (*persistencespb.SignalInfo, bool)
		GetUserTimerInfoByEventID(int64) (*persistencespb.TimerInfo, bool)
		GetUserTimerInfo(string) (*persistencespb.TimerInfo, bool)
		GetWorkflowType() *commonpb.WorkflowType
		GetWorkflowStateStatus() (enumsspb.WorkflowExecutionState, enumspb.WorkflowExecutionStatus)
		GetQueryRegistry() QueryRegistry
		GetBaseWorkflowInfo() *workflowspb.BaseExecutionInfo
		GetAssignedBuildId() string
		GetInheritedBuildId() string
		GetMostRecentWorkerVersionStamp() *commonpb.WorkerVersionStamp
		IsTransientWorkflowTask() bool
		ClearTransientWorkflowTask() error
		HasBufferedEvents() bool
		HasAnyBufferedEvent(filter historybuilder.BufferedEventFilter) bool
		NumBufferedEvents() int
		HasStartedWorkflowTask() bool
		HasParentExecution() bool
		HasPendingWorkflowTask() bool
		HadOrHasWorkflowTask() bool
		IsCancelRequested() bool
		IsWorkflowCloseAttempted() bool
		IsCurrentWorkflowGuaranteed() bool
		IsNonCurrentWorkflowGuaranteed() (bool, error)
		IsSignalRequested(requestID string) bool
		GetApproximatePersistedSize() int

		CurrentTaskQueue() *taskqueuepb.TaskQueue
		BindExclusiveWorker(stableIdentity string) error
		SetStickyTaskQueue(name string, scheduleToStartTimeout *durationpb.Duration) error
		// ClearStickyTaskQueue clears the workflow's sticky queue for reason and reports whether it did.
		ClearStickyTaskQueue(reason StickyClearReason) bool
		IsStickyTaskQueueSet() bool
		SessionWorkerQueue() string
		// HasPendingSessionActivities reports whether any pending activity follows the workflow's session.
		HasPendingSessionActivities() bool
		// HasExclusiveBinding reports whether the workflow is bound to a single-session worker.
		HasExclusiveBinding() bool
		// SessionInfo returns the workflow's binding in the shape recorded on history events, or nil if it is not bound.
		SessionInfo() *sessionpb.SessionInfo
		// ApplySessionInfo sets the workflow's binding from a replayed history event.
		ApplySessionInfo(info *sessionpb.SessionInfo) error
		UpdateWorkerBinding(options *sessionpb.WorkerSessionOptions, workerInstanceKey string) (bool, error)
		TaskQueueScheduleToStartTimeout(name string) (*taskqueuepb.TaskQueue, *durationpb.Duration)

		IsWorkflowExecutionRunning() bool
		AddWorkflowExecutionPausedEvent(identity string, reason string, requestID string) (*historypb.HistoryEvent, error)
		ApplyWorkflowExecutionPausedEvent(event *historypb.HistoryEvent) error
		AddWorkflowExecutionUnpausedEvent(identity string, reason string, requestID string) (*historypb.HistoryEvent, error)
		ApplyWorkflowExecutionUnpausedEvent(event *historypb.HistoryEvent) error
		IsWorkflowExecutionStatusPaused() bool
		IsResourceDuplicated(resourceDedupKey definition.DeduplicationID) bool
		IsWorkflowPendingOnWorkflowTaskBackoff() bool
		UpdateDuplicatedResource(resourceDedupKey definition.DeduplicationID)
		UpdateActivityInfo(*historyservice.ActivitySyncInfo, bool) error
		ApplyMutation(mutation *persistencespb.WorkflowMutableStateMutation) error
		ApplySnapshot(snapshot *persistencespb.WorkflowMutableState) error
		ApplyActivityTaskCancelRequestedEvent(*historypb.HistoryEvent) error
		ApplyActivityTaskCanceledEvent(*historypb.HistoryEvent) error
		ApplyActivityTaskCompletedEvent(*historypb.HistoryEvent) error
		ApplyActivityTaskFailedEvent(*historypb.HistoryEvent) error
		ApplyActivityTaskScheduledEvent(int64, *historypb.HistoryEvent) (*persistencespb.ActivityInfo, error)
		ApplyActivityTaskStartedEvent(*historypb.HistoryEvent) error
		ApplyActivityTaskTimedOutEvent(*historypb.HistoryEvent) error
		ApplyChildWorkflowExecutionCanceledEvent(*historypb.HistoryEvent) error
		ApplyChildWorkflowExecutionCompletedEvent(*historypb.HistoryEvent) error
		ApplyChildWorkflowExecutionFailedEvent(*historypb.HistoryEvent) error
		ApplyChildWorkflowExecutionStartedEvent(*historypb.HistoryEvent, *clockspb.VectorClock) error
		ApplyChildWorkflowExecutionTerminatedEvent(*historypb.HistoryEvent) error
		ApplyChildWorkflowExecutionTimedOutEvent(*historypb.HistoryEvent) error
		ApplyWorkflowTaskCompletedEvent(*historypb.HistoryEvent) error
		ApplyWorkflowTaskFailedEvent() error
		ApplyWorkflowTaskScheduledEvent(int64, int64, *taskqueuepb.TaskQueue, *durationpb.Duration, int32, *timestamppb.Timestamp, *timestamppb.Timestamp, enumsspb.WorkflowTaskType) (*WorkflowTaskInfo, error)
		ApplyWorkflowTaskStartedEvent(*WorkflowTaskInfo, int64, int64, int64, string, time.Time, bool, int64, *commonpb.WorkerVersionStamp, int64, []enumspb.SuggestContinueAsNewReason, bool) (*WorkflowTaskInfo, error)
		ApplyWorkflowTaskTimedOutEvent(enumspb.TimeoutType) error
		ApplyExternalWorkflowExecutionCancelRequested(*historypb.HistoryEvent) error
		ApplyExternalWorkflowExecutionSignaled(*historypb.HistoryEvent) error
		ApplyRequestCancelExternalWorkflowExecutionFailedEvent(*historypb.HistoryEvent) error
		ApplyRequestCancelExternalWorkflowExecutionInitiatedEvent(int64, *historypb.HistoryEvent, string) (*persistencespb.RequestCancelInfo, error)
		ApplySignalExternalWorkflowExecutionFailedEvent(*historypb.HistoryEvent) error
		ApplySignalExternalWorkflowExecutionInitiatedEvent(int64, *historypb.HistoryEvent, string) (*persistencespb.SignalInfo, error)
		ApplyStartChildWorkflowExecutionFailedEvent(*historypb.HistoryEvent) error
		ApplyStartChildWorkflowExecutionInitiatedEvent(int64, *historypb.HistoryEvent) (*persistencespb.ChildExecutionInfo, error)
		ApplyTimerCanceledEvent(*historypb.HistoryEvent) error
		ApplyTimerFiredEvent(*historypb.HistoryEvent) error
		ApplyTimerStartedEvent(*historypb.HistoryEvent) (*persistencespb.TimerInfo, error)
		ApplyTransientWorkflowTaskScheduled() (*WorkflowTaskInfo, error)
		ApplyWorkflowPropertiesModifiedEvent(*historypb.HistoryEvent)
		ApplyUpsertWorkflowSearchAttributesEvent(*historypb.HistoryEvent)
		ApplyWorkflowExecutionCancelRequestedEvent(*historypb.HistoryEvent) error
		ApplyWorkflowExecutionCanceledEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionCompletedEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionContinuedAsNewEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionFailedEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionSignaled(*historypb.HistoryEvent) error
		ApplyWorkflowExecutionStartedEvent(*clockspb.VectorClock, *commonpb.WorkflowExecution, string, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionTerminatedEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionOptionsUpdatedEvent(event *historypb.HistoryEvent) error
		ApplyWorkflowExecutionTimedoutEvent(int64, *historypb.HistoryEvent) error
		ApplyWorkflowExecutionUpdateAcceptedEvent(*historypb.HistoryEvent) error
		ApplyWorkflowExecutionUpdateCompletedEvent(event *historypb.HistoryEvent, batchID int64) error
		SetCurrentBranchToken(branchToken []byte) error
		SetHistoryBuilder(hBuilder *historybuilder.HistoryBuilder)
		SetHistoryTree(executionTimeout *durationpb.Duration, runTimeout *durationpb.Duration, treeID string) error
		SetBaseWorkflow(
			baseRunID string,
			baseRunLowestCommonAncestorEventID int64,
			baseRunLowestCommonAncestorEventVersion int64,
		)
		UpdateActivity(int64, ActivityUpdater) error
		UpdateActivityTaskStatusWithTimerHeartbeat(scheduleEventId int64, timerTaskStatus int32, heartbeatTimeoutVisibility *time.Time) error
		UpdateActivityProgress(ai *persistencespb.ActivityInfo, request *workflowservice.RecordActivityTaskHeartbeatRequest)
		UpdateUserTimer(*persistencespb.TimerInfo) error
		UpdateUserTimerTaskStatus(timerId string, status int64) error
		UpdateCurrentVersion(version int64, forceUpdate bool) error
		UpdateWorkflowStateStatus(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error)
		UpdateBuildIdAssignment(buildId string) error
		ApplyBuildIdRedirect(startingTaskScheduledEventId int64, buildId string, redirectCounter int64) error
		RefreshExpirationTimeoutTask(ctx context.Context) error
		SetContextMetadata(context.Context)

		GetHistorySize() int64
		AddHistorySize(size int64)
		// CurrentStorageUsage returns this cluster's storage usage as of now, including the interval since
		// its last closed transaction that is not accrued yet. It does not modify the mutable state.
		CurrentStorageUsage() *persistencespb.StorageUsage

		GetExternalPayloadSize() int64
		AddExternalPayloadSize(size int64)

		GetExternalPayloadCount() int64
		AddExternalPayloadCount(count int64)

		// AddTasks adds tasks to the mutable state.
		// For scheduled tasks (any CategoryTypeScheduled — e.g. timer, archival), if time has been
		// skipped (i.e. the virtual time of this mutable state is ahead of wall-clock time), the
		// scheduled time of the task is adjusted to wall-clock time, as the dispatch queues run
		// against wall-clock time.
		AddTasks(tasks ...tasks.Task)
		PopTasks() map[tasks.Category][]tasks.Task
		DeletePhysicalCHASMPureTasks(maxLogicalScheduledTime time.Time)

		SetUpdateCondition(int64, int64)
		GetUpdateCondition() (int64, int64)

		// SetSpeculativeWorkflowTaskTimeoutTask submits the task to the shard's in-memory
		// scheduled queue, replacing any prior speculative timeout. VisibilityTimestamp must be
		// in virtual time; it is converted to wall-clock before scheduling.
		SetSpeculativeWorkflowTaskTimeoutTask(task *tasks.WorkflowTaskTimeoutTask) error
		CheckSpeculativeWorkflowTaskTimeoutTask(task *tasks.WorkflowTaskTimeoutTask) bool
		RemoveSpeculativeWorkflowTaskTimeoutTask()
		RemoveDueChasmMemoryTimers(fired *tasks.ChasmMemoryTimerTask)

		SetWorkflowTaskScheduleToStartTimeoutTask(task *tasks.WorkflowTaskTimeoutTask)
		SetWorkflowTaskStartToCloseTimeoutTask(task *tasks.WorkflowTaskTimeoutTask)
		GetWorkflowTaskScheduleToStartTimeoutTask() *tasks.WorkflowTaskTimeoutTask
		GetWorkflowTaskStartToCloseTimeoutTask() *tasks.WorkflowTaskTimeoutTask

		IsDirty() bool
		ValidateChasmSpeculativeTransition() error
		IsTransitionHistoryEnabled() bool
		// StartTransaction sets up the mutable state for transacting.
		StartTransaction(entry *namespace.Namespace) (bool, error)
		// CloseTransactionAsMutation closes the mutable state transaction (different from DB transaction) and prepares the whole state mutation to be persisted and bumps the DBRecordVersion.
		// You should ideally not make any changes to the mutable state after this call.
		CloseTransactionAsMutation(ctx context.Context, transactionPolicy TransactionPolicy) (*persistence.WorkflowMutation, []*persistence.WorkflowEvents, error)
		// CloseTransactionIfClean closes the transaction of a non-workflow execution without anything to persist, if it
		// only changed ephemeral CHASM components or didn't change anything. It returns false, leaving the transaction
		// open, if anything has to be persisted, in which case the transaction must be closed and persisted as usual.
		// With verifyOnly, it always returns false, and closing a transaction it judged clean reports a failed assertion
		// if the close persists anything that skipping the transaction would have dropped.
		CloseTransactionIfClean(verifyOnly bool) (bool, error)
		// CloseTransactionAsSnapshot closes the mutable state transaction (different from DB transaction) and prepares the current snapshot of the state to be persisted and bumps the DBRecordVersion.
		// You should ideally not make any changes to the mutable state after this call.
		CloseTransactionAsSnapshot(ctx context.Context, transactionPolicy TransactionPolicy) (*persistence.WorkflowSnapshot, []*persistence.WorkflowEvents, error)
		UpdateLastRunningClock([]*persistence.WorkflowEvents) (*persistencespb.WorkflowExecutionInfo, []*persistence.WorkflowEvents, error)
		GenerateMigrationTasks(targetClusters []string) ([]tasks.Task, int64, error)

		// ContinueAsNewMinBackoff calculate minimal backoff for next ContinueAsNew run.
		// Input backoffDuration is current backoff for next run.
		// If current backoff comply with minimal ContinueAsNew interval requirement, current backoff will be returned.
		// Current backoff could be nil which means it does not have a backoff.
		ContinueAsNewMinBackoff(backoffDuration *durationpb.Duration) *durationpb.Duration
		HasCompletedAnyWorkflowTask() bool

		HSM() *hsm.Node

		IsWorkflow() bool
		ChasmTree() ChasmTree
		ChasmEnabled() bool
		StoresUpdateCallbacksInChasm() bool
		ChasmSignalBacklinksEnabled() bool
		ChasmWorkflowComponent(ctx context.Context) (*chasmworkflow.Workflow, chasm.MutableContext, error)
		ChasmWorkflowComponentReadOnly(ctx context.Context) (*chasmworkflow.Workflow, chasm.Context, error)

		// NextTransitionCount returns the next state transition count from the state transition history.
		// If state transition history is empty (e.g. when disabled or fresh mutable state), returns 0.
		NextTransitionCount() int64

		InitTransitionHistory()

		ShouldResetActivityTimerTaskMask(current, incoming *persistencespb.ActivityInfo) bool
		// GetEffectiveDeployment returns the effective deployment in the following order:
		//  1. DeploymentVersionTransition.Deployment: this is returned when the wf is transitioning to a
		//     new deployment
		//  2. VersioningOverride target: this is returned when user has set a PINNED override or
		//     pending one-time move, either at wf start time or later via UpdateWorkflowExecutionOptions.
		//  3. Deployment: this is returned when there is no transition and no override (the most
		//     common case). Deployment is set based on the worker-sent deployment in the latest WFT
		//     completion. Exception: if Deployment is set but the workflow's effective behavior is
		//     UNSPECIFIED, it means the workflow is unversioned, so effective deployment will be nil.
		// Note: Deployment objects are immutable, never change their fields.
		GetEffectiveDeployment() *deploymentpb.Deployment
		// GetEffectiveVersioningBehavior returns the effective versioning behavior in the following
		// order:
		//  1. DeploymentVersionTransition: if there is a transition, then effective behavior is AUTO_UPGRADE.
		//  2. VersioningOverride behavior: this is returned when user has set a behavior override
		//     or pending one-time move at wf start time, or later via UpdateWorkflowExecutionOptions.
		//  3. Behavior: this is returned when there is no override (most common case). Behavior is
		//     set based on the worker-sent deployment in the latest WFT completion.
		GetEffectiveVersioningBehavior() enumspb.VersioningBehavior
		GetDeploymentTransition() *workflowpb.DeploymentTransition
		// StartDeploymentTransition starts a transition to the given deployment which must be
		// different from workflows effective deployment. Will fail if the workflow is pinned.
		// Starting a new transition replaces current transition, if present, without rescheduling
		// activities.
		// If there is a pending workflow task that is not started yet, it'll be rescheduled after
		// transition start.
		StartDeploymentTransition(deployment *deploymentpb.Deployment, revisionNumber int64) error
		GetVersioningRevisionNumber() int64
		SetVersioningRevisionNumber(revisionNumber int64)
		GetShouldUseRampingVersion() bool

		AddReapplyCandidateEvent(event *historypb.HistoryEvent)
		GetReapplyCandidateEvents() []*historypb.HistoryEvent

		CurrentVersionedTransition() *persistencespb.VersionedTransition

		DeleteSubStateMachine(path *persistencespb.StateMachinePath) error
		IsSubStateMachineDeleted() bool

		HasRequestID(requestID string) bool
		SetSuccessorRunID(runID string)

		// Now returns the current logical time of the mutable state, which may be ahead of
		// physical time if time skipping has happened.
		Now() time.Time
		// ToPhysicalTimeWithCurrentTimeSkippingOffset converts logical time to physical time by subtracting
		// the current accumulated skipped duration. Zero time is returned unchanged.
		// It cannot recover the physical time at which a past logical timestamp was generated.
		ToPhysicalTimeWithCurrentTimeSkippingOffset(logicalTime time.Time) time.Time
		// ToLogicalTimeWithCurrentTimeSkippingOffset converts physical time to logical time by adding
		// the current accumulated skipped duration. Zero time is returned unchanged.
		ToLogicalTimeWithCurrentTimeSkippingOffset(physicalTime time.Time) time.Time
		AddWorkflowExecutionTimeSkippingTransitionedEvent(
			ctx context.Context, targetTime time.Time, disabledAfterFastForward bool) (*historypb.HistoryEvent, error)
		ApplyWorkflowExecutionTimeSkippingTransitionedEvent(ctx context.Context, event *historypb.HistoryEvent) error
		RecordTimeSkippingTransition(transition *chasm.TimeSkippingTransition)
	}
)
