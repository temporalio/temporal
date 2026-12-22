package updateworkflow

import (
	"context"
	"errors"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/unbindsession"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/update"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// Fail update fast if workflow task keeps failing (attempt >= 3).
	failUpdateWorkflowTaskAttemptCount = 3
)

type Updater struct {
	shardCtx                   historyi.ShardContext
	workflowConsistencyChecker api.WorkflowConsistencyChecker
	matchingClient             matchingservice.MatchingServiceClient
	req                        *historyservice.UpdateWorkflowExecutionRequest
	namespaceID                namespace.ID

	wfKey     definition.WorkflowKey
	upd       *update.Update
	directive *taskqueuespb.TaskVersionDirective

	// Variables referencing mutable state data.
	// WARNING: any references to mutable state data *have to* be copied
	// to avoid data races when used outside the workflow lease.
	taskQueue              *taskqueuepb.TaskQueue
	priority               *commonpb.Priority
	normalTaskQueueName    string
	scheduledEventID       int64
	scheduleToStartTimeout time.Duration
	workflowTaskStamp      int32
	sessionState           *persistencespb.SessionState

	// workflow heartbeat notification
	bufferedForWHN      bool
	firstBufferedForWHN bool
	whnSnapshot         *workflow.WorkflowHeartbeatNotification

	// requestIDLink is the projected requestIDRef link for requests that have- or will have on acceptance-
	// an event in history. It is set in ApplyRequest because deriving it needs MutableState, which
	// OnSuccess doesn't have. See [Updater.responseLink] for details.
	requestIDLink *commonpb.Link
	// nexusSerializationContext is a copy of the Update's Nexus serialization context, captured in ApplyRequest
	// because it must be read while holding the workflow lease.
	nexusSerializationContext *nexuspb.PropagatedSerializationContext
	// newUpdateWithNexusContext is set in ApplyRequest when this request admitted a new Update that carries a
	// Nexus serialization context. (Used in tracking metrics.)
	newUpdateWithNexusContext bool
}

func NewUpdater(
	shardCtx historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
	matchingClient matchingservice.MatchingServiceClient,
	request *historyservice.UpdateWorkflowExecutionRequest,
) *Updater {
	return &Updater{
		shardCtx:                   shardCtx,
		workflowConsistencyChecker: workflowConsistencyChecker,
		matchingClient:             matchingClient,
		req:                        request,
		namespaceID:                namespace.ID(request.GetNamespaceId()),
	}
}

func (u *Updater) Invoke(
	ctx context.Context,
) (*historyservice.UpdateWorkflowExecutionResponse, error) {
	wfKey := definition.NewWorkflowKey(
		u.req.NamespaceId,
		u.req.Request.WorkflowExecution.WorkflowId,
		u.req.Request.WorkflowExecution.RunId,
	)

	err := api.GetAndUpdateWorkflowWithNew(
		ctx,
		nil,
		wfKey,
		func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			return u.ApplyRequestWithLease(ctx, lease)
		},
		nil,
		u.shardCtx,
		u.workflowConsistencyChecker,
	)

	if err != nil {
		return nil, err
	}
	return u.OnSuccess(ctx)
}

func (u *Updater) handleWorkflowHeartbeatNotification(ctx context.Context, namespaceName string) {

	if !u.bufferedForWHN {
		return
	}

	// The rollout setting controls WHN dispatch, while these metrics count all admitted Updates buffered behind a task.
	handler := u.shardCtx.GetMetricsHandler().WithTags(
		metrics.OperationTag(metrics.WorkflowContextScope),
		metrics.NamespaceTag(namespaceName),
		metrics.EventTypeTag(workflow.WorkflowHeartbeatNotificationUpdateAdmittedMetricTag),
	)
	metrics.WorkflowHeartbeatNotificationBufferedInput.With(handler).Record(1)

	if u.firstBufferedForWHN {
		metrics.WorkflowHeartbeatNotificationEstimatedFirstBufferedInput.With(handler).Record(1)
		if u.whnSnapshot != nil {
			workflow.SendWorkflowHeartbeatNotification(ctx, u.shardCtx, u.whnSnapshot)
		}
	}
}

func (u *Updater) prepareWorkflowHeartbeatNotification(ms historyi.MutableState) {
	u.whnSnapshot = nil
	if !u.firstBufferedForWHN {
		return
	}
	namespaceEntry := ms.GetNamespaceEntry()
	if namespaceEntry == nil {
		return
	}
	namespaceName := namespaceEntry.Name().String()
	if !workflow.IsWorkflowHeartbeatNotificationEnabled(u.shardCtx, namespaceName, u.wfKey.WorkflowID) {
		return
	}
	notification, err := workflow.BuildWorkflowHeartbeatNotification(
		ms, namespaceName, workflow.WorkflowHeartbeatNotificationUpdateAdmittedMetricTag, u.shardCtx.GetMetricsHandler())
	if err != nil {
		u.shardCtx.GetLogger().Warn("WHN: Unable to prepare workflow heartbeat notification", tag.Error(err))
		return
	}
	if notification == nil {
		return
	}
	u.whnSnapshot = notification
}

// ApplyRequestWithLease applies an Update to an existing workflow and may
// release the lease early when an in-flight limit rejects admission.
func (u *Updater) ApplyRequestWithLease(
	ctx context.Context,
	lease api.WorkflowLease,
) (*api.UpdateWorkflowAction, error) {
	action, err := u.ApplyRequest(ctx, lease.GetContext().UpdateRegistry(ctx), lease.GetMutableState())
	if limitErr, ok := errors.AsType[*serviceerror.ResourceExhausted](err); ok &&
		limitErr.Cause == enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT &&
		!lease.GetContext().IsDirty() {
		// Releasing with the admission error would clear the registry and abort
		// pending Updates.
		lease.GetReleaseFn()(nil)
	}
	return action, err
}

func (u *Updater) ApplyRequest(
	ctx context.Context,
	updateReg update.Registry,
	ms historyi.MutableState,
) (*api.UpdateWorkflowAction, error) {
	action, err := u.applyRequest(ctx, updateReg, ms)
	if err != nil {
		return nil, err
	}
	u.prepareWorkflowHeartbeatNotification(ms)
	u.nexusSerializationContext = common.CloneProto(u.upd.NexusSerializationContext())
	// Capture the anticipated link for the response after the request has been applied.
	// If the request itself fails/is rejected, OnSuccess will link to the workflow itself instead.
	u.requestIDLink = u.captureRequestIDLink(ctx, ms)
	return action, nil
}

func (u *Updater) applyRequest(
	ctx context.Context,
	updateReg update.Registry,
	ms historyi.MutableState,
) (*api.UpdateWorkflowAction, error) {
	if u.req.GetRequest().GetFirstExecutionRunId() != "" &&
		ms.GetExecutionInfo().GetFirstExecutionRunId() != u.req.GetRequest().GetFirstExecutionRunId() {
		return nil, consts.ErrWorkflowExecutionNotFound
	}

	u.wfKey = ms.GetWorkflowKey()
	updateRequest := u.req.GetRequest().GetRequest()
	updateID := updateRequest.GetMeta().GetUpdateId()

	if !ms.IsWorkflowExecutionRunning() {
		// If the WF is not running anymore, use an existing Update, if it exists for the requested ID.
		// This ensures that repeated Update requests with the same ID see the same result.
		if u.upd = updateReg.Find(ctx, updateID); u.upd != nil {
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}
		return nil, consts.ErrWorkflowCompleted
	}

	// We don't accept the request to update the workflow if the workflow is paused.
	if ms.IsWorkflowExecutionStatusPaused() {
		return nil, serviceerror.NewFailedPrecondition("Workflow is paused. Cannot update the workflow.")
	}

	if ms.GetExecutionInfo().WorkflowTaskAttempt >= failUpdateWorkflowTaskAttemptCount {
		// If workflow task is constantly failing, the update to that workflow will also fail.
		// Additionally, workflow update can't "fix" workflow state because updates (delivered with messages)
		// are applied after events.
		// Failing API call fast here to prevent wasting resources for an update that will fail.
		u.shardCtx.GetLogger().Info("Fail update fast due to WorkflowTask in failed state.",
			tag.WorkflowNamespace(u.req.Request.Namespace),
			tag.WorkflowNamespaceID(u.wfKey.NamespaceID),
			tag.WorkflowID(u.wfKey.WorkflowID),
			tag.WorkflowRunID(u.wfKey.RunID))
		return nil, serviceerror.NewWorkflowNotReady("Unable to perform workflow execution update due to Workflow Task in failed state.")
	}

	// If workflow attempted to close itself on previous WFT completion,
	// and has another WFT running, which most likely will try to complete workflow again,
	// then don't admit new updates.
	if ms.IsWorkflowCloseAttempted() && ms.HasStartedWorkflowTask() {
		u.shardCtx.GetLogger().Info("Fail update because workflow is closing.",
			tag.WorkflowNamespace(u.req.Request.Namespace),
			tag.WorkflowNamespaceID(u.wfKey.NamespaceID),
			tag.WorkflowID(u.wfKey.WorkflowID),
			tag.WorkflowRunID(u.wfKey.RunID))
		return nil, consts.ErrWorkflowClosing
	}

	if err := validateCallbacks(ctx, updateReg, ms, updateRequest); err != nil {
		return nil, err
	}
	startedWorkflowTask := ms.HasStartedWorkflowTask()
	var (
		alreadyExisted bool
		err            error
	)
	if u.upd, alreadyExisted, err = updateReg.FindOrCreate(ctx, updateID); err != nil {
		return nil, err
	}
	if startedWorkflowTask && !alreadyExisted {
		u.bufferedForWHN = true
		u.firstBufferedForWHN = !workflow.HasBufferedWorkflowHeartbeatNotificationInput(ms, nil) && !updateReg.HasOutgoingMessages(false)
	}
	if err = u.upd.Admit(updateRequest, workflow.WithEffects(effect.Immediate(ctx), ms)); err != nil {
		return nil, err
	}
	// Only set this to true, never back to false. Update-with-start can call ApplyRequest twice for the
	// same request, and on the second call the Update this request created is already in the registry.
	if !alreadyExisted && updateRequest.GetPropagatedNexusSerializationContext() != nil {
		u.newUpdateWithNexusContext = true
	}

	eventWritten, err := u.upd.AttachCallbacks(updateRequest, workflow.WithEffects(effect.Immediate(ctx), ms))
	if err != nil {
		return nil, err
	}

	// If WT is scheduled, but not started, updates will be attached to it, when WT is started.
	// If WT has already started, new speculative WT will be created when started WT completes.
	// If update is duplicate, then WT for this update was already created.
	if alreadyExisted || ms.HasPendingWorkflowTask() {
		return &api.UpdateWorkflowAction{
			// Persist only the event written by AttachCallbacks, if any. Persisting mutable state
			// otherwise would convert a speculative workflow task to a normal one.
			Noop:               !eventWritten,
			CreateWorkflowTask: false,
		}, nil
	}

	// This will try not to add an event but will create speculative WT in mutable state.
	newWorkflowTask, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	if err != nil {
		return nil, err
	}
	if newWorkflowTask.Type != enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE {
		// This means that a normal WFT was created despite a speculative WFT having been requested. It implies that
		// there were buffered events. But because there was no pending WFT, there can't be buffered events. Therefore
		// this should never happen.
		return nil, consts.ErrWorkflowTaskStateInconsistent
	}

	u.scheduledEventID = newWorkflowTask.ScheduledEventID
	u.workflowTaskStamp = newWorkflowTask.Stamp
	if _, scheduleToStartTimeoutPtr := ms.TaskQueueScheduleToStartTimeout(ms.CurrentTaskQueue().Name); scheduleToStartTimeoutPtr != nil {
		u.scheduleToStartTimeout = scheduleToStartTimeoutPtr.AsDuration()
	}

	u.taskQueue = common.CloneProto(newWorkflowTask.TaskQueue)
	u.sessionState = common.CloneProto(ms.GetExecutionInfo().GetSessionState())
	u.priority = common.CloneProto(ms.GetExecutionInfo().Priority)
	u.normalTaskQueueName = ms.GetExecutionInfo().TaskQueue
	u.directive = worker_versioning.MakeDirectiveForWorkflowTask(
		ms.GetInheritedBuildId(),
		ms.GetAssignedBuildId(),
		ms.GetMostRecentWorkerVersionStamp(),
		ms.HasCompletedAnyWorkflowTask(),
		ms.GetEffectiveVersioningBehavior(),
		ms.GetEffectiveDeployment(),
		ms.GetVersioningRevisionNumber(),
		ms.GetShouldUseRampingVersion(),
	)

	return &api.UpdateWorkflowAction{
		Noop:               true,
		CreateWorkflowTask: false,
	}, nil
}

// captureRequestIDLink returns a RequestIdRef link if this request's requestID has, or will have, its own event in history.
// The link is projected- it is only valid if the Update is (or becomes) accepted and is checked in OnSuccess.
//
// Cases:
//
//	requestID or callbacks empty?
//	  - Yes: return nil to link to the accepted event.
//	  - No: requestID already has an event recorded on it?
//	    - Yes: link to that event.
//	    - No: is the Update already completed?
//	        - Yes: return nil as a hint to OnSuccess to link to the accepted event.
//	        - No: link to the projected event.
func (u *Updater) captureRequestIDLink(ctx context.Context, ms historyi.MutableState) *commonpb.Link {
	requestID, ok := u.requestIDWithCompletionCallbacks()
	if !ok {
		return nil
	}

	updateID := u.req.GetRequest().GetRequest().GetMeta().GetUpdateId()
	link, err := u.existingRequestIDLink(ctx, ms, u.wfKey, updateID, requestID)
	if err != nil {
		u.logRequestIDLinkLookupError(updateID, requestID, err)
		return nil
	}
	if link != nil {
		return link
	}

	updateInfo := ms.GetExecutionInfo().GetUpdateInfos()[updateID]
	if updateInfo.GetCompletion() != nil {
		// If the update is already completed, the request's callbacks are not
		// recorded so the requestIDRef is not captured as it will not resolve.
		return nil
	}
	return u.requestIDEventLink(u.wfKey, requestID, u.upd.EventLinkType(requestID))
}

func (u *Updater) requestIDWithCompletionCallbacks() (string, bool) {
	request := u.req.GetRequest().GetRequest()
	requestID := request.GetRequestId()
	return requestID, requestID != "" && len(request.GetCompletionCallbacks()) != 0
}

func (u *Updater) existingRequestIDLink(
	ctx context.Context,
	ms historyi.MutableState,
	wfKey definition.WorkflowKey,
	updateID string,
	requestID string,
) (*commonpb.Link, error) {
	eventReference, ok, err := workflow.ResolveCallbackAttachmentEventReference(
		ctx,
		ms,
		updateID,
		requestID,
	)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	// RequestIdRef is workflow-scoped. Reusing a request ID across Updates or event kinds
	// is ambiguous because DescribeWorkflow exposes one entry per request ID.
	return u.requestIDEventLink(wfKey, requestID, eventReference.EventType), nil
}

func (u *Updater) logRequestIDLinkLookupError(updateID string, requestID string, err error) {
	u.shardCtx.GetLogger().Warn(
		"unable to resolve update callback request ID link",
		tag.NewStringTag("update-id", updateID),
		tag.RequestID(requestID),
		tag.Error(err),
	)
}

func (u *Updater) requestIDEventLink(
	wfKey definition.WorkflowKey,
	requestID string,
	eventType enumspb.EventType,
) *commonpb.Link {
	return &commonpb.Link{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  u.req.Request.Namespace,
				WorkflowId: wfKey.WorkflowID,
				RunId:      wfKey.RunID,
				Reference: &commonpb.Link_WorkflowEvent_RequestIdRef{
					RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
						RequestId: requestID,
						EventType: eventType,
					},
				},
			},
		},
	}
}

// validateCallbacks rejects completion callbacks that would breach the execution's limits
// before the Update reaches the worker: once the worker has accepted it, its callbacks are
// attached without further checks. Callbacks of other Updates still in flight are reserved
// against the limits; see update.Registry.InFlightCallbacks.
func validateCallbacks(
	ctx context.Context,
	updateReg update.Registry,
	ms historyi.MutableState,
	updateRequest *updatepb.Request,
) error {
	if len(updateRequest.GetCompletionCallbacks()) == 0 {
		return nil
	}
	updateID := updateRequest.GetMeta().GetUpdateId()

	// A request for an Update that has already completed receives its outcome synchronously and
	// attaches nothing, so it must get that outcome rather than a limit error.
	if upd := updateReg.Find(ctx, updateID); upd != nil && upd.IsCompleted() {
		return nil
	}

	inFlight, err := updateReg.InFlightCallbacks()
	if err != nil {
		return err
	}
	return ms.ValidateCallbackAddition(inFlight, chasmworkflow.CallbackAddition{
		UpdateID:  updateID,
		RequestID: updateRequest.GetRequestId(),
		Callbacks: updateRequest.GetCompletionCallbacks(),
	})
}

func (u *Updater) addWorkflowTaskToNormalQueue(ctx context.Context) error {
	u.taskQueue = &taskqueuepb.TaskQueue{
		Name: u.normalTaskQueueName,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	return u.addWorkflowTaskToMatching(ctx)
}

func (u *Updater) OnSuccess(
	ctx context.Context,
) (*historyservice.UpdateWorkflowExecutionResponse, error) {
	usesSpeculativeWFT := u.scheduledEventID != common.EmptyEventID
	if usesSpeculativeWFT {
		// Speculative WFT was created and needs to be added directly to matching w/o transfer task.
		// TODO (alex): This code is copied from transferQueueActiveTaskExecutor.processWorkflowTask.
		//   Helper function needs to be extracted to avoid code duplication.
		err := u.addWorkflowTaskToMatching(ctx)

		if common.IsStickyWorkerUnavailable(err) {
			switch sessionDirective := workflow.TaskSessionDirective(u.sessionState, u.taskQueue); {
			case workflow.IsSingleSessionDirective(sessionDirective), workflow.IsMultiSessionDirective(sessionDirective):
				// The bound worker can't take the task: unbind now, as for any other task. That write turns this
				// speculative task into a normal one, so it stays in history even if the update is rejected; it then
				// goes to the normal queue, where a session worker binds the workflow.
				err = unbindsession.UnbindFromDeadWorker(ctx, &historyservice.UnbindSessionRequest{
					NamespaceId: u.wfKey.NamespaceID,
					Execution:   &commonpb.WorkflowExecution{WorkflowId: u.wfKey.WorkflowID, RunId: u.wfKey.RunID},
					WorkerQueue: u.taskQueue.GetName(),
				}, u.shardCtx, u.workflowConsistencyChecker)
				if err == nil {
					err = u.addWorkflowTaskToNormalQueue(ctx)
				}
			default:
				// If sticky worker is unavailable, switch to original normal task queue.
				err = u.addWorkflowTaskToNormalQueue(ctx)
			}
		}

		if err != nil {
			u.shardCtx.GetLogger().Warn("Unable to add WorkflowTask directly to matching.",
				tag.WorkflowNamespace(u.req.Request.Namespace),
				tag.WorkflowNamespaceID(u.wfKey.NamespaceID),
				tag.WorkflowID(u.wfKey.WorkflowID),
				tag.WorkflowRunID(u.wfKey.RunID),
				tag.Error(err))

			// Intentionally just log error here and don't return it to the client.
			// If adding speculative WT to matching failed with error,
			// this error can't be handled outside of WF lock and can't be returned to the client (because it is not a client error).
			// This speculative WT will be timed out in tasks.SpeculativeWorkflowTaskScheduleToStartTimeout (5) seconds,
			// and new normal WT will be scheduled.
			// If subsequent attempt succeeds within current context timeout, caller of this API will get a valid response.
			err = nil
		}
	}

	namespaceID := namespace.ID(u.req.GetNamespaceId())
	ns, err := u.shardCtx.GetNamespaceRegistry().GetNamespaceByID(namespaceID)
	if err != nil {
		return nil, err
	}
	namespaceName := ns.Name().String()

	// WHN should be handled before the long polling
	// todo@whn: send the waitingStage to the worker in WHN so that the worker can decide to reply earlier.
	u.handleWorkflowHeartbeatNotification(ctx, namespaceName)

	if u.newUpdateWithNexusContext {
		metrics.NexusWorkflowUpdateWithContext.With(u.shardCtx.GetMetricsHandler()).Record(1, metrics.NamespaceTag(namespaceName))
	}
	serverTimeout := u.shardCtx.GetConfig().LongPollExpirationInterval(namespaceName)
	waitStage := u.req.GetRequest().GetWaitPolicy().GetLifecycleStage()
	// If the long-poll times out due to serverTimeout then return a non-error empty response.
	status, err := u.upd.WaitLifecycleStage(ctx, waitStage, serverTimeout)
	if err != nil {
		return nil, err
	}
	resp := u.CreateResponse(u.wfKey, status.Outcome, status.Stage, u.nexusSerializationContext)

	resp.Response.Link = u.responseLink(status)
	return resp, nil
}

// responseLink returns the link to the response if the status is Accepted or Completed.
// Rejected updates (stage COMPLETED with a failure outcome and no acceptance)
// use a Workflow link since rejected updates don't write any event to history.
// If a requestIdRef link is already captured in ApplyRequest, use that link. Else,
// link to the Accepted event.
func (u *Updater) responseLink(status *update.Status) *commonpb.Link {
	if status.Stage != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED &&
		status.Stage != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED {
		return nil
	}
	// Rejected updates- which do not have an AcceptedEventID- don't
	// write any event to history, so link to the workflow itself.
	acceptedEventID := u.upd.AcceptedEventID()
	if acceptedEventID == common.EmptyEventID {
		return &commonpb.Link{
			Variant: &commonpb.Link_Workflow_{
				Workflow: &commonpb.Link_Workflow{
					Namespace:  u.req.Request.Namespace,
					WorkflowId: u.wfKey.WorkflowID,
					RunId:      u.wfKey.RunID,
					Reason:     "Update rejected",
				},
			},
		}
	}
	// Use the requestIDLink if set- it is guaranteed by
	// captureRequestIDLink that the requestIDRef will resolve.
	if u.requestIDLink != nil {
		return u.requestIDLink
	}
	// If there isnt a requestIdRef link- due to empty callbacks/requestID- link
	// to the Accepted event itself.
	return u.acceptedEventLink(u.wfKey, acceptedEventID)
}

func (u *Updater) acceptedEventLink(wfKey definition.WorkflowKey, acceptedEventID int64) *commonpb.Link {
	return &commonpb.Link{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  u.req.Request.Namespace,
				WorkflowId: wfKey.WorkflowID,
				RunId:      wfKey.RunID,
				Reference: &commonpb.Link_WorkflowEvent_EventRef{
					EventRef: &commonpb.Link_WorkflowEvent_EventReference{
						EventId:   acceptedEventID,
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
					},
				},
			},
		},
	}
}

// TODO (alex-update): Consider moving this func to a better place.
func (u *Updater) addWorkflowTaskToMatching(ctx context.Context) error {
	clock, err := u.shardCtx.NewVectorClock()
	if err != nil {
		return err
	}

	_, err = u.matchingClient.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
		NamespaceId: u.namespaceID.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: u.wfKey.WorkflowID,
			RunId:      u.wfKey.RunID,
		},
		TaskQueue:              u.taskQueue,
		SessionDirective:       workflow.TaskSessionDirective(u.sessionState, u.taskQueue),
		ScheduledEventId:       u.scheduledEventID,
		ScheduleToStartTimeout: durationpb.New(u.scheduleToStartTimeout),
		Clock:                  clock,
		VersionDirective:       u.directive,
		Priority:               u.priority,
		Stamp:                  u.workflowTaskStamp,
	})
	if _, isNotFound := err.(*serviceerror.NotFound); isNotFound {
		// NotFound error is not expected for AddTasks calls
		// but will be ignored by task error handling logic, so log it here
		u.shardCtx.GetLogger().Error("Matching returned not found error for AddWorkflowTask",
			tag.WorkflowNamespaceID(u.wfKey.NamespaceID),
			tag.WorkflowID(u.wfKey.WorkflowID),
			tag.WorkflowRunID(u.wfKey.RunID),
			tag.WorkflowTaskQueueName(u.taskQueue.GetName()),
			tag.WorkflowScheduledEventID(u.scheduledEventID),
			tag.Error(err))
	}
	if err != nil {
		return err
	}

	return nil
}

func (u *Updater) CreateResponse(
	wfKey definition.WorkflowKey,
	outcome *updatepb.Outcome,
	stage enumspb.UpdateWorkflowExecutionLifecycleStage,
	nexusSerializationContext *nexuspb.PropagatedSerializationContext,
) *historyservice.UpdateWorkflowExecutionResponse {
	return &historyservice.UpdateWorkflowExecutionResponse{
		Response: &workflowservice.UpdateWorkflowExecutionResponse{
			UpdateRef: &updatepb.UpdateRef{
				WorkflowExecution: &commonpb.WorkflowExecution{
					WorkflowId: wfKey.WorkflowID,
					RunId:      wfKey.RunID,
				},
				UpdateId: u.req.GetRequest().GetRequest().GetMeta().GetUpdateId(),
			},
			Outcome:                             outcome,
			Stage:                               stage,
			PropagatedNexusSerializationContext: nexusSerializationContext,
		},
	}
}

// CreateCompletedResponse creates a completed Update response linked to its callback attachment or acceptance event when available.
func (u *Updater) CreateCompletedResponse(
	ctx context.Context,
	ms historyi.MutableState,
	wfKey definition.WorkflowKey,
	outcome *updatepb.Outcome,
	acceptedEventID int64,
	nexusSerializationContext *nexuspb.PropagatedSerializationContext,
) *historyservice.UpdateWorkflowExecutionResponse {
	resp := u.CreateResponse(wfKey, outcome, enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED, nexusSerializationContext)
	if requestID, ok := u.requestIDWithCompletionCallbacks(); ok {
		updateID := u.req.GetRequest().GetRequest().GetMeta().GetUpdateId()
		link, err := u.existingRequestIDLink(
			ctx,
			ms,
			wfKey,
			updateID,
			requestID,
		)
		if err != nil {
			u.logRequestIDLinkLookupError(updateID, requestID, err)
		} else if link != nil {
			resp.Response.Link = link
			return resp
		}
	}
	// Update completion events written before accepted_event_id was introduced may not carry
	// the accepted event ID. Return the completed result without an invalid event reference.
	if acceptedEventID != common.EmptyEventID {
		resp.Response.Link = u.acceptedEventLink(wfKey, acceptedEventID)
	}
	return resp
}
