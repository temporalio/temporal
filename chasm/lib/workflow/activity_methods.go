package workflow

import (
	"errors"
	"strconv"
	"time"

	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	chasmactivitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/priorities"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/protobuf/types/known/anypb"
)

var _ activity.ActivityStore = (*Workflow)(nil)

// AddActivity enrolls a scheduled activity in the workflow's transaction and execution tree.
func (w *Workflow) AddActivity(ctx chasm.MutableContext, event *historypb.HistoryEvent) error {
	attributes := event.GetActivityTaskScheduledEventAttributes()
	token, err := w.GenerateEventLoadToken(event)
	if err != nil {
		return err
	}

	encodedParentData, err := anypb.New(&chasmworkflowpb.ActivityParentData{
		ScheduledEventId:    event.GetEventId(),
		ScheduledEventToken: token,
	})
	if err != nil {
		return err
	}

	child := activity.NewEmbeddedActivity(
		ctx,
		attributes.GetActivityType(),
		event.GetEventTime(),
		activityOptionsFromScheduledEvent(attributes),
	)
	child.ParentData = chasm.NewDataField(ctx, encodedParentData)

	if w.Activities == nil {
		w.Activities = make(chasm.Map[int64, *activity.Activity])
	}

	w.Activities[event.GetEventId()] = chasm.NewComponentField(ctx, child)

	return activity.TransitionScheduled.Apply(child, ctx, nil)
}

func activityOptionsFromScheduledEvent(attributes *historypb.ActivityTaskScheduledEventAttributes) *activitypb.ActivityOptions {
	return &activitypb.ActivityOptions{
		TaskQueue:              attributes.GetTaskQueue(),
		ScheduleToCloseTimeout: attributes.GetScheduleToCloseTimeout(),
		ScheduleToStartTimeout: attributes.GetScheduleToStartTimeout(),
		StartToCloseTimeout:    attributes.GetStartToCloseTimeout(),
		HeartbeatTimeout:       attributes.GetHeartbeatTimeout(),
		RetryPolicy:            attributes.GetRetryPolicy(),
		HandoffOptions:         attributes.GetHandoffOptions(),
		Priority:               attributes.GetPriority(),
	}
}

// HasActivity resolves execution ownership independently of current options and feature flags.
func (w *Workflow) HasActivity(scheduledEventID int64) bool {
	_, exists := w.Activities[scheduledEventID]
	return exists
}

// ValidateActivityComponent verifies that an owned activity can be loaded.
func (w *Workflow) ValidateActivityComponent(
	ctx chasm.Context,
	tree interface {
		ComponentByPath(chasm.Context, []string) (chasm.Component, error)
	},
	scheduledEventID int64,
) error {
	component, err := tree.ComponentByPath(ctx, []string{"Activities", strconv.FormatInt(scheduledEventID, 10)})
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return serviceerror.NewInternalf("workflow activity component missing during recovery: %d", scheduledEventID)
		}
		return serviceerror.NewInternalf("load workflow activity for recovery: %v", err)
	}
	if _, ok := component.(*activity.Activity); !ok {
		return serviceerror.NewInternalf("expected workflow activity component, got %T", component)
	}
	return nil
}

func (w *Workflow) HasActivities() bool {
	return len(w.Activities) != 0
}

// RemoveClosedActivity removes a reconstructed activity after a terminal history event.
func (w *Workflow) RemoveClosedActivity(scheduledEventID int64) {
	delete(w.Activities, scheduledEventID)
}

// RescheduleOnWorkflowReset applies reset timing to a reconstructed activity.
func (w *Workflow) RescheduleOnWorkflowReset(ctx chasm.MutableContext, scheduledEventID int64, resetTime time.Time) {
	w.Activities[scheduledEventID].Get(ctx).RescheduleOnWorkflowReset(ctx, resetTime)
}

func (w *Workflow) PrepareAddActivityTaskRequest(
	ctx chasm.Context,
	child *activity.Activity,
	request *matchingservice.AddActivityTaskRequest,
) error {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return err
	}

	key := ctx.ExecutionKey()
	request.Execution = &commonpb.WorkflowExecution{WorkflowId: key.BusinessID, RunId: key.RunID}
	request.ScheduledEventId = parentData.GetScheduledEventId()
	request.Priority = priorities.Merge(w.WorkflowPriority(), child.GetPriority())
	// TODO: Reuse workflow version directives and deployment-transition routing.

	return nil
}

func (w *Workflow) CanDispatch(chasm.Context) bool { return !w.WorkflowPaused() }

func (w *Workflow) HandoffEnabled(ctx chasm.Context) bool {
	return activity.WorkflowHandoffEnabled(ctx)
}

func (w *Workflow) PrepareStart(ctx chasm.MutableContext, child *activity.Activity) (bool, error) {
	if w.WorkflowPaused() {
		return false, nil
	}

	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return false, err
	}

	return w.PrepareWorkflowActivity(
		ctx,
		parentData.GetScheduledEventId(),
		child.WorkflowActivityAttempt(ctx),
	)
}

func (w *Workflow) OnActivityStarted(
	ctx chasm.MutableContext,
	child *activity.Activity,
	request *historyservice.RecordActivityTaskStartedRequest,
) error {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return err
	}

	attempt := child.WorkflowActivityAttempt(ctx)

	err = w.RecordWorkflowActivityEvent(ctx, chasm.WorkflowActivityEvent{
		ScheduledEventID:       parentData.GetScheduledEventId(),
		Type:                   enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attempt:                attempt,
		WorkerControlTaskQueue: request.GetPollRequest().GetWorkerControlTaskQueue(),
	})
	if err != nil {
		return err
	}

	info, err := w.WorkflowActivityInfo(parentData.GetScheduledEventId())
	if err != nil {
		return err
	}

	// A reset can rebuild a queued activity with a cancellation request but no recorded pickup.
	if info.CancelRequested {
		child.RestoreCancelRequested()
	}

	parentData.StartedTaskToken = nil
	// Store the token only when the worker supports pushed cancellation commands.
	if request.GetPollRequest().GetWorkerControlTaskQueue() != "" {
		key := ctx.ExecutionKey()
		parentData.StartedTaskToken, err = tasktoken.NewSerializer().Serialize(tasktoken.NewActivityTaskToken(
			key.NamespaceID,
			key.BusinessID,
			key.RunID,
			parentData.GetScheduledEventId(),
			info.ActivityID,
			child.GetActivityType().GetName(),
			attempt.Attempt,
			info.StartedClock,
			info.Version,
			info.StartVersion,
			request.GetComponentRef(),
			request.GetStamp(),
		))
		if err != nil {
			return err
		}
	}

	encodedParentData, err := anypb.New(parentData)
	if err != nil {
		return err
	}

	child.ParentData = chasm.NewDataField(ctx, encodedParentData)
	return nil
}

// OnActivityCancelRequested leaves worker command dispatch to workflow command processing.
func (w *Workflow) OnActivityCancelRequested(chasm.MutableContext, *activity.Activity) {}

func (w *Workflow) PopulateStartedResponse(
	ctx chasm.Context,
	child *activity.Activity,
	response *historyservice.RecordActivityTaskStartedResponse,
) error {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return err
	}

	attributes, err := w.activityScheduledAttributes(ctx, parentData)
	if err != nil {
		return err
	}

	scheduled := response.GetScheduledEvent()
	scheduled.EventId = parentData.GetScheduledEventId()
	responseAttributes := scheduled.GetActivityTaskScheduledEventAttributes()
	responseAttributes.ActivityId = attributes.GetActivityId()
	responseAttributes.Input = attributes.GetInput()
	responseAttributes.Header = attributes.GetHeader()

	info, err := w.WorkflowActivityInfo(parentData.GetScheduledEventId())
	if err != nil {
		return err
	}

	response.WorkflowType = &commonpb.WorkflowType{Name: w.WorkflowTypeName()}
	response.Clock = info.StartedClock
	response.Version = info.Version
	response.StartVersion = info.StartVersion
	response.Priority = priorities.Merge(w.WorkflowPriority(), child.GetPriority())
	return nil
}

// LoadOriginalOptions uses the scheduled event so large retry policies are stored only once in mutable state.
func (w *Workflow) LoadOriginalOptions(ctx chasm.Context, child *activity.Activity) (*activitypb.ActivityOptions, error) {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return nil, err
	}

	attributes, err := w.activityScheduledAttributes(ctx, parentData)
	if err != nil {
		return nil, err
	}

	return activityOptionsFromScheduledEvent(attributes), nil
}

func (w *Workflow) activityScheduledAttributes(
	ctx chasm.Context,
	parentData *chasmworkflowpb.ActivityParentData,
) (*historypb.ActivityTaskScheduledEventAttributes, error) {
	event, err := w.LoadHistoryEvent(ctx, parentData.GetScheduledEventToken())
	if common.IsNotFoundError(err) {
		// Matching drops tasks on NotFound or Internal. Return Unavailable so both
		// worker pickup and deferred reset can retry the scheduled event lookup.
		return nil, serviceerror.NewUnavailable("unable to get activity scheduled event")
	}

	if err != nil {
		return nil, err
	}

	attributes := event.GetActivityTaskScheduledEventAttributes()
	if attributes == nil {
		return nil, serviceerror.NewInternal("CHASM workflow activity reference does not address a scheduled activity")
	}

	return attributes, nil
}

func (w *Workflow) PrepareRetry(ctx chasm.MutableContext, child *activity.Activity) error {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return err
	}

	_, err = w.PrepareWorkflowActivity(
		ctx,
		parentData.GetScheduledEventId(),
		child.WorkflowActivityAttempt(ctx),
	)
	return err
}

func (w *Workflow) TruncateRetryFailure(
	ctx chasm.MutableContext,
	child *activity.Activity,
	failure *failurepb.Failure,
) (*failurepb.Failure, error) {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return nil, err
	}

	return w.RetainWorkflowActivityFailure(
		parentData.GetScheduledEventId(),
		child.RetainedRetryFailure(ctx),
		failure,
	)
}

func (w *Workflow) OnActivityClosed(
	ctx chasm.MutableContext,
	child *activity.Activity,
	event activity.CloseEvent,
	apply func(chasm.MutableContext) error,
) error {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return err
	}

	priorFailure := child.RetainedRetryFailure(ctx)
	// Preserve the logical attempt start before a terminal timeout clears the pending retry type.
	priorStartedTime := child.WorkflowActivityAttempt(ctx).StartedTime

	if err := apply(ctx); err != nil {
		return err
	}

	attempt := child.WorkflowActivityAttempt(ctx)
	if attempt.StartedTime == nil {
		attempt.StartedTime = priorStartedTime
	}

	// Immediate cancellation passes through the cancel-requested status, which reads as started. Unless a
	// handoff retry keeps the logical attempt started, no attempt was running, so history records no start.
	if event.ImmediateCancellation && !child.HandoffRetryPending(ctx) {
		attempt.StartedTime = nil
	}

	syntheticStart := event.Type == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED && attempt.StartedTime == nil
	if syntheticStart {
		// Force completion records a synthetic start without starting worker or phase clocks.
		attempt.StartedTime = attempt.TaskStartedTime
	}

	// Closing can overwrite the last failure. Pass the previous retry failure
	// so DeleteActivity subtracts the same bytes we counted when it was saved.
	attempt.LastFailure = priorFailure
	outcome := child.ClosingOutcome(ctx)
	failure := outcome.GetFailure()
	if event.ImmediateCancellation && attempt.StartedTime == nil {
		// Match legacy workflow history for an activity canceled before any worker started it.
		failure = common.CloneProto(failure)
		failure.GetCanceledFailureInfo().Details = payloads.EncodeString("ACTIVITY_ID_NOT_STARTED")
	}

	err = w.RecordWorkflowActivityEvent(ctx, chasm.WorkflowActivityEvent{
		ScheduledEventID:   parentData.GetScheduledEventId(),
		Type:               event.Type,
		Attempt:            attempt,
		Identity:           event.Identity,
		SyntheticStart:     syntheticStart,
		CreateWorkflowTask: !event.ImmediateCancellation,
		Result:             outcome.GetResult(),
		Failure:            failure,
		RetryState:         outcome.GetRetryState(),
	})
	if err != nil {
		return err
	}

	delete(w.Activities, parentData.GetScheduledEventId())
	return nil
}

// HandoffActivity records reporting-only handoff without changing legacy activity execution ownership.
func (w *Workflow) HandoffActivity(
	ctx chasm.MutableContext,
	input activity.WithToken[*chasmactivitypb.RespondActivityTaskHandoffRequest],
) (*activity.HandoffResult, error) {
	handler, recorded, err := w.RecordWorkflowActivityHandoff(ctx, input.Token)
	if err != nil {
		return nil, err
	}

	return &activity.HandoffResult{
		Response:       &workflowservice.RespondActivityTaskHandoffResponse{},
		NewlyRecorded:  recorded,
		MetricsHandler: handler,
	}, nil
}

func (w *Workflow) IsActivityPaused(ctx chasm.Context, scheduledEventID int64) bool {
	return w.Activities[scheduledEventID].Get(ctx).IsPaused()
}

func (w *Workflow) InvalidateActivityDispatch(ctx chasm.MutableContext, scheduledEventID int64) error {
	return w.Activities[scheduledEventID].Get(ctx).OnWorkflowPaused(ctx)
}

func (w *Workflow) ResumeActivityDispatch(ctx chasm.MutableContext, scheduledEventID int64) {
	w.Activities[scheduledEventID].Get(ctx).OnWorkflowUnpaused(ctx)
}

func (w *Workflow) PauseActivity(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	requestID string,
) error {
	_, err := w.Activities[scheduledEventID].Get(ctx).Pause(ctx, &chasmactivitypb.PauseActivityExecutionRequest{
		FrontendRequest: &workflowservice.PauseActivityExecutionRequest{RequestId: requestID},
	})
	return err
}

func (w *Workflow) UnpauseActivity(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	request *workflowservice.UnpauseActivityExecutionRequest,
) error {
	_, err := w.Activities[scheduledEventID].Get(ctx).Unpause(
		ctx,
		&chasmactivitypb.UnpauseActivityExecutionRequest{FrontendRequest: request},
	)
	return err
}

func (w *Workflow) ResetActivity(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	request *workflowservice.ResetActivityExecutionRequest,
) error {
	_, err := w.Activities[scheduledEventID].Get(ctx).Reset(
		ctx,
		&chasmactivitypb.ResetActivityExecutionRequest{FrontendRequest: request},
	)
	return err
}

func (w *Workflow) UpdateActivityOptions(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	request *workflowservice.UpdateActivityExecutionOptionsRequest,
) (*activitypb.ActivityOptions, error) {
	response, err := w.Activities[scheduledEventID].Get(ctx).UpdateActivityExecutionOptions(
		ctx,
		&chasmactivitypb.UpdateActivityExecutionOptionsRequest{FrontendRequest: request},
	)
	if err != nil {
		return nil, err
	}
	return response.GetFrontendResponse().GetActivityOptions(), nil
}

// RequestCancelActivity returns whether cancellation closed the activity immediately.
func (w *Workflow) RequestCancelActivity(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	request *workflowservice.RequestCancelActivityExecutionRequest,
) (bool, error) {
	child := w.Activities[scheduledEventID].Get(ctx)
	_, err := child.RequestCancelWithOwner(
		ctx,
		&chasmactivitypb.RequestCancelActivityExecutionRequest{FrontendRequest: request},
		w,
	)
	if err != nil {
		return false, err
	}

	return child.LifecycleState(ctx) != chasm.LifecycleStateRunning, nil
}

func (w *Workflow) ActivityTaskToken(ctx chasm.Context, scheduledEventID int64) ([]byte, error) {
	child := w.Activities[scheduledEventID].Get(ctx)
	if !child.HasActiveTask() {
		return nil, nil
	}

	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return nil, err
	}
	if len(parentData.GetStartedTaskToken()) == 0 {
		return nil, serviceerror.NewInternal("started workflow activity has no worker token")
	}

	return parentData.GetStartedTaskToken(), nil
}

func (w *Workflow) RecordActivityHeartbeatByID(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	token *tokenspb.Task,
	request *historyservice.RecordActivityTaskHeartbeatRequest,
) (*historyservice.RecordActivityTaskHeartbeatResponse, error) {
	child, byIDToken, err := w.activityByIDToken(ctx, scheduledEventID, token)
	if err != nil {
		return nil, err
	}

	return child.RecordHeartbeat(
		ctx,
		activity.WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
			Token:   byIDToken,
			Request: request,
		},
	)
}

func (w *Workflow) CompleteActivityByID(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	token *tokenspb.Task,
	request *historyservice.RespondActivityTaskCompletedRequest,
) error {
	child, byIDToken, err := w.activityByIDToken(ctx, scheduledEventID, token)
	if err != nil {
		return err
	}

	_, err = child.HandleCompleted(ctx, activity.RespondCompletedEvent{Token: byIDToken, Request: request})
	return err
}

func (w *Workflow) FailActivityByID(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	token *tokenspb.Task,
	request *historyservice.RespondActivityTaskFailedRequest,
) error {
	child, byIDToken, err := w.activityByIDToken(ctx, scheduledEventID, token)
	if err != nil {
		return err
	}

	_, err = child.HandleFailed(ctx, activity.RespondFailedEvent{Token: byIDToken, Request: request})
	return err
}

func (w *Workflow) CancelActivityByID(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	token *tokenspb.Task,
	request *historyservice.RespondActivityTaskCanceledRequest,
) error {
	child, byIDToken, err := w.activityByIDToken(ctx, scheduledEventID, token)
	if err != nil {
		return err
	}

	_, err = child.HandleCanceled(ctx, activity.RespondCancelledEvent{Token: byIDToken, Request: request})
	return err
}

func (w *Workflow) TaskMetadata(ctx chasm.Context, child *activity.Activity) map[string]string {
	parentData, err := w.activityParentData(ctx, child)
	if err != nil {
		return nil
	}

	return map[string]string{
		contextutil.ActivityTypeKey(parentData.GetScheduledEventId()):      child.GetActivityType().GetName(),
		contextutil.ActivityTaskQueueKey(parentData.GetScheduledEventId()): child.GetTaskQueue().GetName(),
	}
}

func (w *Workflow) ActivityTaskQueue(ctx chasm.Context, scheduledEventID int64) string {
	return w.Activities[scheduledEventID].Get(ctx).GetTaskQueue().GetName()
}

func (w *Workflow) PendingActivityInfo(
	ctx chasm.Context,
	scheduledEventID int64,
	activityID string,
) *workflowpb.PendingActivityInfo {
	return w.Activities[scheduledEventID].Get(ctx).PendingActivityInfo(ctx, activityID)
}

// RetainedActivityFailureSize returns the total size of retry failures stored by child activities.
// These failures are not duplicated in the parent activity index.
func (w *Workflow) RetainedActivityFailureSize(ctx chasm.Context) int {
	var total int
	for _, field := range w.Activities {
		total += field.Get(ctx).RetainedRetryFailure(ctx).Size()
	}

	return total
}

func (w *Workflow) activityParentData(
	ctx chasm.Context,
	child *activity.Activity,
) (*chasmworkflowpb.ActivityParentData, error) {
	parentData := &chasmworkflowpb.ActivityParentData{}
	if err := child.ParentData.Get(ctx).UnmarshalTo(parentData); err != nil {
		return nil, serviceerror.NewInternalf("invalid CHASM workflow activity parent data: %v", err)
	}

	return parentData, nil
}

// activityByIDToken adds the child reference to a synthesized by-ID credential.
// Worker tokens continue to use the reference and stamp issued at pickup.
func (w *Workflow) activityByIDToken(
	ctx chasm.MutableContext,
	scheduledEventID int64,
	token *tokenspb.Task,
) (*activity.Activity, *tokenspb.Task, error) {
	child := w.Activities[scheduledEventID].Get(ctx)
	ref, err := ctx.Ref(child)
	if err != nil {
		return nil, nil, err
	}

	byIDToken := common.CloneProto(token)
	byIDToken.Attempt = activity.ByIDTokenAttempt
	byIDToken.ComponentRef = ref
	return child, byIDToken, nil
}
