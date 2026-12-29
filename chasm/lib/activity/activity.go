package activity

import (
	"errors"

	apiactivitypb "go.temporal.io/api/activity/v1" //nolint:importas
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/callback"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/headers"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/metrics"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// WorkflowTypeTag is a required workflow tag for standalone activities to ensure consistent
	// metric labeling between workflows and activities.
	WorkflowTypeTag = "__temporal_standalone_activity__"

	// ByIDTokenAttempt is used in synthesized tokens for by-ID API calls where the caller does not specify the attempt.
	// The validator skips the attempt check when it sees this value.
	// 0 is safe because polled tokens always carry Count >= 1 (TransitionScheduled increments from 0).
	ByIDTokenAttempt int32 = 0
)

var (
	TypeSearchAttribute   = chasm.NewSearchAttributeKeyword("ActivityType", chasm.SearchAttributeFieldKeyword01)
	StatusSearchAttribute = chasm.NewSearchAttributeKeyword("ExecutionStatus", chasm.SearchAttributeFieldLowCardinalityKeyword01)
)

var _ chasm.VisibilitySearchAttributesProvider = (*Activity)(nil)
var _ chasm.DescribableComponent = (*Activity)(nil)
var _ callback.Host = (*Activity)(nil)

// ActivityStore supplies owner-specific data and lifecycle hooks for an activity.
// Standalone activities implement it themselves; workflow activities use their parent.
type ActivityStore interface {
	CanDispatch(chasm.Context) bool

	// PrepareAddActivityTaskRequest adds owner-specific fields to the Matching request in place.
	PrepareAddActivityTaskRequest(chasm.Context, *Activity, *matchingservice.AddActivityTaskRequest) error

	// PrepareStart runs before worker pickup and may apply an owner-driven pause.
	// Returning false, nil skips pickup while allowing those changes to commit.
	PrepareStart(chasm.MutableContext, *Activity) (bool, error)

	// OnActivityStarted records pickup in the owner after the activity's start transition,
	// in the same transaction.
	OnActivityStarted(chasm.MutableContext, *Activity, *historyservice.RecordActivityTaskStartedRequest) error

	// PopulateStartedResponse adds owner-specific fields to the worker pickup response in place.
	// It also runs when reconstructing the response for a duplicate start request.
	PopulateStartedResponse(chasm.Context, *Activity, *historyservice.RecordActivityTaskStartedResponse) error

	// LoadOriginalOptions returns the options recorded when the activity was scheduled.
	LoadOriginalOptions(chasm.Context, *Activity) (*apiactivitypb.ActivityOptions, error)

	// PrepareRetry applies owner retry rules before retry limits and backoff are checked.
	// It may request a pause, which the retry transition must honor.
	PrepareRetry(chasm.MutableContext, *Activity) error

	// TruncateRetryFailure applies the owner's size limit to a failure retained for retry.
	TruncateRetryFailure(chasm.MutableContext, *Activity, *failurepb.Failure) (*failurepb.Failure, error)

	// OnActivityCancelRequested lets the owner notify an active worker task of cancellation.
	OnActivityCancelRequested(chasm.MutableContext, *Activity)

	// OnActivityClosed invokes the terminal mutation once and records any parent history in the same transaction.
	// It runs before the transition assigns the terminal status.
	OnActivityClosed(chasm.MutableContext, *Activity, CloseEvent, func(chasm.MutableContext) error) error

	HandoffEnabled(chasm.Context) bool
	TaskMetadata(chasm.Context, *Activity) map[string]string
	WorkflowTypeName() string
}

// CloseEvent identifies a terminal activity transition for its owning execution.
type CloseEvent struct {
	Type     enumspb.EventType
	Identity string
	Failure  *failurepb.Failure

	// ImmediateCancellation closes an activity without a running task, in response to a cancel request.
	ImmediateCancellation bool
}

// Activity stores execution state for a standalone or CHASM-backed workflow activity.
type Activity struct {
	chasm.UnimplementedComponent

	*activitypb.ActivityState

	Visibility    chasm.Field[*chasm.Visibility]
	LastAttempt   chasm.Field[*activitypb.ActivityAttemptState]
	LastHeartbeat chasm.Field[*activitypb.ActivityHeartbeatState]
	// Standalone only
	RequestData chasm.Field[*activitypb.ActivityRequestData]
	// ParentData stores workflow-specific activity data
	ParentData chasm.Field[*anypb.Any]
	Outcome    chasm.Field[*activitypb.ActivityOutcome]
	// Pointer to an implementation of the "store". For a workflow activity this would be a parent
	// pointer back to the workflow. For a standalone activity this is nil (Activity itself
	// implements the ActivityStore interface).
	// TODO(saa-preview): figure out better naming.
	Store chasm.ParentPtr[ActivityStore]

	// Callbacks holds completion callbacks to be invoked when this standalone activity reaches a terminal state. Nil
	// for workflow activities, whose workflow handles its own callbacks.
	Callbacks chasm.Map[string, *callback.Callback]
}

// WithToken wraps a request with its deserialized task token.
type WithToken[R any] struct {
	Token   *tokenspb.Task
	Request R
}

// RespondCompletedEvent wraps the RespondActivityTaskCompletedRequest with context-specific data.
type RespondCompletedEvent struct {
	Request *historyservice.RespondActivityTaskCompletedRequest
	Token   *tokenspb.Task
}

// RespondFailedEvent wraps the RespondActivityTaskFailedRequest with context-specific data.
type RespondFailedEvent struct {
	Request *historyservice.RespondActivityTaskFailedRequest
	Token   *tokenspb.Task
}

// RespondCancelledEvent wraps the RespondActivityTaskCanceledRequest with context-specific data.
type RespondCancelledEvent struct {
	Request *historyservice.RespondActivityTaskCanceledRequest
	Token   *tokenspb.Task
}

// HandoffResult defers the accepted-handoff metric until the mutation has persisted.
type HandoffResult struct {
	Response       *workflowservice.RespondActivityTaskHandoffResponse
	NewlyRecorded  bool
	MetricsHandler metrics.Handler
}

// errClosed is the error returned by an operator command on a closed activity.
func (a *Activity) errClosed() error {
	return serviceerror.NewNotFoundf("no running activity execution: it closed with status %v", a.GetStatus())
}

func (a *Activity) isTerminal() bool {
	switch a.GetStatus() {
	case activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
		activitypb.ACTIVITY_EXECUTION_STATUS_FAILED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED,
		activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
		activitypb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT:
		return true
	default:
		return false
	}
}

// isInStartedState includes STARTED and the pending cancel, pause, and reset states.
func (a *Activity) isInStartedState() bool {
	switch a.GetStatus() {
	case activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED:
		return true
	default:
		return false
	}
}

// LifecycleState implements the chasm.Component interface.
func (a *Activity) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	switch a.Status {
	case activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED:
		return chasm.LifecycleStateCompleted
	case activitypb.ACTIVITY_EXECUTION_STATUS_FAILED,
		activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
		activitypb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
		activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED:
		return chasm.LifecycleStateFailed
	default:
		return chasm.LifecycleStateRunning
	}
}

func (a *Activity) ContextMetadata(ctx chasm.Context) map[string]string {
	return a.StoreOrSelf(ctx).TaskMetadata(ctx, a)
}

func (a *Activity) TaskMetadata(_ chasm.Context, _ *Activity) map[string]string {
	md := make(map[string]string, 2)
	if actType := a.GetActivityType().GetName(); actType != "" {
		md[contextutil.MetadataKeyStandaloneActivityType] = actType
	}
	if tq := a.GetTaskQueue().GetName(); tq != "" {
		md[contextutil.MetadataKeyStandaloneActivityTaskQueue] = tq
	}
	if len(md) == 0 {
		return nil
	}
	return md
}

// NewStandaloneActivity creates a new activity component and adds associated tasks to start execution.
func NewStandaloneActivity(
	ctx chasm.MutableContext,
	request *workflowservice.StartActivityExecutionRequest,
) (*Activity, error) {
	visibility, err := chasm.NewVisibilityWithData(
		ctx,
		request.GetSearchAttributes().GetIndexedFields(),
		nil,
	)
	if err != nil {
		return nil, err
	}

	activity := &Activity{
		ActivityState: &activitypb.ActivityState{
			ActivityType:           request.ActivityType,
			TaskQueue:              request.GetTaskQueue(),
			ScheduleToCloseTimeout: request.GetScheduleToCloseTimeout(),
			ScheduleToStartTimeout: request.GetScheduleToStartTimeout(),
			StartToCloseTimeout:    request.GetStartToCloseTimeout(),
			HeartbeatTimeout:       request.GetHeartbeatTimeout(),
			RetryPolicy:            request.GetRetryPolicy(),
			HandoffOptions:         request.GetHandoffOptions(),
			Priority:               request.Priority,
			StartDelay:             request.GetStartDelay(),
			OriginalOptions: &apiactivitypb.ActivityOptions{
				TaskQueue:              common.CloneProto(request.GetTaskQueue()),
				ScheduleToCloseTimeout: common.CloneProto(request.GetScheduleToCloseTimeout()),
				ScheduleToStartTimeout: common.CloneProto(request.GetScheduleToStartTimeout()),
				StartToCloseTimeout:    common.CloneProto(request.GetStartToCloseTimeout()),
				HeartbeatTimeout:       common.CloneProto(request.GetHeartbeatTimeout()),
				RetryPolicy:            common.CloneProto(request.GetRetryPolicy()),
				HandoffOptions:         common.CloneProto(request.GetHandoffOptions()),
				Priority:               common.CloneProto(request.GetPriority()),
				StartDelay:             common.CloneProto(request.GetStartDelay()),
			},
		},
		LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{}),
		RequestData: chasm.NewDataField(ctx, &activitypb.ActivityRequestData{
			Input:                               request.Input,
			Header:                              request.Header,
			PropagatedNexusSerializationContext: request.GetPropagatedNexusSerializationContext(),
			// Dual-write user_metadata to the legacy ActivityRequestData field so that a
			// rolled-back binary (which only reads from here) keeps showing it. The
			// authoritative copy lives on ChasmComponentAttributes.user_metadata; this
			// field will be dropped once a rollback to pre-migration code is no longer
			// supported.
			UserMetadata: request.GetUserMetadata(), //nolint:staticcheck // intentional dual-write for rollback safety
		}),
		Outcome:    chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
		Visibility: chasm.NewComponentField(ctx, visibility),
	}

	if md := request.GetUserMetadata(); md != nil {
		if err := ctx.SetUserMetadata(activity, md); err != nil {
			return nil, err
		}
	}

	activity.ScheduleTime = timestamppb.New(ctx.Now(activity))

	return activity, nil
}

// NewEmbeddedActivity creates execution state owned by a parent workflow.
func NewEmbeddedActivity(
	ctx chasm.MutableContext,
	activityType *commonpb.ActivityType,
	scheduledTime *timestamppb.Timestamp,
	options *apiactivitypb.ActivityOptions,
) *Activity {
	return &Activity{
		ActivityState: &activitypb.ActivityState{
			ActivityType:           activityType,
			ScheduleTime:           scheduledTime,
			TaskQueue:              options.GetTaskQueue(),
			ScheduleToCloseTimeout: options.GetScheduleToCloseTimeout(),
			ScheduleToStartTimeout: options.GetScheduleToStartTimeout(),
			StartToCloseTimeout:    options.GetStartToCloseTimeout(),
			HeartbeatTimeout:       options.GetHeartbeatTimeout(),
			RetryPolicy:            options.GetRetryPolicy(),
			HandoffOptions:         options.GetHandoffOptions(),
			Priority:               options.GetPriority(),
		},
		LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{}),
		Outcome:     chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
	}
}

// buildWorkerCommandTaskToken builds the serialized task token for a worker command.
// The token must match what was sent to the worker in the poll response.
func (a *Activity) buildWorkerCommandTaskToken(ctx chasm.Context, _ chasm.NoValue) ([]byte, error) {
	attempt := a.LastAttempt.Get(ctx)
	key := ctx.ExecutionKey()

	token := tasktoken.NewStandaloneActivityTaskToken(
		key.NamespaceID,
		key.BusinessID, // activityID
		a.GetActivityType().GetName(),
		attempt.GetCount(),
		attempt.GetComponentRef(),
		attempt.GetStartedStamp(),
	)

	return token.Marshal()
}

// HandleStarted updates the activity on recording activity task started and populates the response.
func (a *Activity) HandleStarted(ctx chasm.MutableContext, request *historyservice.RecordActivityTaskStartedRequest) (
	*historyservice.RecordActivityTaskStartedResponse, error,
) {
	lastAttempt := a.LastAttempt.Get(ctx)
	// Return the existing response for a matching retry while the attempt is still in progress.
	if a.isInStartedState() && request.GetRequestId() == lastAttempt.GetStartRequestId() {
		return a.GenerateRecordActivityTaskStartedResponse(ctx, request.GetPollRequest().GetNamespace())
	}
	if lastAttempt.GetStamp() != request.GetStamp() {
		return nil, serviceerrors.NewObsoleteMatchingTask("activity attempt stamp mismatch")
	}

	allowed, err := a.StoreOrSelf(ctx).PrepareStart(ctx, a)
	if err != nil || !allowed {
		return nil, err
	}

	// TODO(F6): Persist and release Matching limiter permits for CHASM activities.
	if err := TransitionStarted.Apply(a, ctx, request); err != nil {
		if errors.Is(err, chasm.ErrInvalidTransition) {
			return nil, serviceerrors.NewObsoleteMatchingTask(err.Error())
		}
		return nil, err
	}
	a.recordLastWorker(ctx, request.GetPollRequest().GetIdentity())
	if dispatchTime := a.dispatchTimeForAttempt(lastAttempt); dispatchTime != nil {
		metrics.TaskScheduleToStartLatency.With(a.taskScheduleToStartMetricsHandler(ctx)).Record(
			lastAttempt.GetStartedTime().AsTime().Sub(dispatchTime.AsTime()),
		)
	}

	if err := a.StoreOrSelf(ctx).OnActivityStarted(ctx, a, request); err != nil {
		return nil, err
	}

	return a.GenerateRecordActivityTaskStartedResponse(ctx, request.GetPollRequest().GetNamespace())
}

// GenerateRecordActivityTaskStartedResponse generates the response for HandleStarted.
func (a *Activity) GenerateRecordActivityTaskStartedResponse(
	ctx chasm.Context,
	namespace string,
) (*historyservice.RecordActivityTaskStartedResponse, error) {
	lastHeartbeat, _ := a.LastHeartbeat.TryGet(ctx)
	attempt := a.LastAttempt.Get(ctx)
	links := ctx.Links(a)
	scheduledTime, startedTime := a.taskResponseTimes(attempt)

	var handoffAttempt int32
	if a.GetHandoffOptions() != nil {
		handoffAttempt = attempt.GetHandoffState().GetCount()
	}

	response := &historyservice.RecordActivityTaskStartedResponse{
		StartedTime:                 startedTime,
		HandoffAttempt:              handoffAttempt,
		HandoffOptions:              a.GetHandoffOptions(),
		Attempt:                     attempt.GetCount(),
		Priority:                    a.GetPriority(),
		RetryPolicy:                 a.GetRetryPolicy(),
		WorkflowNamespace:           namespace,
		HeartbeatDetails:            lastHeartbeat.GetDetails(),
		CurrentAttemptScheduledTime: scheduledTime,
		ScheduledEvent: &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
			EventTime: a.GetScheduleTime(),
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
				ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
					ActivityType:           a.GetActivityType(),
					TaskQueue:              a.GetTaskQueue(),
					ScheduleToCloseTimeout: a.GetScheduleToCloseTimeout(),
					ScheduleToStartTimeout: a.GetScheduleToStartTimeout(),
					StartToCloseTimeout:    a.workerStartToCloseTimeout(),
					HeartbeatTimeout:       a.GetHeartbeatTimeout(),
				},
			},
			Links: links,
		},
	}
	if err := a.StoreOrSelf(ctx).PopulateStartedResponse(ctx, a, response); err != nil {
		return nil, err
	}

	return response, nil
}

// workerStartToCloseTimeout returns the start-to-close timeout to send to a worker. With handoff
// options, an unset timeout stays disabled on the server. The Go SDK treats a zero start-to-close
// timeout as an immediate deadline, so use schedule-to-close as a fallback when it is set. The SDK
// still caps the attempt deadline at the Activity's absolute schedule-to-close deadline.
func (a *Activity) workerStartToCloseTimeout() *durationpb.Duration {
	if a.GetStartToCloseTimeout().AsDuration() <= 0 && a.GetScheduleToCloseTimeout().AsDuration() > 0 {
		return a.GetScheduleToCloseTimeout()
	}

	return a.GetStartToCloseTimeout()
}

// OnActivityClosed applies the close mutation and schedules standalone completion callbacks.
func (a *Activity) OnActivityClosed(
	ctx chasm.MutableContext,
	_ *Activity,
	event CloseEvent,
	applyFn func(chasm.MutableContext) error,
) error {
	if err := applyFn(ctx); err != nil {
		return err
	}

	switch event.Type {
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		emitPayloadSizeMetric(
			a.baseMetricsHandler(ctx, metrics.HistoryRespondActivityTaskCompletedScope),
			a.ClosingOutcome(ctx).GetResult().Size(),
		)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		// Standalone activities record this metric here; workflow owners record it when writing the failure history event.
		emitPayloadSizeMetric(
			a.baseMetricsHandler(ctx, metrics.HistoryRespondActivityTaskFailedScope),
			event.Failure.Size(),
		)
	default:
		// Other terminal events do not have a result or failure payload to record.
	}

	return callback.ScheduleCompletionCallbacks(ctx, a)
}

func (a *Activity) OnActivityStarted(
	ctx chasm.MutableContext,
	_ *Activity,
	request *historyservice.RecordActivityTaskStartedRequest,
) error {
	// Standalone cancellation reconstructs the token using the reference sent to Matching.
	attempt := a.LastAttempt.Get(ctx)
	attempt.ComponentRef = request.GetComponentRef()
	attempt.WorkerControlTaskQueue = request.GetPollRequest().GetWorkerControlTaskQueue()
	return nil
}

func (a *Activity) LoadOriginalOptions(chasm.Context, *Activity) (*apiactivitypb.ActivityOptions, error) {
	return a.GetOriginalOptions(), nil
}

func (a *Activity) OnActivityCancelRequested(ctx chasm.MutableContext, _ *Activity) {
	config := activityContextFromChasm(ctx).config
	if !config.EnableCancelActivityWorkerCommand(ctx.NamespaceEntry().Name().String()) {
		return
	}

	controlQueue := a.LastAttempt.Get(ctx).GetWorkerControlTaskQueue()
	if controlQueue == "" {
		return
	}

	ctx.AddTask(
		a,
		chasm.TaskAttributes{Destination: controlQueue},
		&activitypb.WorkerCommandDispatchTask{
			Command: &activitypb.WorkerCommandDispatchTask_Cancel{},
		},
	)
}

func (a *Activity) PrepareAddActivityTaskRequest(chasm.Context, *Activity, *matchingservice.AddActivityTaskRequest) error {
	return nil
}

func (a *Activity) PopulateStartedResponse(ctx chasm.Context, _ *Activity, response *historyservice.RecordActivityTaskStartedResponse) error {
	requestData := a.RequestData.Get(ctx)
	key := ctx.ExecutionKey()
	attributes := response.GetScheduledEvent().GetActivityTaskScheduledEventAttributes()
	attributes.ActivityId = key.BusinessID
	attributes.Input = requestData.GetInput()
	attributes.Header = requestData.GetHeader()
	response.ActivityRunId = key.RunID
	response.NexusSerializationContext = requestData.GetPropagatedNexusSerializationContext()

	return nil
}

func (a *Activity) WorkflowTypeName() string {
	return WorkflowTypeTag
}

// effectiveUserMetadata returns the activity's user metadata, preferring the
// framework-level ChasmComponentAttributes.user_metadata and falling back to
// the legacy ActivityRequestData.user_metadata for activities persisted before
// the migration.
func (a *Activity) effectiveUserMetadata(ctx chasm.Context) *sdkpb.UserMetadata {
	if md := ctx.UserMetadata(a); md != nil {
		return md
	}

	requestData, _ := a.RequestData.TryGet(ctx)
	return requestData.GetUserMetadata() //nolint:staticcheck // deprecated, read-only fallback
}

// attachLinks records the given links on the activity keyed by requestID. Duplicates
// within the same batch are skipped. If the requestID has already been used to attach
// links the call is a no-op, making retries idempotent even after the activity has
// closed. Returns an error if the activity is closed (and the requestID is new), or
// if the per-execution link aggregates would be exceeded.
//
// IMPORTANT: Only aggregate validations are performed here. The links are assumed to
// have already been checked individually by the frontend via [commonlinks.Validator.Validate].
func (a *Activity) attachLinks(ctx chasm.MutableContext, links []*commonpb.Link, requestID string, validator commonlinks.Validator, namespaceName string) error {
	if len(links) == 0 {
		return nil
	}
	// Idempotency check must run before IsClosed: if a prior attach succeeded but
	// the response was lost and the activity closed before the client retried, we
	// must still return success rather than FailedPrecondition for work already
	// persisted.
	priorForRequest, err := ctx.RequestLinks(a, requestID)
	if err != nil {
		return err
	}
	if len(priorForRequest) > 0 {
		return nil
	}
	if a.LifecycleState(ctx).IsClosed() {
		return serviceerror.NewFailedPrecondition("cannot attach links to a closed activity")
	}
	linkUsage := commonlinks.UsageOf(ctx.Links(a))
	if err := validator.ValidateAdditions(namespaceName, links, linkUsage); err != nil {
		return err
	}
	return ctx.SetRequestLinks(a, requestID, links)
}

// HandleCompleted updates the activity on activity completion.
func (a *Activity) HandleCompleted(
	ctx chasm.MutableContext,
	event RespondCompletedEvent,
) (*historyservice.RespondActivityTaskCompletedResponse, error) {
	if err := a.validateActivityTaskToken(ctx, event.Token, event.Request.GetNamespaceId(), true); err != nil {
		return nil, err
	}

	enrichedHandler := a.completionMetricsHandler(ctx, metrics.HistoryRespondActivityTaskCompletedScope)

	if err := TransitionCompleted.Apply(a, ctx, completeEvent{
		req:             event.Request,
		enrichedHandler: enrichedHandler,
	}); err != nil {
		return nil, err
	}
	a.recordLastWorker(ctx, event.Request.GetCompleteRequest().GetIdentity())

	return &historyservice.RespondActivityTaskCompletedResponse{}, nil
}

// HandleFailed updates the activity on activity failure. if the activity is retryable, it will be rescheduled
// for retry instead.
func (a *Activity) HandleFailed(
	ctx chasm.MutableContext,
	event RespondFailedEvent,
) (*historyservice.RespondActivityTaskFailedResponse, error) {
	if err := a.validateActivityTaskToken(ctx, event.Token, event.Request.GetNamespaceId(), false); err != nil {
		return nil, err
	}

	enrichedHandler := a.completionMetricsHandler(ctx, metrics.HistoryRespondActivityTaskFailedScope)
	failedRequest := event.Request.GetFailedRequest()
	failure := failedRequest.GetFailure()

	if details := failedRequest.GetLastHeartbeatDetails(); details != nil {
		heartbeat := a.getOrCreateLastHeartbeat(ctx)
		heartbeat.Details = details
		heartbeat.RecordedTime = timestamppb.New(ctx.Now(a))
		heartbeat.TotalHeartbeatCount++
		a.emitHeartbeatMetrics(ctx, details)
	}

	nextRetryDelay := failure.GetApplicationFailureInfo().GetNextRetryDelay().AsDuration()
	retryState, err := a.tryReschedule(ctx, retryEvent{
		overridingRetryInterval: nextRetryDelay, failure: failure,
	})
	if err != nil {
		return nil, err
	}
	if retryState == enumspb.RETRY_STATE_IN_PROGRESS {
		a.emitOnAttemptFailedMetrics(ctx, enrichedHandler)
		a.recordLastWorker(ctx, failedRequest.GetIdentity())

		return &historyservice.RespondActivityTaskFailedResponse{}, nil
	}

	// TODO: Close standalone activities as TIMED_OUT with retry state TIMEOUT for reported
	// schedule-to-start and schedule-to-close timeouts. Keep ActivityTaskFailed for workflow activities.
	// https://github.com/temporalio/temporal/pull/11493
	if err := TransitionFailed.Apply(a, ctx, failedEvent{
		req:             event.Request,
		retryState:      retryState,
		enrichedHandler: enrichedHandler,
	}); err != nil {
		return nil, err
	}
	a.recordLastWorker(ctx, failedRequest.GetIdentity())

	return &historyservice.RespondActivityTaskFailedResponse{}, nil
}

// HandleCanceled updates the activity on activity canceled.
func (a *Activity) HandleCanceled(
	ctx chasm.MutableContext,
	event RespondCancelledEvent,
) (*historyservice.RespondActivityTaskCanceledResponse, error) {
	if err := a.validateActivityTaskToken(ctx, event.Token, event.Request.GetNamespaceId(), false); err != nil {
		return nil, err
	}
	if !TransitionCanceled.Possible(a) {
		return nil, consts.ErrActivityTaskNotCancelRequested
	}

	metricsHandler := a.completionMetricsHandler(ctx, metrics.HistoryRespondActivityTaskCanceledScope)

	if err := TransitionCanceled.Apply(a, ctx, cancelEvent{
		identity:       event.Request.GetCancelRequest().GetIdentity(),
		details:        event.Request.GetCancelRequest().GetDetails(),
		metricsHandler: metricsHandler,
		fromStatus:     a.GetStatus(),
	}); err != nil {
		return nil, err
	}
	a.recordLastWorker(ctx, event.Request.GetCancelRequest().GetIdentity())

	return &historyservice.RespondActivityTaskCanceledResponse{}, nil
}

func (a *Activity) recordLastWorker(
	ctx chasm.MutableContext,
	identity string,
) {
	attempt := a.LastAttempt.Get(ctx)
	attempt.LastWorkerIdentity = identity
	if !activityContextFromChasm(ctx).config.EnablePrincipalPropagation(ctx.NamespaceEntry().Name().String()) {
		attempt.LastWorkerPrincipal = nil
		return
	}
	principalType := ctx.RequestHeader(headers.PrincipalTypeHeaderName)
	principalName := ctx.RequestHeader(headers.PrincipalNameHeaderName)
	if principalType != "" || principalName != "" {
		attempt.LastWorkerPrincipal = &commonpb.Principal{
			Type: principalType,
			Name: principalName,
		}
		return
	}
	attempt.LastWorkerPrincipal = nil
}

// Terminate implements the chasm.RootComponent interface.
func (a *Activity) Terminate(
	ctx chasm.MutableContext,
	req chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	if req.RequestID != "" && a.GetTerminateState().GetRequestId() == req.RequestID {
		return chasm.TerminateComponentResponse{}, nil
	}

	if a.isTerminal() {
		return chasm.TerminateComponentResponse{}, a.errClosed()
	}

	// TODO: Send worker commands when an activity is terminated. See Validate in
	// worker_command_task_handler.go for why this is not yet supported.

	metricsHandler := a.enrichedMetricsHandler(ctx, metrics.ActivityTerminatedScope)
	return chasm.TerminateComponentResponse{}, TransitionTerminated.Apply(a, ctx, terminateEvent{
		request:        req,
		metricsHandler: metricsHandler,
		fromStatus:     a.GetStatus(),
	})
}

// getOrCreateLastHeartbeat retrieves the last heartbeat state, initializing it if not present. The heartbeat is lazily created
// to avoid unnecessary writes when heartbeats are not used.
func (a *Activity) getOrCreateLastHeartbeat(ctx chasm.MutableContext) *activitypb.ActivityHeartbeatState {
	heartbeat, ok := a.LastHeartbeat.TryGet(ctx)
	if !ok {
		heartbeat = &activitypb.ActivityHeartbeatState{}
		a.LastHeartbeat = chasm.NewDataField(ctx, heartbeat)
	}
	return heartbeat
}

// lastHeartbeatDetails returns the details recorded by the most recent heartbeat, or nil if
// the activity never heartbeated.
func (a *Activity) lastHeartbeatDetails(ctx chasm.Context) *commonpb.Payloads {
	heartbeat, ok := a.LastHeartbeat.TryGet(ctx)
	if !ok {
		return nil
	}
	return heartbeat.GetDetails()
}

// RecordHeartbeat records a heartbeat for the activity.
func (a *Activity) RecordHeartbeat(
	ctx chasm.MutableContext,
	input WithToken[*historyservice.RecordActivityTaskHeartbeatRequest],
) (*historyservice.RecordActivityTaskHeartbeatResponse, error) {
	err := a.validateActivityTaskToken(ctx, input.Token, input.Request.GetNamespaceId(), false)
	if err != nil {
		return nil, err
	}
	details := input.Request.GetHeartbeatRequest().GetDetails()
	prevHeartbeat, _ := a.LastHeartbeat.TryGet(ctx)
	a.LastHeartbeat = chasm.NewDataField(ctx, &activitypb.ActivityHeartbeatState{
		RecordedTime:        timestamppb.New(ctx.Now(a)),
		Details:             details,
		TotalHeartbeatCount: prevHeartbeat.GetTotalHeartbeatCount() + 1,
	})

	heartbeatTimeout := a.GetHeartbeatTimeout().AsDuration()
	if options := a.GetHandoffOptions(); options != nil {
		heartbeatTimeout = activeHeartbeatTimeout(
			a.GetHandedOff(), heartbeatTimeout, options.GetHeartbeatTimeout().AsDuration())
	}

	if heartbeatTimeout > 0 {
		ctx.AddTask(
			a,
			chasm.TaskAttributes{
				ScheduledTime: ctx.Now(a).Add(heartbeatTimeout),
			},
			&activitypb.HeartbeatTimeoutTask{
				Stamp: a.LastAttempt.Get(ctx).GetStamp(),
			},
		)
	}
	a.emitHeartbeatMetrics(ctx, details)

	response := &historyservice.RecordActivityTaskHeartbeatResponse{}
	switch a.Status {
	case activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED:
		response.CancelRequested = true
	case activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED:
		response.ActivityReset = true
	case activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED:
		response.ActivityPaused = true
	default:
		// no-op
	}
	return response, nil
}

// StoreOrSelf returns the store for the activity. If the store is not set as a field (e.g.
// standalone activities), it returns the activity itself.
func (a *Activity) StoreOrSelf(ctx chasm.Context) ActivityStore {
	store, ok := a.Store.TryGet(ctx)
	if ok {
		return store
	}
	return a
}

// validateActivityTaskToken validates a task token against the current activity state.
//
// allowForceCompleteWithNoAttempt permits a by-ID token to pass even though the activity has no
// attempt in progress (Scheduled or Paused). Only HandleCompleted sets this, mirroring the
// workflow-activity behavior of letting RespondActivityTaskCompletedById force-complete an
// activity before any worker has started it.
func (a *Activity) validateActivityTaskToken(
	ctx chasm.Context,
	token *tokenspb.Task,
	requestNamespaceID string,
	allowForceCompleteWithNoAttempt bool,
) error {
	forceCompleteWithNoAttempt := allowForceCompleteWithNoAttempt &&
		token.Attempt == ByIDTokenAttempt &&
		!a.isInStartedState()
	if !a.isInStartedState() && !forceCompleteWithNoAttempt {
		return serviceerror.NewNotFound("activity task not found")
	}
	if token.Attempt != ByIDTokenAttempt && token.Attempt != a.LastAttempt.Get(ctx).GetCount() {
		return serviceerror.NewNotFound("activity task not found")
	}

	if !a.isActivityTaskStampValid(ctx, token) {
		return serviceerror.NewNotFound("activity task not found")
	}

	ref, err := chasm.DeserializeComponentRef(token.GetComponentRef())
	if err != nil {
		return serviceerror.NewInvalidArgument("malformed token")
	}

	// Validate that the request namespace matches the token's namespace.
	// This prevents cross-namespace token reuse attacks where an attacker could use a valid token from namespace B to
	// complete an activity in namespace A.
	if requestNamespaceID != ref.NamespaceID {
		return serviceerror.NewInvalidArgument("token does not match namespace")
	}

	return nil
}

// SearchAttributes implements chasm.VisibilitySearchAttributesProvider interface.
// Returns the current search attribute values for this activity execution.
func (a *Activity) SearchAttributes(_ chasm.Context) []chasm.SearchAttributeKeyValue {
	return []chasm.SearchAttributeKeyValue{
		TypeSearchAttribute.Value(a.GetActivityType().GetName()),
		StatusSearchAttribute.Value(InternalStatusToAPIStatus(a.GetStatus()).String()),
		chasm.SearchAttributeTaskQueue.Value(a.GetTaskQueue().GetName()),
		chasm.SearchAttributeExecutionTime.Value(a.firstDispatchTime()),
	}
}

// HandleHandoff durably records the first handoff of the current activity task.
func (a *Activity) HandleHandoff(
	ctx chasm.MutableContext,
	input WithToken[*activitypb.RespondActivityTaskHandoffRequest],
) (*HandoffResult, error) {
	if input.Token.GetAttempt() <= 0 {
		return nil, serviceerror.NewInvalidArgument("handoff requires a token for a started activity task")
	}

	if err := a.validateActivityTaskToken(ctx, input.Token, input.Request.GetNamespaceId(), false); err != nil {
		return nil, err
	}

	if !a.GetHandedOff() && a.GetHandoffOptions() == nil && !a.StoreOrSelf(ctx).HandoffEnabled(ctx) {
		return nil, serviceerror.NewUnimplemented("activity handoff is disabled")
	}

	result := &HandoffResult{Response: &workflowservice.RespondActivityTaskHandoffResponse{}}
	if a.GetHandedOff() {
		return result, nil
	}

	a.HandedOff = true
	a.HandoffTime = timestamppb.New(ctx.Now(a))

	if a.GetHandoffOptions() != nil {
		// Bump Stamp to invalidate the start-to-handoff and pre-handoff heartbeat timers.
		// External completion can still use the original token because validation checks StartedStamp.
		// The carried start-to-close timer uses StartToCloseStamp.
		a.LastAttempt.Get(ctx).Stamp++
		if err := a.issueHandoffTimers(ctx, false, true); err != nil {
			return nil, err
		}
	}

	a.recordLastWorker(ctx, input.Request.GetFrontendRequest().GetIdentity())
	result.NewlyRecorded = true
	result.MetricsHandler = a.enrichedMetricsHandler(ctx, metrics.HistoryRespondActivityTaskHandoffScope)

	return result, nil
}

func (a *Activity) clearHandoffState() {
	a.HandedOff = false
	a.HandoffTime = nil
}

// isActivityTaskStampValid matches the token against StartedStamp, which stays fixed through handoff
// and option updates. Handoff retries reuse the attempt number, so opted-in worker tokens require
// nonzero matching stamps. Missing stamps remain allowed without handoff options or for by-ID
// operations; otherwise, both stamps must match.
func (a *Activity) isActivityTaskStampValid(ctx chasm.Context, token *tokenspb.Task) bool {
	tokenStamp := token.GetActivityAttemptStamp()
	startedStamp := a.LastAttempt.Get(ctx).GetStartedStamp()
	if tokenStamp == 0 || startedStamp == 0 {
		return a.GetHandoffOptions() == nil || token.GetAttempt() == ByIDTokenAttempt
	}

	return tokenStamp == startedStamp
}

// CanDispatch always permits standalone dispatch; no parent workflow checks apply.
func (a *Activity) CanDispatch(chasm.Context) bool { return true }

func (a *Activity) HandoffEnabled(ctx chasm.Context) bool {
	return activityContextFromChasm(ctx).config.StandaloneHandoffEnabled(ctx.NamespaceEntry().Name().String())
}

// WorkflowHandoffEnabled reports whether handoff is enabled for workflow-owned activities.
func WorkflowHandoffEnabled(ctx chasm.Context) bool {
	return activityContextFromChasm(ctx).config.WorkflowActivityHandoffEnabled(ctx.NamespaceEntry().Name().String())
}

func (a *Activity) PrepareStart(chasm.MutableContext, *Activity) (bool, error) { return true, nil }

func (a *Activity) PrepareRetry(chasm.MutableContext, *Activity) error { return nil }

// WorkflowActivityAttempt returns execution values for workflow history and pause rules.
func (a *Activity) WorkflowActivityAttempt(ctx chasm.Context) chasm.WorkflowActivityAttempt {
	attempt := a.LastAttempt.Get(ctx)
	result := chasm.WorkflowActivityAttempt{
		TaskActive:      a.HasActiveTask(),
		Attempt:         attempt.GetCount(),
		RequestID:       attempt.GetStartRequestId(),
		StartedTime:     attempt.GetStartedTime(),
		TaskStartedTime: attempt.GetStartedTime(),
		ScheduledTime:   attempt.GetDispatchTime(),
		CompleteTime:    attempt.GetCompleteTime(),
		TaskQueue:       a.GetTaskQueue().GetName(),
		WorkerIdentity:  attempt.GetLastWorkerIdentity(),
		LastFailure:     attempt.GetLastFailureDetails().GetFailure(),
	}

	// Clear the returned start time when no task is active and no handoff retry is pending.
	if !result.TaskActive && attempt.GetPendingRetryType() != activitypb.ACTIVITY_RETRY_TYPE_HANDOFF {
		result.StartedTime = nil
	}

	return result
}

// RetainedRetryFailure returns the stored retry failure included in the workflow-wide size limit.
func (a *Activity) RetainedRetryFailure(ctx chasm.Context) *failurepb.Failure {
	return a.LastAttempt.Get(ctx).GetLastFailureDetails().GetFailure()
}

func (a *Activity) HasActiveTask() bool { return a.isInStartedState() }

func (a *Activity) RestoreCancelRequested() {
	a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED
}
