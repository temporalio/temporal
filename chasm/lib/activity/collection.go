package activity

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	collectionpb "go.temporal.io/server/chasm/lib/activity/gen/activitycollectionpb/v1"
	activitystatepb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
)

const (
	maxCollectionItems        = 100
	maxCollectionRequestBytes = 512 * 1024
	maxCollectionOutcomeBytes = 8 * 1024
)

func collectionOutcomeTooLarge(kind string) *failurepb.Failure {
	return &failurepb.Failure{
		Message: "activity collection " + kind + " exceeds 8 KiB",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true},
		},
	}
}

// ActivityCollection shares one execution across independently dispatched activities.
type ActivityCollection struct {
	chasm.UnimplementedComponent
	*collectionpb.ActivityCollectionState

	Items      chasm.Map[string, *Activity]
	Visibility chasm.Field[*chasm.Visibility]
}

func (c *ActivityCollection) LifecycleState(chasm.Context) chasm.LifecycleState {
	if c.GetRemaining() > 0 {
		return chasm.LifecycleStateRunning
	}
	if c.GetFailed() {
		return chasm.LifecycleStateFailed
	}
	return chasm.LifecycleStateCompleted
}

func (c *ActivityCollection) ContextMetadata(chasm.Context) map[string]string {
	return map[string]string{
		contextutil.MetadataKeyStandaloneActivityType:      c.GetActivityType(),
		contextutil.MetadataKeyStandaloneActivityTaskQueue: c.GetTaskQueue(),
	}
}

func (c *ActivityCollection) Terminate(ctx chasm.MutableContext, req chasm.TerminateComponentRequest) (chasm.TerminateComponentResponse, error) {
	for _, field := range c.Items {
		item := field.Get(ctx)
		if !item.isTerminal() {
			if _, err := item.Terminate(ctx, req); err != nil {
				return chasm.TerminateComponentResponse{}, err
			}
		}
	}
	return chasm.TerminateComponentResponse{}, nil
}

// RecordActivityClosed is called by successful terminal transitions only.
func (c *ActivityCollection) RecordActivityClosed(failed bool) {
	c.Remaining--
	c.Failed = c.GetFailed() || failed
}

func (c *ActivityCollection) poll(ctx chasm.Context) (*collectionpb.PollActivityCollectionResponse, bool, error) {
	if !c.LifecycleState(ctx).IsClosed() {
		return nil, false, nil
	}
	response := &collectionpb.PollActivityCollectionResponse{
		Closed:   true,
		Outcomes: make([]*collectionpb.ActivityCollectionOutcome, 0, len(c.Items)),
	}
	for _, id := range slices.Sorted(maps.Keys(c.Items)) {
		outcome := c.Items[id].Get(ctx).outcome(ctx)
		item := &collectionpb.ActivityCollectionOutcome{ActivityId: id}
		switch value := outcome.GetValue().(type) {
		case *activitypb.ActivityExecutionOutcome_Failure:
			item.Outcome = &collectionpb.ActivityCollectionOutcome_Failure{Failure: common.CloneProto(value.Failure)}
		case *activitypb.ActivityExecutionOutcome_Result:
			item.Outcome = &collectionpb.ActivityCollectionOutcome_Result{Result: common.CloneProto(value.Result)}
		default:
			return nil, false, serviceerror.NewInternal("closed activity collection item is missing its outcome")
		}
		response.Outcomes = append(response.Outcomes, item)
	}
	return response, true, nil
}

func newActivityCollection(
	ctx chasm.MutableContext,
	count int,
	activityType string,
	taskQueue string,
) (*ActivityCollection, error) {
	visibility, err := chasm.NewVisibilityWithData(ctx, nil, nil)
	if err != nil {
		return nil, err
	}
	return &ActivityCollection{
		ActivityCollectionState: &collectionpb.ActivityCollectionState{
			Remaining:    int32(count),
			ActivityType: activityType,
			TaskQueue:    taskQueue,
		},
		Items:      make(chasm.Map[string, *Activity], count),
		Visibility: chasm.NewComponentField(ctx, visibility),
	}, nil
}

func (c *ActivityCollection) scheduleItem(
	ctx chasm.MutableContext,
	id string,
	request *workflowservice.StartActivityExecutionRequest,
) error {
	a, err := newStandaloneActivity(ctx, request, true)
	if err != nil {
		return err
	}
	a.CollectionItemId = id
	if err := TransitionScheduled.Apply(a, ctx, nil); err != nil {
		return err
	}
	c.Items[id] = chasm.NewComponentField(ctx, a)
	return nil
}

// StartActivityCollection handles the History side of the experiment.
func (h *handler) StartActivityCollection(ctx context.Context, req *collectionpb.StartActivityCollectionRequest) (*collectionpb.StartActivityCollectionResponse, error) {
	if !h.config.EnableCollectionFanout(req.GetNamespace()) {
		return nil, serviceerror.NewFailedPrecondition("activity collection fan-out is disabled")
	}
	key := chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetCollectionId()}
	started, err := chasm.StartExecution(ctx, key, func(ctx chasm.MutableContext, _ chasm.NoValue) (*ActivityCollection, error) {
		collection, err := newActivityCollection(ctx, len(req.GetItems()), req.GetActivityType(), req.GetTaskQueue())
		if err != nil {
			return nil, err
		}
		for _, item := range req.GetItems() {
			err := collection.scheduleItem(ctx, item.GetActivityId(), &workflowservice.StartActivityExecutionRequest{
				ActivityType:           &commonpb.ActivityType{Name: req.GetActivityType()},
				TaskQueue:              &taskqueuepb.TaskQueue{Name: req.GetTaskQueue()},
				Input:                  item.GetInput(),
				ScheduleToCloseTimeout: req.GetScheduleToCloseTimeout(),
				ScheduleToStartTimeout: req.GetScheduleToCloseTimeout(),
				StartToCloseTimeout:    req.GetStartToCloseTimeout(),
				HeartbeatTimeout:       req.GetHeartbeatTimeout(),
				RetryPolicy:            common.CloneProto(req.GetRetryPolicy()),
			})
			if err != nil {
				return nil, err
			}
		}
		return collection, nil
	}, nil, chasm.WithRequestID(req.GetRequestId()),
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyRejectDuplicate, chasm.BusinessIDConflictPolicyFail),
	)
	if err != nil {
		return nil, err
	}
	return &collectionpb.StartActivityCollectionResponse{RunId: started.ExecutionKey.RunID}, nil
}

// PollActivityCollection uses the same deadline-buffered polling pattern as an individual activity.
func (h *handler) PollActivityCollection(ctx context.Context, req *collectionpb.PollActivityCollectionRequest) (*collectionpb.PollActivityCollectionResponse, error) {
	ref := chasm.NewComponentRef[*ActivityCollection](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetCollectionId(),
		RunID:       req.GetRunId(),
	})
	pollCtx, cancel := contextutil.WithDeadlineBuffer(ctx, h.config.LongPollTimeout(req.GetNamespace()), h.config.LongPollBuffer(req.GetNamespace()))
	defer cancel()
	response, _, err := chasm.PollComponent(pollCtx, ref, func(c *ActivityCollection, ctx chasm.Context, _ chasm.NoValue) (*collectionpb.PollActivityCollectionResponse, bool, error) {
		return c.poll(ctx)
	}, nil)
	if err != nil && pollCtx.Err() != nil {
		return &collectionpb.PollActivityCollectionResponse{}, nil
	}
	return response, err
}

type collectionFrontend struct {
	collectionpb.UnimplementedActivityCollectionServiceServer
	config     *Config
	namespaces namespace.Registry
	history    collectionpb.ActivityCollectionServiceClient
}

func registerCollectionFrontend(server *grpc.Server, config *Config, namespaces namespace.Registry, history collectionpb.ActivityCollectionServiceClient) {
	collectionpb.RegisterActivityCollectionServiceServer(server, &collectionFrontend{
		config:     config,
		namespaces: namespaces,
		history:    history,
	})
}

func (h *collectionFrontend) StartActivityCollection(ctx context.Context, req *collectionpb.StartActivityCollectionRequest) (*collectionpb.StartActivityCollectionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) || !h.config.EnableCollectionFanout(req.GetNamespace()) {
		return nil, serviceerror.NewFailedPrecondition("activity collection fan-out is disabled")
	}
	if len(req.GetItems()) == 0 || len(req.GetItems()) > maxCollectionItems || req.Size() > maxCollectionRequestBytes {
		return nil, serviceerror.NewInvalidArgument("activity collection must contain 1 to 100 items and fit within 512 KiB")
	}
	if req.GetScheduleToCloseTimeout().AsDuration() <= 0 {
		return nil, serviceerror.NewInvalidArgument("activity collection requires a positive schedule-to-close timeout")
	}
	maxID := h.config.MaxIDLengthLimit()
	if req.GetRequestId() == "" || len(req.GetRequestId()) > maxID {
		return nil, serviceerror.NewInvalidArgument("a valid collection request ID is required")
	}
	seen := make(map[string]struct{}, len(req.GetItems()))
	for _, item := range req.GetItems() {
		id := item.GetActivityId()
		if _, ok := seen[id]; ok || id == "" || len(id) > maxID {
			return nil, serviceerror.NewInvalidArgument("each activity collection item needs a valid, unique activity ID")
		}
		seen[id] = struct{}{}
	}
	req = common.CloneProto(req)
	options := &activitypb.ActivityOptions{
		TaskQueue:              &taskqueuepb.TaskQueue{Name: req.GetTaskQueue()},
		ScheduleToCloseTimeout: req.GetScheduleToCloseTimeout(),
		StartToCloseTimeout:    req.GetStartToCloseTimeout(),
		HeartbeatTimeout:       req.GetHeartbeatTimeout(),
		RetryPolicy:            req.GetRetryPolicy(),
	}
	if options.RetryPolicy == nil {
		options.RetryPolicy = &commonpb.RetryPolicy{}
	}
	if err := ValidateAndNormalizeStandaloneActivity(req.GetCollectionId(), req.GetActivityType(), h.config.DefaultActivityRetryPolicy, maxID, namespace.Name(req.GetNamespace()), options, nil); err != nil {
		return nil, err
	}
	namespaceID, err := h.namespaces.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}
	req.NamespaceId = namespaceID.String()
	req.TaskQueue = options.TaskQueue.GetName()
	req.ScheduleToCloseTimeout = options.ScheduleToCloseTimeout
	req.StartToCloseTimeout = options.StartToCloseTimeout
	req.HeartbeatTimeout = options.HeartbeatTimeout
	req.RetryPolicy = options.RetryPolicy
	return h.history.StartActivityCollection(ctx, req)
}

func (h *collectionFrontend) PollActivityCollection(ctx context.Context, req *collectionpb.PollActivityCollectionRequest) (*collectionpb.PollActivityCollectionResponse, error) {
	if req.GetCollectionId() == "" || len(req.GetCollectionId()) > h.config.MaxIDLengthLimit() || uuid.Validate(req.GetRunId()) != nil {
		return nil, serviceerror.NewInvalidArgument("valid collection and run IDs are required")
	}
	namespaceID, err := h.namespaces.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}
	req = common.CloneProto(req)
	req.NamespaceId = namespaceID.String()
	return h.history.PollActivityCollection(ctx, req)
}

const (
	serverBatchRecoveryWindow = time.Minute
	serverBatchMaxLifetime    = 5 * time.Minute
)

// ActivityBatchLocator is the immutable reservation for one test activity ID.
type ActivityBatchLocator struct {
	chasm.UnimplementedComponent
	*activitystatepb.ActivityBatchLocatorState
}

func (l *ActivityBatchLocator) LifecycleState(chasm.Context) chasm.LifecycleState {
	if l.GetExpired() {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (*ActivityBatchLocator) ContextMetadata(chasm.Context) map[string]string {
	return nil
}

func (l *ActivityBatchLocator) Terminate(
	_ chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	l.expire()
	return chasm.TerminateComponentResponse{}, nil
}

func (l *ActivityBatchLocator) expire() {
	l.Expired = true
	l.GetLocation().ProposedItems = nil
}
