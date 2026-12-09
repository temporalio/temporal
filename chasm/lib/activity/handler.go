package activity

import (
	"context"
	"errors"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	collectionpb "go.temporal.io/server/chasm/lib/activity/gen/activitycollectionpb/v1"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/callback"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/contextutil"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/resource"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	businessIDReusePolicyMap = map[enumspb.ActivityIdReusePolicy]chasm.BusinessIDReusePolicy{
		enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE:             chasm.BusinessIDReusePolicyAllowDuplicate,
		enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY: chasm.BusinessIDReusePolicyAllowDuplicateFailedOnly,
		enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE:            chasm.BusinessIDReusePolicyRejectDuplicate,
	}

	businessIDConflictPolicyMap = map[enumspb.ActivityIdConflictPolicy]chasm.BusinessIDConflictPolicy{
		enumspb.ACTIVITY_ID_CONFLICT_POLICY_FAIL:         chasm.BusinessIDConflictPolicyFail,
		enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING: chasm.BusinessIDConflictPolicyUseExisting,
	}
)

// DeleteBatchLocatorFn removes a locator after its owning collection expires.
type DeleteBatchLocatorFn func(context.Context, *activitypb.DeleteActivityBatchLocatorRequest) error

type handler struct {
	activitypb.UnimplementedActivityServiceServer
	collectionpb.UnimplementedActivityCollectionServiceServer
	activitypb.UnimplementedActivityBatchHistoryServiceServer
	config             *Config
	historyHandler     historyservice.HistoryServiceServer
	callbackValidator  callbacks.Validator
	linkValidator      commonlinks.Validator
	logger             log.Logger
	metricsHandler     metrics.Handler
	matchingClient     resource.MatchingClient
	namespaceRegistry  namespace.Registry
	deleteBatchLocator DeleteBatchLocatorFn
}

func newHandler(
	config *Config,
	historyHandler historyservice.HistoryServiceServer,
	callbackValidator callbacks.Validator,
	linkValidator commonlinks.Validator,
	metricsHandler metrics.Handler,
	logger log.Logger,
	matchingClient resource.MatchingClient,
	namespaceRegistry namespace.Registry,
	deleteBatchLocator DeleteBatchLocatorFn,
) *handler {
	return &handler{
		config:             config,
		historyHandler:     historyHandler,
		callbackValidator:  callbackValidator,
		linkValidator:      linkValidator,
		logger:             logger,
		metricsHandler:     metricsHandler,
		matchingClient:     matchingClient,
		namespaceRegistry:  namespaceRegistry,
		deleteBatchLocator: deleteBatchLocator,
	}
}

// StartActivityExecution schedules an activity execution. Note that while external callers refer to
// this as "start", the start transition in fact happens later, in response to the activity task in
// matching being delivered to a worker poll request.
func (h *handler) StartActivityExecution(ctx context.Context, req *activitypb.StartActivityExecutionRequest) (*activitypb.StartActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()
	var eagerTaskData *eagerActivityTaskData

	reusePolicy, conflictPolicy, err := businessIDPolicies(frontendReq)
	if err != nil {
		return nil, err
	}

	// TODO: Reconcile the Matching grant when the subsequent start does not create an eager task.
	if frontendReq.GetRequestEagerExecution() &&
		h.config.EnableActivityEagerDispatchCheck(frontendReq.GetNamespace()) &&
		!h.grantEagerActivityDispatch(ctx, req.GetNamespaceId(), frontendReq) {
		// Matching grants are best-effort. On a denial or any Matching failure, schedule the
		// activity normally instead of failing the start request.
		frontendReq.RequestEagerExecution = false
	}

	executionKey := chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
	}
	disableVisibility := h.config.DisableVisibility(frontendReq.GetNamespace())

	// startFn can run on an execution that is then discarded (a start that conflicts with an existing
	// activity), so eagerTaskData is only used when the result says the activity was created.
	startFn := func(mutableContext chasm.MutableContext, request *workflowservice.StartActivityExecutionRequest) (*Activity, error) {
		newActivity, newEagerTaskData, err := h.newActivityForStartExecution(
			mutableContext,
			request,
			req.GetNamespaceId(),
			disableVisibility,
		)
		if err != nil {
			return nil, err
		}
		eagerTaskData = newEagerTaskData
		return newActivity, nil
	}
	startOpts := []chasm.TransitionOption{
		chasm.WithRequestID(frontendReq.GetRequestId()),
		chasm.WithBusinessIDPolicy(reusePolicy, conflictPolicy),
	}
	if disableVisibility {
		startOpts = append(startOpts, chasm.WithNoInitialVisibilityTasks())
	}

	cbs := frontendReq.GetCompletionCallbacks()
	links := frontendReq.GetLinks()
	onConflict := frontendReq.GetOnConflictOptions()
	attachCallbacks := onConflict.GetAttachCompletionCallbacks() && len(cbs) > 0
	attachLinks := onConflict.GetAttachLinks() && len(links) > 0

	var (
		resultKey         chasm.ExecutionKey
		resultRef         []byte
		created           bool
		nexusContextMatch metrics.ReasonString
	)
	if attachCallbacks || attachLinks {
		// Start the activity, or apply on_conflict_options to the existing one, in one transaction. A
		// start usually creates a new activity, so try the create before looking up an existing one.
		requestID := frontendReq.GetRequestId()
		var result chasm.UpdateWithStartExecutionResult[any]
		result, err = chasm.UpdateWithStartExecution(
			ctx,
			executionKey,
			startFn,
			// Runs on the new activity too, where startFn already attached the callbacks and links under
			// this request ID, so both attach calls are no-ops there.
			func(a *Activity, mutableContext chasm.MutableContext, _ *workflowservice.StartActivityExecutionRequest) (any, error) {
				if attachCallbacks {
					if !callback.HasCallbacksForRequest(a, requestID) {
						existing := a.RequestData.Get(mutableContext).GetPropagatedNexusSerializationContext()
						incoming := frontendReq.GetPropagatedNexusSerializationContext()
						nexusContextMatch = commonnexus.SerializationContextMatch(existing, incoming)
					}

					regTime := timestamppb.New(mutableContext.Now(a))
					err := callback.ValidateAndAttach(mutableContext, a, requestID, regTime, cbs, frontendReq.GetNamespace(), h.callbackValidator, callback.WithReusedRequestID())
					if err != nil {
						return nil, err
					}
				}
				if attachLinks {
					if err := a.attachLinks(mutableContext, links, requestID, h.linkValidator, frontendReq.GetNamespace()); err != nil {
						return nil, err
					}
				}
				return nil, nil
			},
			frontendReq,
			append(startOpts, chasm.WithAssumeNew())...,
		)
		resultKey, resultRef, created = result.ExecutionKey, result.ExecutionRef, result.Created
	} else {
		var result chasm.StartExecutionResult
		result, err = chasm.StartExecution(ctx, executionKey, startFn, frontendReq, startOpts...)
		resultKey, resultRef, created = result.ExecutionKey, result.ExecutionRef, result.Created
	}

	if err != nil {
		if alreadyStartedErr, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
			return nil, serviceerror.NewActivityExecutionAlreadyStarted(
				"activity execution already started",
				alreadyStartedErr.CurrentRequestID,
				alreadyStartedErr.CurrentRunID,
			)
		}
		return nil, err
	}

	if created {
		emitPayloadSizeMetric(
			h.metricsHandler.WithTags(
				metrics.NamespaceTag(frontendReq.GetNamespace()),
				metrics.OperationTag(metrics.HistoryRecordActivityTaskStartedScope),
			),
			frontendReq.GetInput().Size(),
		)
	}

	var eagerTask *workflowservice.PollActivityTaskQueueResponse
	if created && eagerTaskData != nil {
		eagerTask, err = eagerTaskData.response(resultRef)
		if err != nil {
			return nil, err
		}
		metrics.ActivityEagerExecutionCounter.With(eagerActivityMetricsHandler(h.metricsHandler, h.config, frontendReq)).Record(1)
	}

	if created && frontendReq.GetPropagatedNexusSerializationContext() != nil {
		metrics.NexusActivityStartWithContext.With(h.metricsHandler).Record(1,
			metrics.NamespaceTag(frontendReq.GetNamespace()),
		)
	}

	// Count callback attachments involving Nexus context by whether that context matches or is missing.
	// See: https://github.com/temporalio/temporal/issues/13153
	if !created && nexusContextMatch != "" {
		metrics.NexusActivityUseExisting.With(h.metricsHandler).Record(1,
			metrics.NamespaceTag(frontendReq.GetNamespace()),
			metrics.NexusSerializationContextMatchTag(nexusContextMatch),
		)
	}

	return &activitypb.StartActivityExecutionResponse{
		FrontendResponse: &workflowservice.StartActivityExecutionResponse{
			RunId:             resultKey.RunID,
			Started:           created,
			EagerActivityTask: eagerTask,
			Link: &commonpb.Link{
				Variant: &commonpb.Link_Activity_{
					Activity: &commonpb.Link_Activity{
						Namespace:  frontendReq.GetNamespace(),
						ActivityId: frontendReq.GetActivityId(),
						RunId:      resultKey.RunID,
					},
				},
			},
		},
	}, nil
}

func (h *handler) newActivityForStartExecution(
	mutableContext chasm.MutableContext,
	request *workflowservice.StartActivityExecutionRequest,
	namespaceID string,
	disableVisibility bool,
) (*Activity, *eagerActivityTaskData, error) {
	newActivity, err := newStandaloneActivity(mutableContext, request, disableVisibility)
	if err != nil {
		return nil, nil, err
	}

	if cbs := request.GetCompletionCallbacks(); len(cbs) > 0 {
		regTime := timestamppb.New(mutableContext.Now(newActivity))
		err := callback.ValidateAndAttach(mutableContext, newActivity, request.GetRequestId(), regTime, cbs, request.GetNamespace(), h.callbackValidator, callback.WithReusedRequestID())
		if err != nil {
			return nil, nil, err
		}
	}
	if len(request.GetLinks()) > 0 {
		if err := newActivity.attachLinks(mutableContext, request.GetLinks(), request.GetRequestId(), h.linkValidator, request.GetNamespace()); err != nil {
			return nil, nil, err
		}
	}

	eager := request.GetRequestEagerExecution()
	if eager {
		if err := TransitionEagerStarted.Apply(newActivity, mutableContext, eagerStartEvent{
			requestID: request.GetRequestId(),
		}); err != nil {
			return nil, nil, err
		}
		newActivity.recordLastWorker(mutableContext, request.GetIdentity())
	} else {
		err = TransitionScheduled.Apply(newActivity, mutableContext, nil)
	}
	if err != nil {
		return nil, nil, err
	}
	if !eager {
		if h.config.EnableDeferredTaskStarted(request.GetNamespace()) {
			newActivity.armDeferredStart(mutableContext)
		}
		return newActivity, nil, nil
	}

	eagerTaskData, err := newActivity.eagerActivityTaskData(mutableContext, eagerActivityTaskRequest{
		namespaceID: namespaceID,
		namespace:   request.GetNamespace(),
		requestID:   request.GetRequestId(),
	})
	if err != nil {
		return nil, nil, err
	}
	return newActivity, eagerTaskData, nil
}

func businessIDPolicies(request *workflowservice.StartActivityExecutionRequest) (chasm.BusinessIDReusePolicy, chasm.BusinessIDConflictPolicy, error) {
	reusePolicy, ok := businessIDReusePolicyMap[request.GetIdReusePolicy()]
	if !ok {
		return 0, 0, serviceerror.NewInvalidArgumentf("unsupported ID reuse policy: %v", request.GetIdReusePolicy())
	}

	conflictPolicy, ok := businessIDConflictPolicyMap[request.GetIdConflictPolicy()]
	if !ok {
		return 0, 0, serviceerror.NewInvalidArgumentf("unsupported ID conflict policy: %v", request.GetIdConflictPolicy())
	}

	return reusePolicy, conflictPolicy, nil
}

func (h *handler) grantEagerActivityDispatch(
	ctx context.Context,
	namespaceID string,
	request *workflowservice.StartActivityExecutionRequest,
) bool {
	if h.matchingClient == nil {
		return false
	}

	metrics.EagerDispatchRequestsSent.With(eagerActivityMetricsHandler(h.metricsHandler, h.config, request)).Record(1)
	return common.GrantEagerDispatch(
		ctx,
		h.matchingClient,
		namespaceID,
		request.GetTaskQueue().GetName(),
		enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		request.GetPriority(),
		nil,
	)
}

// DescribeActivityExecution queries current activity state, optionally as a long-poll that waits
// for any state change. When used to long-poll, it returns an empty non-error response on context
// deadline expiry, to indicate that the state being waited for was not reached. Callers should
// interpret this as an invitation to resubmit their long-poll request. This response is sent before
// the caller's deadline (see chasm.activity.longPollBuffer) so that it is likely that the caller
// does indeed receive the non-error response.
func (h *handler) DescribeActivityExecution(
	ctx context.Context,
	req *activitypb.DescribeActivityExecutionRequest,
) (response *activitypb.DescribeActivityExecutionResponse, err error) {
	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetActivityId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	token := req.GetFrontendRequest().GetLongPollToken()
	if len(token) == 0 {
		return chasm.ReadComponent(ctx, ref, (*Activity).buildDescribeActivityExecutionResponse, req)
	}

	// Below, we send an empty non-error response on context deadline expiry. Here we compute a
	// deadline that causes us to send that response before the caller's own deadline (see
	// chasm.activity.longPollBuffer). We also cap the caller's deadline at
	// chasm.activity.longPollTimeout.
	ns := req.GetFrontendRequest().GetNamespace()
	ctx, cancel := contextutil.WithDeadlineBuffer(
		ctx,
		h.config.LongPollTimeout(ns),
		h.config.LongPollBuffer(ns),
	)
	defer cancel()

	response, _, err = chasm.PollComponent(ctx, ref, func(
		a *Activity,
		ctx chasm.Context,
		req *activitypb.DescribeActivityExecutionRequest,
	) (*activitypb.DescribeActivityExecutionResponse, bool, error) {
		changed, err := chasm.ExecutionStateChanged(a, ctx, token)
		if err != nil {
			if errors.Is(err, chasm.ErrMalformedComponentRef) {
				return nil, false, serviceerror.NewInvalidArgument("invalid long poll token")
			}
			if errors.Is(err, chasm.ErrInvalidComponentRef) {
				return nil, false, serviceerror.NewInvalidArgument("long poll token does not match execution")
			}
			return nil, false, err
		}
		if changed {
			response, err := a.buildDescribeActivityExecutionResponse(ctx, req)
			return response, true, err
		}
		return nil, false, nil
	}, req)

	if err != nil && ctx.Err() != nil {
		// Send empty non-error response on deadline expiry: caller should continue long-polling.
		return &activitypb.DescribeActivityExecutionResponse{
			FrontendResponse: &workflowservice.DescribeActivityExecutionResponse{},
		}, nil
	}
	return response, err
}

// PollActivityExecution long-polls for activity outcome. It returns an empty non-error response on
// context deadline expiry, to indicate that the state being waited for was not reached. Callers
// should interpret this as an invitation to resubmit their long-poll request. This response is sent
// before the caller's deadline (see chasm.activity.longPollBuffer) so that it is likely that the
// caller does indeed receive the non-error response.
func (h *handler) PollActivityExecution(
	ctx context.Context,
	req *activitypb.PollActivityExecutionRequest,
) (response *activitypb.PollActivityExecutionResponse, err error) {
	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetActivityId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	// Below, we send an empty non-error response on context deadline expiry. Here we compute a
	// deadline that causes us to send that response before the caller's own deadline (see
	// chasm.activity.longPollBuffer). We also cap the caller's deadline at
	// chasm.activity.longPollTimeout.
	ns := req.GetFrontendRequest().GetNamespace()
	ctx, cancel := contextutil.WithDeadlineBuffer(
		ctx,
		h.config.LongPollTimeout(ns),
		h.config.LongPollBuffer(ns),
	)
	defer cancel()

	response, _, err = chasm.PollComponent(ctx, ref, func(
		a *Activity,
		ctx chasm.Context,
		req *activitypb.PollActivityExecutionRequest,
	) (*activitypb.PollActivityExecutionResponse, bool, error) {
		if a.LifecycleState(ctx) != chasm.LifecycleStateRunning {
			response := a.buildPollActivityExecutionResponse(ctx)
			return response, true, nil
		}
		return nil, false, nil
	}, req)

	if err != nil && ctx.Err() != nil {
		// Send an empty non-error response as an invitation to resubmit the long-poll.
		return &activitypb.PollActivityExecutionResponse{
			FrontendResponse: &workflowservice.PollActivityExecutionResponse{},
		}, nil
	}
	return response, err
}

// DeleteActivityExecution terminates the activity if running, then schedules it for deletion.
func (h *handler) DeleteActivityExecution(
	ctx context.Context,
	req *activitypb.DeleteActivityExecutionRequest,
) (*activitypb.DeleteActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()

	key := chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	}

	if err := chasm.DeleteExecution[*Activity](ctx, key, chasm.DeleteExecutionRequest{
		TerminateComponentRequest: chasm.TerminateComponentRequest{
			Reason: "Delete activity execution",
		},
	}); err != nil {
		return nil, err
	}

	return &activitypb.DeleteActivityExecutionResponse{}, nil
}

// TerminateActivityExecution terminates an activity execution.
func (h *handler) TerminateActivityExecution(
	ctx context.Context,
	req *activitypb.TerminateActivityExecutionRequest,
) (*activitypb.TerminateActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()

	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	})

	_, _, err := chasm.UpdateComponent(
		ctx,
		ref,
		(*Activity).Terminate,
		chasm.TerminateComponentRequest{
			Reason:    frontendReq.GetReason(),
			Identity:  frontendReq.GetIdentity(),
			RequestID: frontendReq.GetRequestId(),
		},
	)

	if err != nil {
		return nil, err
	}

	return &activitypb.TerminateActivityExecutionResponse{}, nil
}

// RequestCancelActivityExecution requests cancellation of an activity execution.
func (h *handler) RequestCancelActivityExecution(
	ctx context.Context,
	req *activitypb.RequestCancelActivityExecutionRequest,
) (response *activitypb.RequestCancelActivityExecutionResponse, err error) {
	frontendReq := req.GetFrontendRequest()

	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	})

	response, _, err = chasm.UpdateComponent(
		ctx,
		ref,
		(*Activity).handleCancellationRequested,
		req,
	)
	if err != nil {
		return nil, err
	}

	return response, nil
}

func (h *handler) PauseActivityExecution(ctx context.Context, req *activitypb.PauseActivityExecutionRequest) (*activitypb.PauseActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()
	if frontendReq.GetWorkflowId() != "" {
		_, err := h.historyHandler.PauseActivity(ctx, &historyservice.PauseActivityRequest{
			NamespaceId: req.GetNamespaceId(),
			FrontendRequest: &workflowservice.PauseActivityRequest{
				Namespace: frontendReq.GetNamespace(),
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: frontendReq.GetWorkflowId(),
					RunId:      frontendReq.GetRunId(),
				},
				Activity:  &workflowservice.PauseActivityRequest_Id{Id: frontendReq.GetActivityId()},
				Reason:    frontendReq.GetReason(),
				Identity:  frontendReq.GetIdentity(),
				RequestId: frontendReq.GetRequestId(),
			},
		})
		if err != nil {
			return nil, err
		}
		return &activitypb.PauseActivityExecutionResponse{}, nil
	}

	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	})

	_, _, err := chasm.UpdateComponent(ctx, ref, (*Activity).handlePauseRequested, req)
	if err != nil {
		return nil, err
	}
	return &activitypb.PauseActivityExecutionResponse{}, nil
}

func (h *handler) UnpauseActivityExecution(ctx context.Context, req *activitypb.UnpauseActivityExecutionRequest) (*activitypb.UnpauseActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()
	if frontendReq.GetWorkflowId() != "" {
		// TODO: Forward the request ID once workflow activity unpause supports idempotency.
		_, err := h.historyHandler.UnpauseActivity(ctx, &historyservice.UnpauseActivityRequest{
			NamespaceId: req.GetNamespaceId(),
			FrontendRequest: &workflowservice.UnpauseActivityRequest{
				Namespace: frontendReq.GetNamespace(),
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: frontendReq.GetWorkflowId(),
					RunId:      frontendReq.GetRunId(),
				},
				Activity: &workflowservice.UnpauseActivityRequest_Id{Id: frontendReq.GetActivityId()},
				Jitter:   frontendReq.GetJitter(),
				Identity: frontendReq.GetIdentity(),
			},
		})
		if err != nil {
			return nil, err
		}
		return &activitypb.UnpauseActivityExecutionResponse{}, nil
	}

	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	})

	_, _, err := chasm.UpdateComponent(ctx, ref, (*Activity).handleUnpauseRequested, req)
	if err != nil {
		return nil, err
	}
	return &activitypb.UnpauseActivityExecutionResponse{}, nil
}

func (h *handler) ResetActivityExecution(ctx context.Context, req *activitypb.ResetActivityExecutionRequest) (*activitypb.ResetActivityExecutionResponse, error) {
	frontendReq := req.GetFrontendRequest()
	if frontendReq.GetWorkflowId() != "" {
		// TODO: Forward the request ID once workflow activity reset supports idempotency.
		_, err := h.historyHandler.ResetActivity(ctx, &historyservice.ResetActivityRequest{
			NamespaceId: req.GetNamespaceId(),
			FrontendRequest: &workflowservice.ResetActivityRequest{
				Namespace: frontendReq.GetNamespace(),
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: frontendReq.GetWorkflowId(),
					RunId:      frontendReq.GetRunId(),
				},
				Activity:               &workflowservice.ResetActivityRequest_Id{Id: frontendReq.GetActivityId()},
				ResetHeartbeat:         frontendReq.GetResetHeartbeat(),
				RestoreOriginalOptions: frontendReq.GetRestoreOriginalOptions(),
				KeepPaused:             frontendReq.GetKeepPaused(),
				Jitter:                 frontendReq.GetJitter(),
				Identity:               frontendReq.GetIdentity(),
			},
		})
		if err != nil {
			return nil, err
		}
		return &activitypb.ResetActivityExecutionResponse{}, nil
	}
	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetActivityId(),
		RunID:       frontendReq.GetRunId(),
	})

	_, _, err := chasm.UpdateComponent(
		ctx,
		ref,
		(*Activity).handleReset,
		req,
	)
	if err != nil {
		return nil, err
	}
	return &activitypb.ResetActivityExecutionResponse{}, nil
}

func (h *handler) UpdateActivityExecutionOptions(ctx context.Context, req *activitypb.UpdateActivityExecutionOptionsRequest) (*activitypb.UpdateActivityExecutionOptionsResponse, error) {
	frontendReq := req.GetFrontendRequest()
	if frontendReq.GetWorkflowId() != "" {
		// TODO: Forward the request ID once workflow activity options updates support idempotency.
		resp, err := h.historyHandler.UpdateActivityOptions(ctx, &historyservice.UpdateActivityOptionsRequest{
			NamespaceId: req.GetNamespaceId(),
			UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
				Namespace: frontendReq.GetNamespace(),
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: frontendReq.GetWorkflowId(),
					RunId:      frontendReq.GetRunId(),
				},
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: frontendReq.GetActivityId()},
				ActivityOptions: frontendReq.GetActivityOptions(),
				UpdateMask:      frontendReq.GetUpdateMask(),
				RestoreOriginal: frontendReq.GetRestoreOriginal(),
				Identity:        frontendReq.GetIdentity(),
			},
		})
		if err != nil {
			return nil, err
		}
		return &activitypb.UpdateActivityExecutionOptionsResponse{
			FrontendResponse: &workflowservice.UpdateActivityExecutionOptionsResponse{
				ActivityOptions: resp.GetActivityOptions(),
			},
		}, nil
	}

	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetActivityId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})
	response, _, err := chasm.UpdateComponent(
		ctx,
		ref,
		(*Activity).UpdateActivityExecutionOptions,
		req,
	)
	if err != nil {
		return nil, err
	}
	return response, nil
}

func (h *handler) ReserveActivityBatch(
	ctx context.Context,
	req *activitypb.ReserveActivityBatchRequest,
) (*activitypb.ActivityBatchLocation, error) {
	location := req.GetLocation()
	items := location.GetProposedItems()
	leader := req.GetActivityId() == location.GetLeaderId()
	if req.GetActivityId() == "" || location.GetLeaderId() == "" || location.GetRequestId() == "" ||
		uuid.Validate(location.GetCollectionId()) != nil || req.Size() > maxCollectionRequestBytes+4096 {
		return nil, serviceerror.NewInvalidArgument("invalid standalone activity batch reservation")
	}
	if leader {
		if len(items) == 0 || len(items) > serverBatchMaxSize || items[0].GetActivityId() != req.GetActivityId() {
			return nil, serviceerror.NewInvalidArgument("invalid standalone activity batch proposal")
		}
	} else if len(items) != 0 || location.GetReservedAt() == nil {
		return nil, serviceerror.NewInvalidArgument("missing standalone activity batch leader reservation")
	}

	key := chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetActivityId()}
	var stored *activitypb.ActivityBatchLocation
	result, err := chasm.StartExecution(ctx, key, func(ctx chasm.MutableContext, _ chasm.NoValue) (*ActivityBatchLocator, error) {
		stored = common.CloneProto(location)
		stored.LocatorRunId = ""
		if leader {
			stored.ReservedAt = timestamppb.New(ctx.Now(nil))
		}
		return &ActivityBatchLocator{ActivityBatchLocatorState: &activitypb.ActivityBatchLocatorState{Location: stored}}, nil
	}, nil,
		chasm.WithRequestID(location.GetCollectionId()),
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyRejectDuplicate, chasm.BusinessIDConflictPolicyFail),
		chasm.WithNoInitialVisibilityTasks(),
	)
	if err != nil {
		var conflict *chasm.ExecutionAlreadyStartedError
		if !errors.As(err, &conflict) {
			return nil, err
		}
	}
	if err == nil && result.Created {
		response := batchLocationWithoutProposal(stored)
		response.LocatorRunId = result.ExecutionKey.RunID
		return response, nil
	}
	return h.GetActivityBatchLocation(ctx, &activitypb.GetActivityBatchLocationRequest{
		NamespaceId: req.GetNamespaceId(),
		ActivityId:  req.GetActivityId(),
	})
}

func (h *handler) GetActivityBatchLocation(
	ctx context.Context,
	req *activitypb.GetActivityBatchLocationRequest,
) (*activitypb.ActivityBatchLocation, error) {
	ref := chasm.NewComponentRef[*ActivityBatchLocator](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetActivityId(),
	})
	return chasm.ReadComponent(ctx, ref, func(locator *ActivityBatchLocator, ctx chasm.Context, _ chasm.NoValue) (*activitypb.ActivityBatchLocation, error) {
		var location *activitypb.ActivityBatchLocation
		if req.GetIncludeProposal() {
			location = common.CloneProto(locator.GetLocation())
		} else {
			location = batchLocationWithoutProposal(locator.GetLocation())
		}
		location.LocatorRunId = ctx.ExecutionKey().RunID
		return location, nil
	}, nil)
}

func batchLocationWithoutProposal(location *activitypb.ActivityBatchLocation) *activitypb.ActivityBatchLocation {
	return &activitypb.ActivityBatchLocation{
		CollectionId: location.GetCollectionId(),
		LeaderId:     location.GetLeaderId(),
		RequestId:    location.GetRequestId(),
		ReservedAt:   common.CloneProto(location.GetReservedAt()),
	}
}

func (h *handler) CommitActivityBatch(
	ctx context.Context,
	req *activitypb.CommitActivityBatchRequest,
) (*activitypb.CommitActivityBatchResponse, error) {
	items := req.GetItems()
	locatorRunIDs := req.GetLocatorRunIds()
	if len(items) == 0 || len(items) > serverBatchMaxSize || len(locatorRunIDs) != len(items) || req.Size() > maxCollectionRequestBytes+4096 ||
		uuid.Validate(req.GetCollectionId()) != nil || req.GetReservedAt() == nil {
		return nil, serviceerror.NewInvalidArgument("invalid standalone activity batch commit")
	}

	key := chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetCollectionId(),
		RunID:       req.GetCollectionId(),
	}
	started, err := chasm.StartExecution(ctx, key, func(ctx chasm.MutableContext, _ chasm.NoValue) (*ActivityCollection, error) {
		if ctx.Now(nil).After(req.GetReservedAt().AsTime().Add(serverBatchRecoveryWindow)) {
			return nil, serviceerror.NewFailedPrecondition("standalone activity batch reservation has expired")
		}

		first := items[0]
		collection, err := newActivityCollection(ctx, len(items), first.GetActivityType().GetName(), first.GetTaskQueue().GetName())
		if err != nil {
			return nil, err
		}
		collection.LocatorRunIds = make(map[string]string, len(items))
		for i, item := range items {
			id := item.GetActivityId()
			if _, seen := collection.Items[id]; seen || id == "" {
				return nil, serviceerror.NewInvalidArgument("standalone activity batch requires distinct activity IDs")
			}
			if err := uuid.Validate(locatorRunIDs[i]); err != nil {
				return nil, serviceerror.NewInvalidArgument("invalid standalone activity batch reservation run ID")
			}
			collection.LocatorRunIds[id] = locatorRunIDs[i]
			if err := collection.scheduleItem(ctx, id, item); err != nil {
				return nil, err
			}
		}
		return collection, nil
	}, nil,
		chasm.WithRequestID(req.GetCollectionId()),
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyRejectDuplicate, chasm.BusinessIDConflictPolicyFail),
	)
	if err != nil {
		return nil, err
	}
	return &activitypb.CommitActivityBatchResponse{
		RunId:   started.ExecutionKey.RunID,
		Created: started.Created,
	}, nil
}

func (h *handler) PollActivityBatchItem(
	ctx context.Context,
	req *activitypb.PollActivityBatchItemRequest,
) (*activitypb.PollActivityBatchItemResponse, error) {
	ref := chasm.NewComponentRef[*ActivityCollection](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetCollectionId(),
		RunID:       req.GetRunId(),
	})
	if !req.GetWait() {
		return chasm.ReadComponent(ctx, ref, func(c *ActivityCollection, ctx chasm.Context, _ chasm.NoValue) (*activitypb.PollActivityBatchItemResponse, error) {
			if _, ok := c.Items[req.GetActivityId()]; !ok {
				return nil, serviceerror.NewNotFound("activity is not in its collection")
			}
			return &activitypb.PollActivityBatchItemResponse{RunId: ctx.ExecutionKey().RunID}, nil
		}, nil)
	}

	pollCtx, cancel := contextutil.WithDeadlineBuffer(ctx, h.config.LongPollTimeout(req.GetNamespace()), h.config.LongPollBuffer(req.GetNamespace()))
	defer cancel()
	response, _, err := chasm.PollComponent(pollCtx, ref, func(c *ActivityCollection, ctx chasm.Context, _ chasm.NoValue) (*activitypb.PollActivityBatchItemResponse, bool, error) {
		field, ok := c.Items[req.GetActivityId()]
		if !ok {
			return nil, false, serviceerror.NewNotFound("activity is not in its collection")
		}
		item := field.Get(ctx)
		if !item.isTerminal() {
			return nil, false, nil
		}
		return &activitypb.PollActivityBatchItemResponse{
			RunId:            ctx.ExecutionKey().RunID,
			FrontendResponse: item.buildPollActivityExecutionResponse(ctx).GetFrontendResponse(),
		}, true, nil
	}, nil)
	if err != nil && pollCtx.Err() != nil {
		return &activitypb.PollActivityBatchItemResponse{}, nil
	}
	return response, err
}

func (h *handler) DeleteActivityBatchLocator(
	ctx context.Context,
	req *activitypb.DeleteActivityBatchLocatorRequest,
) (*activitypb.DeleteActivityBatchLocatorResponse, error) {
	if req.GetNamespaceId() == "" || req.GetActivityId() == "" ||
		uuid.Validate(req.GetLocatorRunId()) != nil || uuid.Validate(req.GetCollectionId()) != nil {
		return nil, serviceerror.NewInvalidArgument("invalid standalone activity batch locator deletion")
	}
	if err := h.deleteBatchLocator(ctx, req); err != nil {
		return nil, err
	}
	return &activitypb.DeleteActivityBatchLocatorResponse{}, nil
}
