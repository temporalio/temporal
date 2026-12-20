package nexusoperation

import (
	"context"
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/callback"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/contextutil"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	businessIDReusePolicyMap = map[enumspb.NexusOperationIdReusePolicy]chasm.BusinessIDReusePolicy{
		enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE:             chasm.BusinessIDReusePolicyAllowDuplicate,
		enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY: chasm.BusinessIDReusePolicyAllowDuplicateFailedOnly,
		enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE:            chasm.BusinessIDReusePolicyRejectDuplicate,
	}

	businessIDConflictPolicyMap = map[enumspb.NexusOperationIdConflictPolicy]chasm.BusinessIDConflictPolicy{
		enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL:         chasm.BusinessIDConflictPolicyFail,
		enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING: chasm.BusinessIDConflictPolicyUseExisting,
	}
)

type handler struct {
	nexusoperationpb.UnimplementedNexusOperationServiceServer

	config            *Config
	callbackValidator callbacks.Validator
	linkValidator     commonlinks.Validator
	logger            log.Logger
}

func newHandler(
	config *Config,
	callbackValidator callbacks.Validator,
	linkValidator commonlinks.Validator,
	logger log.Logger,
) *handler {
	return &handler{
		config:            config,
		callbackValidator: callbackValidator,
		linkValidator:     linkValidator,
		logger:            logger,
	}
}

// StartNexusOperation creates a new standalone Nexus operation execution via CHASM.
func (h *handler) StartNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.StartNexusOperationRequest,
) (response *nexusoperationpb.StartNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	frontendReq := req.GetFrontendRequest()

	reusePolicy, conflictPolicy, err := businessIDPolicies(frontendReq)
	if err != nil {
		return nil, err
	}

	executionKey := chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetOperationId(),
	}
	startFn := func(mutableCtx chasm.MutableContext, req *nexusoperationpb.StartNexusOperationRequest) (*Operation, error) {
		return newStandaloneOperation(mutableCtx, req, h.callbackValidator, h.linkValidator)
	}
	startOpts := []chasm.TransitionOption{
		chasm.WithRequestID(frontendReq.GetRequestId()),
		chasm.WithBusinessIDPolicy(reusePolicy, conflictPolicy),
	}

	cbs := frontendReq.GetCompletionCallbacks()
	links := frontendReq.GetLinks()
	onConflict := frontendReq.GetOnConflictOptions()
	attachCallbacks := onConflict.GetAttachCompletionCallbacks() && len(cbs) > 0
	attachLinks := onConflict.GetAttachLinks() && len(links) > 0

	var (
		resultKey chasm.ExecutionKey
		created   bool
	)
	if attachCallbacks || attachLinks {
		// Start the operation, or apply on_conflict_options to the existing one, in one transaction. A
		// start usually creates a new operation, so try the create before looking up an existing one.
		requestID := frontendReq.GetRequestId()
		namespaceName := frontendReq.GetNamespace()
		var result chasm.UpdateWithStartExecutionResult[any]
		result, err = chasm.UpdateWithStartExecution(
			ctx,
			executionKey,
			startFn,
			// Runs on the new operation too, where startFn already attached the callbacks and links under
			// this request ID, so both attach calls are no-ops there.
			func(o *Operation, mutableCtx chasm.MutableContext, _ *nexusoperationpb.StartNexusOperationRequest) (any, error) {
				if attachCallbacks {
					regTime := timestamppb.New(mutableCtx.Now(o))
					if err := callback.ValidateAndAttach(mutableCtx, o, requestID, regTime, cbs, namespaceName, h.callbackValidator); err != nil {
						return nil, err
					}
				}
				if attachLinks {
					if err := o.attachLinks(mutableCtx, links, requestID, h.linkValidator, namespaceName); err != nil {
						return nil, err
					}
				}
				return nil, nil
			},
			req,
			append(startOpts, chasm.WithAssumeNew())...,
		)
		resultKey, created = result.ExecutionKey, result.Created
	} else {
		var result chasm.StartExecutionResult
		result, err = chasm.StartExecution(ctx, executionKey, startFn, req, startOpts...)
		resultKey, created = result.ExecutionKey, result.Created
	}

	if err != nil {
		if alreadyStartedErr, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
			return nil, serviceerror.NewNexusOperationExecutionAlreadyStartedf(
				alreadyStartedErr.CurrentRequestID,
				alreadyStartedErr.CurrentRunID,
				"nexus operation execution already started: request_id=%s, run_id=%s",
				alreadyStartedErr.CurrentRequestID,
				alreadyStartedErr.CurrentRunID,
			)
		}
		return nil, err
	}

	return &nexusoperationpb.StartNexusOperationResponse{
		FrontendResponse: &workflowservice.StartNexusOperationExecutionResponse{
			RunId:   resultKey.RunID,
			Started: created,
		},
	}, nil
}

// DescribeNexusOperation queries current operation state, optionally as a long-poll that waits
// for any state change.
//
// When used to long-poll, it returns an empty non-error response on context
// deadline expiry, to indicate that the state being waited for was not reached. Callers should
// interpret this as an invitation to resubmit their long-poll request. This response is sent before
// the caller's deadline (see nexusoperation.longPollBuffer) so that it is likely that the caller
// does indeed receive the non-error response.
func (h *handler) DescribeNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.DescribeNexusOperationRequest,
) (response *nexusoperationpb.DescribeNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	ref := chasm.NewComponentRef[*Operation](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetOperationId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	token := req.GetFrontendRequest().GetLongPollToken()
	if len(token) == 0 {
		// No long poll.
		return chasm.ReadComponent(ctx, ref, (*Operation).buildDescribeResponse, req)
	}

	// Determine the long poll timeout and buffer.
	ns := req.GetFrontendRequest().GetNamespace()
	ctx, cancel := contextutil.WithDeadlineBuffer(
		ctx,
		h.config.LongPollTimeout(ns),
		h.config.LongPollBuffer(ns),
	)
	defer cancel()

	// Poll for the operation state to change.
	response, _, err = chasm.PollComponent(ctx, ref, func(
		o *Operation,
		ctx chasm.Context,
		req *nexusoperationpb.DescribeNexusOperationRequest,
	) (*nexusoperationpb.DescribeNexusOperationResponse, bool, error) {
		changed, err := chasm.ExecutionStateChanged(o, ctx, token)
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
			response, err := o.buildDescribeResponse(ctx, req)
			return response, true, err
		}
		return nil, false, nil
	}, req)

	if err != nil && ctx.Err() != nil {
		// Send empty non-error response on deadline expiry: caller should continue long-polling.
		return &nexusoperationpb.DescribeNexusOperationResponse{
			FrontendResponse: &workflowservice.DescribeNexusOperationExecutionResponse{},
		}, nil
	}
	return response, err
}

// PollNexusOperation long-polls for a Nexus operation to reach a specific stage.
//
// It returns an empty non-error response on context deadline expiry, to indicate that the state
// being waited for was not reached. Callers should interpret this as an invitation to resubmit
// their long-poll request. This response is sent before the caller's
// deadline (see nexusoperation.longPollBuffer) so that it is likely that the caller
// does indeed receive the non-error response.
func (h *handler) PollNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.PollNexusOperationRequest,
) (response *nexusoperationpb.PollNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	ref := chasm.NewComponentRef[*Operation](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetOperationId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	// Determine the long poll timeout and buffer.
	ns := req.GetFrontendRequest().GetNamespace()
	ctx, cancel := contextutil.WithDeadlineBuffer(
		ctx,
		h.config.LongPollTimeout(ns),
		h.config.LongPollBuffer(ns),
	)
	defer cancel()

	// Poll for the wait stage to be reached.
	waitStage := req.GetFrontendRequest().GetWaitStage()
	response, _, err = chasm.PollComponent(ctx, ref, func(
		o *Operation,
		ctx chasm.Context,
		req *nexusoperationpb.PollNexusOperationRequest,
	) (*nexusoperationpb.PollNexusOperationResponse, bool, error) {
		if o.isWaitStageReached(ctx, waitStage) {
			response := o.buildPollResponse(ctx)
			return response, true, nil
		}
		return nil, false, nil
	}, req)

	if err != nil && ctx.Err() != nil {
		// Send an empty non-error response as an invitation to resubmit the long-poll.
		return &nexusoperationpb.PollNexusOperationResponse{
			FrontendResponse: &workflowservice.PollNexusOperationExecutionResponse{},
		}, nil
	}
	return response, err
}

// RequestCancelNexusOperation requests cancellation of a standalone Nexus operation via CHASM.
func (h *handler) RequestCancelNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.RequestCancelNexusOperationRequest,
) (response *nexusoperationpb.RequestCancelNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	ref := chasm.NewComponentRef[*Operation](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetOperationId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	resp, _, err := chasm.UpdateComponent(
		ctx,
		ref,
		func(o *Operation, ctx chasm.MutableContext, req *nexusoperationpb.RequestCancelNexusOperationRequest) (*nexusoperationpb.RequestCancelNexusOperationResponse, error) {
			if err := o.RequestCancel(ctx, &nexusoperationpb.CancellationState{
				RequestId:     req.GetFrontendRequest().GetRequestId(),
				Identity:      req.GetFrontendRequest().GetIdentity(),
				Reason:        req.GetFrontendRequest().GetReason(),
				RequestedTime: timestamppb.New(ctx.Now(o)),
			}); err != nil {
				return nil, err
			}
			return &nexusoperationpb.RequestCancelNexusOperationResponse{}, nil
		}, req)

	return resp, err
}

// TerminateNexusOperation terminates a standalone Nexus operation via CHASM.
func (h *handler) TerminateNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.TerminateNexusOperationRequest,
) (response *nexusoperationpb.TerminateNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	ref := chasm.NewComponentRef[*Operation](chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  req.GetFrontendRequest().GetOperationId(),
		RunID:       req.GetFrontendRequest().GetRunId(),
	})

	resp, _, err := chasm.UpdateComponent(
		ctx,
		ref,
		func(o *Operation, ctx chasm.MutableContext, req *nexusoperationpb.TerminateNexusOperationRequest) (*nexusoperationpb.TerminateNexusOperationResponse, error) {
			if _, err := o.Terminate(ctx, chasm.TerminateComponentRequest{
				RequestID: req.GetFrontendRequest().GetRequestId(),
				Identity:  req.GetFrontendRequest().GetIdentity(),
				Reason:    req.GetFrontendRequest().GetReason(),
			}); err != nil {
				return nil, err
			}
			return &nexusoperationpb.TerminateNexusOperationResponse{}, nil
		}, req)

	return resp, err
}

// DeleteNexusOperation terminates the nexus operation if running, then schedules it for deletion.
func (h *handler) DeleteNexusOperation(
	ctx context.Context,
	req *nexusoperationpb.DeleteNexusOperationRequest,
) (response *nexusoperationpb.DeleteNexusOperationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	frontendReq := req.GetFrontendRequest()

	key := chasm.ExecutionKey{
		NamespaceID: req.GetNamespaceId(),
		BusinessID:  frontendReq.GetOperationId(),
		RunID:       frontendReq.GetRunId(),
	}

	if err := chasm.DeleteExecution[*Operation](ctx, key, chasm.DeleteExecutionRequest{
		TerminateComponentRequest: chasm.TerminateComponentRequest{
			Reason: "Delete nexus operation execution",
		},
	}); err != nil {
		return nil, err
	}

	return &nexusoperationpb.DeleteNexusOperationResponse{}, nil
}

func businessIDPolicies(request *workflowservice.StartNexusOperationExecutionRequest) (chasm.BusinessIDReusePolicy, chasm.BusinessIDConflictPolicy, error) {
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
