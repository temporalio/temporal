package nexusoperation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"go.uber.org/fx"
)

// operationTaskHandlerOptions is the fx parameter object for common options supplied to all operation task handlers.
type operationTaskHandlerOptions struct {
	fx.In

	Config *Config

	MetricsHandler metrics.Handler
	Logger         log.Logger
}

// operationInvocationTaskHandlerOptions is the fx parameter object for the invocation task executor.
type operationInvocationTaskHandlerOptions struct {
	fx.In

	InvocationTaskHandlerOptions
	CallbackTokenGenerator *commonnexus.CallbackTokenGenerator
}

type operationInvocationTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*nexusoperationpb.InvocationTask]

	nexusTaskHandlerBase
	callbackTokenGenerator *commonnexus.CallbackTokenGenerator
}

func newOperationInvocationTaskHandler(opts operationInvocationTaskHandlerOptions) *operationInvocationTaskHandler {
	return &operationInvocationTaskHandler{
		nexusTaskHandlerBase:   opts.toBase(),
		callbackTokenGenerator: opts.CallbackTokenGenerator,
	}
}

func (h *operationInvocationTaskHandler) Validate(
	_ chasm.Context,
	op *Operation,
	_ chasm.TaskInvocation,
	task *nexusoperationpb.InvocationTask,
) (bool, error) {
	isValid := op.Status == nexusoperationpb.OPERATION_STATUS_SCHEDULED && op.GetAttempt() == task.GetAttempt()
	return isValid, nil
}

func (h *operationInvocationTaskHandler) Execute(
	ctx context.Context,
	opRef chasm.ComponentRef,
	_ chasm.TaskAttributes,
	task *nexusoperationpb.InvocationTask,
) error {
	ns, err := h.namespaceRegistry.GetNamespaceByID(namespace.ID(opRef.NamespaceID))
	if err != nil {
		return serviceerror.NewNotFoundf("failed to get namespace by ID: %v", err)
	}

	args, err := chasm.ReadComponent(ctx, opRef, (*Operation).loadStartArgs, nil)
	if err != nil {
		return err
	}

	endpoint, err := h.resolveEndpoint(ctx, ns, args)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			h.logger.Error("endpoint not found while processing invocation task", tag.Error(err))
			handlerErr := nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "endpoint not registered")
			result, err := newInvocationResult(nil, nil, handlerErr)
			if err != nil {
				return fmt.Errorf("failed to construct invocation result: %w", err)
			}
			_, _, err = chasm.UpdateComponent(ctx, opRef, (*Operation).saveInvocationResult, saveInvocationResultInput{
				result:      result,
				retryPolicy: h.config.RetryPolicy(),
			})
			return err
		}
		return err
	}

	callbackURL, err := buildCallbackURL(h.config.CallbackURLTemplate(), ns, endpoint)
	if err != nil {
		return fmt.Errorf("failed to build callback URL: %w", err)
	}

	token, err := h.generateCallbackToken(args.serializedRef, args.requestID)
	if err != nil {
		return err
	}

	elapsed := args.currentTime.Sub(args.scheduledTime)
	// The request is bound by the remaining operation timeout and the task deadline (see setupCallContext).
	// ScheduleToStart takes precedence over ScheduleToClose since it is already capped by it.
	remainingOpTimeout := maxDuration
	var timeoutType enumspb.TimeoutType
	if args.scheduleToStartTimeout > 0 {
		remainingOpTimeout = args.scheduleToStartTimeout - elapsed
		timeoutType = enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START
	} else if args.scheduleToCloseTimeout > 0 {
		remainingOpTimeout = args.scheduleToCloseTimeout - elapsed
		timeoutType = enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
	}

	// Inform the handler of the operation timeout via header.
	// StartToClose takes precedence over ScheduleToClose since it is already capped by it.
	opTimeout := maxDuration
	if args.startToCloseTimeout > 0 {
		opTimeout = args.startToCloseTimeout
	}
	if args.scheduleToCloseTimeout > 0 {
		opTimeout = min(args.scheduleToCloseTimeout-elapsed, opTimeout)
	}
	header := make(nexus.Header, 2)
	for key, value := range args.header {
		if strings.EqualFold(key, nexus.HeaderOperationTimeout) {
			header.Set(nexus.HeaderOperationTimeout, value)
			break
		}
	}
	// Set the operation timeout header if not already set.
	if opTimeoutHeader := header.Get(nexus.HeaderOperationTimeout); opTimeout != maxDuration && opTimeoutHeader == "" {
		header.Set(nexus.HeaderOperationTimeout, commonnexus.FormatDuration(opTimeout))
	}
	// If this request is handled by a newer server that supports Nexus failure serialization, trigger that behavior.
	if h.config.UseNewFailureWireFormat(ns.Name().String()) {
		header.Set(nexusrpc.HeaderTemporalNexusFailureSupport, "true")
	}

	invocationCtx := commonnexus.ContextWithSchedulerPrincipal(
		ctx,
		args.endpointName,
		args.principal,
		h.config.EnablePrincipalPropagation(ns.Name().String()),
	)
	callCtx, cancel := h.setupCallContext(invocationCtx, ns, remainingOpTimeout)
	defer cancel()

	options := nexus.StartOperationOptions{
		Header:      header,
		CallbackURL: callbackURL,
		RequestID:   args.requestID,
		CallbackHeader: nexus.Header{
			commonnexus.CallbackTokenHeader: token,
		},
		Links: args.nexusLinks,
	}

	traceCtx := invocationTraceContext{
		operationTag:      "StartOperation",
		namespaceName:     ns.Name().String(),
		targetNamespaceID: endpoint.GetEndpoint().GetSpec().GetTarget().GetWorker().GetNamespaceId(),
		requestID:         args.requestID,
		operation:         args.operation,
		endpointName:      args.endpointName,
		workflowID:        opRef.BusinessID,
		runID:             opRef.RunID,
		attemptStart:      args.currentTime.UTC(),
		attempt:           task.GetAttempt(),
	}

	invocation, err := h.newInvocation(
		callCtx,
		ns,
		endpoint,
		traceCtx.endpointName,
		args.service,
		remainingOpTimeout,
		timeoutType,
		traceCtx,
	)
	if err != nil {
		return fmt.Errorf("failed to construct invocation: %w", err)
	}
	startTime := time.Now() // nolint:forbidigo // Time can be used for timing metrics.
	response, callErr := invocation.Start(callCtx, args, options)
	callDuration := time.Since(startTime)
	if validationErr := h.validateStartResult(ns, response); validationErr != nil {
		callErr = validationErr
	}
	failureSource := failureSourceFromContext(callCtx)

	h.recordCallOutcome(endpoint, startCallOutcomeTag(callCtx, response, callErr), callErr, callDuration, failureSource, traceCtx)

	if h.config.EnableOutboundTaskThrottleController() && h.config.TaskThrottleControllerSettings().Enabled {
		if retryErr := commonnexus.CallerRPSLimitError(callErr); retryErr != nil {
			return retryErr
		}
	}

	// Handler links are sanitized here, where they enter the system, rather than in saveInvocationResult:
	// the transition also runs for workflow-scheduled operations via the workflow-backed store.
	var handlerLinks []*commonpb.Link
	if callErr == nil && response != nil {
		handlerLinks = commonnexus.ConvertAndSanitizeHandlerLinks(response.Links, ns.Name().String(), h.linkValidator, h.logger)
	}
	result, err := newInvocationResult(response, handlerLinks, callErr)
	if err != nil {
		return fmt.Errorf("failed to construct invocation result: %w", err)
	}
	_, _, saveErr := chasm.UpdateComponent(ctx, opRef, (*Operation).saveInvocationResult, saveInvocationResultInput{
		result:      result,
		retryPolicy: h.config.RetryPolicy(),
	})

	// Only the outbound queue unwraps DestinationDownError, other queues would treat it as a task failure.
	if callErr != nil && taskDestination(args.endpointName) != "" && isDestinationDown(callErr) {
		saveErr = queueserrors.NewDestinationDownError(callErr.Error(), saveErr)
	}

	return saveErr
}

// buildRequestHeader returns a copy of the supplied header, or a new map if nil.
func buildRequestHeader(header map[string]string) nexus.Header {
	if header == nil {
		return make(nexus.Header, 2) // To set the failure support and timeout headers.
	}
	return nexus.Header(maps.Clone(header))
}

func (h *operationInvocationTaskHandler) resolveEndpoint(
	ctx context.Context,
	ns *namespace.Namespace,
	args startArgs,
) (*persistencespb.NexusEndpointEntry, error) {
	// Skip endpoint lookup for system-internal operations.
	if args.endpointName == commonnexus.SystemEndpoint {
		return nil, nil
	}
	// This happens when we accept the ScheduleNexusOperation command when the endpoint is not found in the
	// registry as indicated by the EndpointNotFoundAlwaysNonRetryable dynamic config.
	// The config has been removed but we keep this check for backward compatibility.
	if args.endpointID == "" {
		return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "endpoint not registered")
	}
	return h.lookupEndpoint(ctx, ns, args.endpointID, args.endpointName)
}

func (h *operationInvocationTaskHandler) validateStartResult(
	ns *namespace.Namespace,
	result *nexusrpc.ClientStartOperationResponse[*commonpb.Payload],
) error {
	if result == nil {
		return nil
	}
	tokenLimit := h.config.MaxOperationTokenLength(ns.Name().String())
	if result.Pending != nil && len(result.Pending.Token) > tokenLimit {
		return fmt.Errorf("%w: length exceeds allowed limit (%d/%d)", ErrInvalidOperationToken, len(result.Pending.Token), tokenLimit)
	}
	if result.Successful != nil && result.Successful.Size() > h.config.PayloadSizeLimit(ns.Name().String()) {
		return ErrResponseBodyTooLarge
	}
	return nil
}

type operationBackoffTaskHandler struct {
	chasm.PureTaskHandlerBase
	config *Config

	metricsHandler metrics.Handler
	logger         log.Logger
}

func newOperationBackoffTaskHandler(opts operationTaskHandlerOptions) *operationBackoffTaskHandler {
	return &operationBackoffTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		logger:         opts.Logger,
	}
}

func (h *operationBackoffTaskHandler) Validate(
	ctx chasm.Context,
	op *Operation,
	attrs chasm.TaskInvocation,
	task *nexusoperationpb.InvocationBackoffTask,
) (bool, error) {
	return op.Status == nexusoperationpb.OPERATION_STATUS_BACKING_OFF && op.GetAttempt() == task.GetAttempt(), nil
}

func (h *operationBackoffTaskHandler) Execute(
	ctx chasm.MutableContext,
	op *Operation,
	attrs chasm.TaskAttributes,
	task *nexusoperationpb.InvocationBackoffTask,
) error {
	return transitionRescheduled.Apply(op, ctx, EventRescheduled{})
}

type operationScheduleToStartTimeoutTaskHandler struct {
	chasm.PureTaskHandlerBase
	config *Config

	metricsHandler metrics.Handler
	logger         log.Logger
}

func newOperationScheduleToStartTimeoutTaskHandler(opts operationTaskHandlerOptions) *operationScheduleToStartTimeoutTaskHandler {
	return &operationScheduleToStartTimeoutTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		logger:         opts.Logger,
	}
}

func (h *operationScheduleToStartTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	op *Operation,
	attrs chasm.TaskInvocation,
	task *nexusoperationpb.ScheduleToStartTimeoutTask,
) (bool, error) {
	return TransitionStarted.Possible(op), nil
}

func (h *operationScheduleToStartTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	op *Operation,
	attrs chasm.TaskAttributes,
	task *nexusoperationpb.ScheduleToStartTimeoutTask,
) error {
	return op.onTimedOut(ctx, &failurepb.Failure{
		Message: "operation timed out",
		FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
			TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
				TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
			},
		},
	}, false)
}

type operationStartToCloseTimeoutTaskHandler struct {
	chasm.PureTaskHandlerBase
	config *Config

	metricsHandler metrics.Handler
	logger         log.Logger
}

func newOperationStartToCloseTimeoutTaskHandler(opts operationTaskHandlerOptions) *operationStartToCloseTimeoutTaskHandler {
	return &operationStartToCloseTimeoutTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		logger:         opts.Logger,
	}
}

func (h *operationStartToCloseTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	op *Operation,
	attrs chasm.TaskInvocation,
	task *nexusoperationpb.StartToCloseTimeoutTask,
) (bool, error) {
	return op.Status == nexusoperationpb.OPERATION_STATUS_STARTED, nil
}

func (h *operationStartToCloseTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	op *Operation,
	attrs chasm.TaskAttributes,
	task *nexusoperationpb.StartToCloseTimeoutTask,
) error {
	return op.onTimedOut(ctx, &failurepb.Failure{
		Message: "operation timed out",
		FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
			TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
				TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
			},
		},
	}, false)
}

type operationScheduleToCloseTimeoutTaskHandler struct {
	chasm.PureTaskHandlerBase
	config *Config

	metricsHandler metrics.Handler
	logger         log.Logger
}

func newOperationScheduleToCloseTimeoutTaskHandler(opts operationTaskHandlerOptions) *operationScheduleToCloseTimeoutTaskHandler {
	return &operationScheduleToCloseTimeoutTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		logger:         opts.Logger,
	}
}

func (h *operationScheduleToCloseTimeoutTaskHandler) Validate(
	ctx chasm.Context,
	op *Operation,
	attrs chasm.TaskInvocation,
	task *nexusoperationpb.ScheduleToCloseTimeoutTask,
) (bool, error) {
	return TransitionTimedOut.Possible(op), nil
}

func (h *operationScheduleToCloseTimeoutTaskHandler) Execute(
	ctx chasm.MutableContext,
	op *Operation,
	attrs chasm.TaskAttributes,
	task *nexusoperationpb.ScheduleToCloseTimeoutTask,
) error {
	return op.onTimedOut(ctx, &failurepb.Failure{
		Message: "operation timed out",
		FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
			TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
				TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
			},
		},
	}, false)
}
