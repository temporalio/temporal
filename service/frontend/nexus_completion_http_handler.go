package frontend

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/headers"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/rpc"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/nexusworkflowref"
	"go.temporal.io/server/service/frontend/configs"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const nexusCompletionAPIName = configs.CompleteNexusOperation
const nexusCompletionMethodName = "CompleteNexusOperation"

type nexusCompletionHandler struct {
	ClusterMetadata                      cluster.Metadata
	NamespaceRegistry                    namespace.Registry
	Logger                               log.Logger
	MetricsHandler                       metrics.Handler
	Config                               *Config
	CallbackTokenGenerator               *commonnexus.CallbackTokenGenerator
	HistoryClient                        resource.HistoryClient
	TelemetryInterceptor                 *interceptor.TelemetryInterceptor
	RequestErrorHandler                  *interceptor.RequestErrorHandler
	NamespaceValidationInterceptor       *interceptor.NamespaceValidatorInterceptor
	NamespaceRateLimitInterceptor        interceptor.NamespaceRateLimitInterceptor
	NamespaceConcurrencyLimitInterceptor *interceptor.ConcurrentRequestLimitInterceptor
	RateLimitInterceptor                 *interceptor.RateLimitInterceptor
	AuthInterceptor                      *authorization.Interceptor
	RedirectionInterceptor               *interceptor.Redirection
	ForwardingClients                    *cluster.FrontendHTTPClientCache
	HTTPTraceProvider                    commonnexus.HTTPClientTraceProvider
	LinkValidator                        commonlinks.Validator
	clientVersionChecker                 headers.VersionChecker
	preProcessErrorsCounter              metrics.CounterIface
}

type nexusCompletionHTTPHandler struct {
	httpHandler http.Handler
}

func newNexusCompletionHandler(
	clusterMetadata cluster.Metadata,
	namespaceRegistry namespace.Registry,
	logger log.Logger,
	metricsHandler metrics.Handler,
	serviceConfig *Config,
	callbackTokenGenerator *commonnexus.CallbackTokenGenerator,
	historyClient resource.HistoryClient,
	telemetryInterceptor *interceptor.TelemetryInterceptor,
	requestErrorHandler *interceptor.RequestErrorHandler,
	namespaceValidationInterceptor *interceptor.NamespaceValidatorInterceptor,
	namespaceRateLimitInterceptor interceptor.NamespaceRateLimitInterceptor,
	namespaceConcurrencyLimitInterceptor *interceptor.ConcurrentRequestLimitInterceptor,
	rateLimitInterceptor *interceptor.RateLimitInterceptor,
	authInterceptor *authorization.Interceptor,
	redirectionInterceptor *interceptor.Redirection,
	forwardingClients *cluster.FrontendHTTPClientCache,
	httpTraceProvider commonnexus.HTTPClientTraceProvider,
	linkValidator commonlinks.Validator,
) *nexusCompletionHandler {
	return &nexusCompletionHandler{
		ClusterMetadata:                      clusterMetadata,
		NamespaceRegistry:                    namespaceRegistry,
		Logger:                               log.With(logger, tag.NexusStageCallerInbound),
		MetricsHandler:                       metricsHandler,
		Config:                               serviceConfig,
		CallbackTokenGenerator:               callbackTokenGenerator,
		HistoryClient:                        historyClient,
		TelemetryInterceptor:                 telemetryInterceptor,
		RequestErrorHandler:                  requestErrorHandler,
		NamespaceValidationInterceptor:       namespaceValidationInterceptor,
		NamespaceRateLimitInterceptor:        namespaceRateLimitInterceptor,
		NamespaceConcurrencyLimitInterceptor: namespaceConcurrencyLimitInterceptor,
		RateLimitInterceptor:                 rateLimitInterceptor,
		AuthInterceptor:                      authInterceptor,
		RedirectionInterceptor:               redirectionInterceptor,
		ForwardingClients:                    forwardingClients,
		HTTPTraceProvider:                    httpTraceProvider,
		LinkValidator:                        linkValidator,
		clientVersionChecker:                 headers.NewDefaultVersionChecker(),
		preProcessErrorsCounter:              metricsHandler.Counter(metrics.NexusCompletionRequestPreProcessErrors.Name()),
	}
}

func newNexusCompletionHTTPHandler(handler *nexusCompletionHandler) *nexusCompletionHTTPHandler {
	return &nexusCompletionHTTPHandler{
		httpHandler: nexusrpc.NewCompletionHTTPHandler(nexusrpc.CompletionHandlerOptions{
			Handler:    handler,
			Logger:     log.NewSlogLogger(handler.Logger),
			Serializer: commonnexus.PayloadSerializer,
		}),
	}
}

// CompleteOperation implements nexus.CompletionHandler.
// nolint:revive // (cyclomatic complexity) This function is long but the complexity is justified.
func (h *nexusCompletionHandler) CompleteOperation(ctx context.Context, r *nexusrpc.CompletionRequest) (retErr error) {
	startTime := time.Now()
	token, err := commonnexus.DecodeCallbackToken(r.HTTPRequest.Header.Get(commonnexus.CallbackTokenHeader))
	if err != nil {
		h.Logger.Error("failed to decode callback token", tag.Error(err))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
	}

	completion, err := h.CallbackTokenGenerator.DecodeCompletion(token)
	if err != nil {
		h.Logger.Error("failed to decode completion from token", tag.Error(err))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
	}
	if completion.GetRequestId() == "" {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
	}

	// Determine the target namespace, workflow, and run ID from the completion token. The CHASM
	// ComponentRef is canonical when present; otherwise the top-level HSM fields are used. Shared
	// with the system-callback router via commonnexus.CompletionTarget so the two can't drift.
	targetNamespaceID, targetBusinessID, targetRunID, err := commonnexus.CompletionTarget(completion)
	if err != nil {
		h.Logger.Error("failed to unmarshal CHASM component ref", tag.Error(err))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
	}

	ns, err := h.NamespaceRegistry.GetNamespaceByID(namespace.ID(targetNamespaceID))
	if err != nil {
		h.Logger.Error("failed to get namespace for nexus completion request", tag.WorkflowNamespaceID(targetNamespaceID), tag.Error(err))
		h.preProcessErrorsCounter.Record(1)
		if _, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); ok {
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "namespace %q not found", targetNamespaceID)
		}
		return commonnexus.ConvertGRPCError(err, false)
	}
	logger := log.With(
		h.Logger,
		tag.Operation(nexusCompletionMethodName),
		tag.WorkflowNamespace(ns.Name().String()),
		tag.WorkflowNamespaceID(targetNamespaceID),
		tag.WorkflowID(targetBusinessID),
		tag.WorkflowRunID(targetRunID),
		tag.RequestID(completion.GetRequestId()),
	)
	rCtx := &requestContext{
		nexusCompletionHandler: h,
		namespace:              ns,
		businessID:             targetBusinessID,
		logger:                 logger,
		metricsHandler:         h.MetricsHandler.WithTags(metrics.NamespaceTag(ns.Name().String())),
		metricsHandlerForInterceptors: h.MetricsHandler.WithTags(
			metrics.OperationTag(nexusCompletionMethodName),
			metrics.NamespaceTag(ns.Name().String()),
		),
		requestStartTime: startTime,
	}
	if r.HTTPRequest.Header != nil {
		rCtx.originalHeaders = r.HTTPRequest.Header.Clone()
	}
	ctx = rCtx.augmentContext(ctx, r.HTTPRequest.Header)
	defer rCtx.capturePanicAndRecordMetrics(&ctx, &retErr)

	if r.HTTPRequest.URL.Path != commonnexus.PathCompletionCallbackNoIdentifier {
		nsNameEscaped := commonnexus.RouteCompletionCallback.Deserialize(mux.Vars(r.HTTPRequest))
		nsName, err := url.PathUnescape(nsNameEscaped)
		if err != nil {
			logger.Error("failed to extract namespace from request", tag.Error(err))
			h.preProcessErrorsCounter.Record(1)
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid URL")
		}
		if nsName != ns.Name().String() {
			logger.Error(
				"namespace in callback URL doesn't match the completion token",
				tag.String("url-namespace", nsName),
			)
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
		}
	}

	if err := rCtx.interceptRequest(ctx, r); err != nil {
		if _, ok := errors.AsType[*serviceerror.NamespaceNotActive](err); ok {
			return h.forwardCompleteOperation(ctx, r, rCtx)
		}
		return err
	}
	tokenLimit := h.Config.MaxNexusOperationTokenLength(ns.Name().String())
	if len(r.OperationToken) > tokenLimit {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "operation token length exceeds allowed limit (%d/%d)", len(r.OperationToken), tokenLimit)
	}

	links := commonnexus.ConvertAndSanitizeHandlerLinks(r.Links, ns.Name().String(), h.LinkValidator, logger)

	var successPayload *commonpb.Payload
	switch r.State { // nolint:exhaustive
	case nexus.OperationStateFailed, nexus.OperationStateCanceled:
		// no validation needed
	case nexus.OperationStateSucceeded:
		var result *commonpb.Payload
		if err := r.Result.Consume(&result); err != nil {
			logger.Error("cannot deserialize payload from completion result", tag.Error(err))
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid result content")
		}
		if result.Size() > h.Config.BlobSizeLimitError(ns.Name().String()) {
			logger.Warn("payload size exceeds error limit")
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "result exceeds size limit")
		}
		successPayload = result
	default:
		// The Nexus SDK ensures this never happens but just in case...
		logger.Error("invalid operation state in completion request", tag.String("state", string(r.State)))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid completion state")
	}

	err = h.completeOperation(ctx, logger, completion, successPayload, r, links, h.Config.EnableChasm(ns.Name().String()))
	if err == nil {
		return nil
	}
	logger.Error("failed to process nexus completion request", tag.Error(err))
	if _, ok := errors.AsType[*serviceerror.NamespaceNotActive](err); ok {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "cluster inactive")
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		closed, lookupErr := isClosedWorkflowExecution(ctx, h.HistoryClient, ns.ID().String(), completion)
		if lookupErr != nil {
			return commonnexus.ConvertGRPCError(lookupErr, false)
		}
		if closed {
			return &nexus.HandlerError{
				Type:          nexus.HandlerErrorTypeNotFound,
				Message:       err.Error(),
				RetryBehavior: nexus.HandlerErrorRetryBehaviorRetryable,
				Cause:         err,
			}
		}
		return commonnexus.ConvertGRPCError(err, true)
	}
	return commonnexus.ConvertGRPCError(err, false)
}

// isClosedWorkflowExecution distinguishes a closed run that may later be reset from a deleted run.
func isClosedWorkflowExecution(
	ctx context.Context,
	historyClient historyservice.HistoryServiceClient,
	namespaceID string,
	completion *tokenspb.NexusOperationCompletion,
) (bool, error) {
	if len(completion.GetComponentRef()) > 0 {
		converted, err := nexusworkflowref.CHASMRefToHSMRef(completion)
		if err != nil {
			return false, nil
		}
		completion = converted
	}
	if completion.GetWorkflowId() == "" {
		return false, nil
	}
	resp, err := historyClient.GetMutableState(ctx, &historyservice.GetMutableStateRequest{
		NamespaceId: namespaceID,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: completion.GetWorkflowId(),
			RunId:      completion.GetRunId(),
		},
	})
	if err != nil {
		return false, err
	}
	switch resp.GetWorkflowStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
		enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return true, nil
	default:
		return false, nil
	}
}

// completeOperation dispatches the completion to the framework named by its
// token. If that framework no longer has the operation, the token is converted
// to the other framework and retried once.
func (h *nexusCompletionHandler) completeOperation(
	ctx context.Context,
	logger log.Logger,
	completion *tokenspb.NexusOperationCompletion,
	successPayload *commonpb.Payload,
	req *nexusrpc.CompletionRequest,
	links []*commonpb.Link,
	chasmEnabled bool,
) error {
	isChasm := len(completion.GetComponentRef()) > 0
	var err error
	if isChasm {
		err = h.completeChasmOperation(ctx, logger, completion, successPayload, req, links)
	} else {
		err = h.completeHSMOperation(ctx, completion, successPayload, req, links)
	}
	if _, notFound := errors.AsType[*serviceerror.NotFound](err); !notFound || completion.GetRequestId() == "" {
		return err
	}
	// If the workflow itself is gone, the operation cannot exist in either framework.
	if isTerminalCompletionError(err) {
		return err
	}
	// Only try HSM -> CHASM when this namespace can have CHASM workflow state.
	if !isChasm && !chasmEnabled {
		return err
	}
	converted, convErr := convertCompletionToOtherFramework(completion)
	if convErr != nil {
		logger.Warn("failed to convert nexus completion token to the other framework", tag.Error(convErr))
		return err
	}
	var fallbackErr error
	if isChasm {
		fallbackErr = h.completeHSMOperation(ctx, converted, successPayload, req, links)
	} else {
		fallbackErr = h.completeChasmOperation(ctx, logger, converted, successPayload, req, links)
	}
	// If the fallback also reports NotFound, the operation is gone in both frameworks.
	// Return the error from the initial attempt.
	if _, fbNotFound := errors.AsType[*serviceerror.NotFound](fallbackErr); fbNotFound {
		return err
	}
	return fallbackErr
}

// isTerminalCompletionError reports whether err means the workflow is already
// completed or does not exist. These arrive as NotFound errors from history.
func isTerminalCompletionError(err error) bool {
	var nfe *serviceerror.NotFound
	if !errors.As(err, &nfe) {
		return false
	}
	msg := nfe.Error()
	return msg == consts.ErrWorkflowCompleted.Error() || msg == consts.ErrWorkflowExecutionNotFound.Error()
}

// convertCompletionToOtherFramework converts a workflow Nexus completion token
// between HSM and CHASM forms.
func convertCompletionToOtherFramework(completion *tokenspb.NexusOperationCompletion) (*tokenspb.NexusOperationCompletion, error) {
	if len(completion.GetComponentRef()) > 0 {
		return nexusworkflowref.CHASMRefToHSMRef(completion)
	}
	return nexusworkflowref.HSMRefToCHASMRef(completion)
}

func (h *nexusCompletionHandler) completeHSMOperation(
	ctx context.Context,
	completion *tokenspb.NexusOperationCompletion,
	successPayload *commonpb.Payload,
	req *nexusrpc.CompletionRequest,
	links []*commonpb.Link,
) error {
	hr := &historyservice.CompleteNexusOperationRequest{
		Completion:     completion,
		State:          string(req.State),
		OperationToken: req.OperationToken,
		StartTime:      timestamppb.New(req.StartTime),
		Links:          links,
	}

	switch req.State { // nolint:exhaustive
	case nexus.OperationStateFailed, nexus.OperationStateCanceled:
		hr.Outcome = &historyservice.CompleteNexusOperationRequest_Failure{
			Failure: commonnexus.NexusFailureToProtoFailure(*req.Error.OriginalFailure),
		}
	case nexus.OperationStateSucceeded:
		hr.Outcome = &historyservice.CompleteNexusOperationRequest_Success{
			Success: successPayload,
		}
	default:
		// Should be unreachable as validated earlier.
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid completion state")
	}

	_, err := h.HistoryClient.CompleteNexusOperation(ctx, hr)
	return err
}

func (h *nexusCompletionHandler) completeChasmOperation(
	ctx context.Context,
	logger log.Logger,
	completion *tokenspb.NexusOperationCompletion,
	successPayload *commonpb.Payload,
	req *nexusrpc.CompletionRequest,
	links []*commonpb.Link,
) error {
	hr := &historyservice.CompleteNexusOperationChasmRequest{
		Completion: &tokenspb.NexusOperationCompletion{
			RequestId:    completion.GetRequestId(),
			ComponentRef: completion.GetComponentRef(),
		},
		Links:          links,
		OperationToken: req.OperationToken,
	}
	if !req.StartTime.IsZero() {
		hr.StartTime = timestamppb.New(req.StartTime)
	}
	if !req.CloseTime.IsZero() {
		hr.CloseTime = timestamppb.New(req.CloseTime)
	}

	switch req.State { // nolint:exhaustive
	case nexus.OperationStateFailed, nexus.OperationStateCanceled:
		// Temporal->Temporal calls transmit the real failure as the wrapper OperationError's cause.
		// Unwrap it so the caller sees the handler's original error (message, type, details, and
		// canceled/terminated info) rather than the generic wrapper.
		nexusFailure := nexusrpc.UnwrapFailure(req.Error.OriginalFailure)
		failure, err := commonnexus.NexusFailureToTemporalFailure(*nexusFailure)
		if err != nil {
			logger.Error("cannot convert nexus failure from completion request", tag.Error(err))
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid failure content")
		}
		// A canceled completion must carry CanceledFailureInfo so that it is recorded as canceled instead of failed.
		if req.State == nexus.OperationStateCanceled {
			failure = commonnexus.CoerceToCanceledFailure(failure)
		}
		hr.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Failure{
			Failure: failure,
		}
	case nexus.OperationStateSucceeded:
		hr.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Success{
			Success: successPayload,
		}
	default:
		// Should be unreachable as validated earlier.
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid completion state")
	}

	_, err := h.HistoryClient.CompleteNexusOperationChasm(ctx, hr)
	return err
}

func (h *nexusCompletionHandler) forwardCompleteOperation(ctx context.Context, r *nexusrpc.CompletionRequest, rCtx *requestContext) error {
	targetCluster := rCtx.namespace.ActiveClusterName(namespace.RoutingKey{ID: rCtx.businessID})
	logger := log.With(
		rCtx.logger,
		tag.SourceCluster(h.ClusterMetadata.GetCurrentClusterName()),
		tag.TargetCluster(targetCluster),
	)

	client, err := h.ForwardingClients.Get(targetCluster)
	if err != nil {
		logger.Error("unable to get HTTP client for forward request", tag.Error(err))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "internal error")
	}

	forwardURL, err := url.JoinPath(client.BaseURL(), commonnexus.RouteCompletionCallback.Path(rCtx.namespace.Name().String()))
	if err != nil {
		logger.Error("failed to construct forwarding request URL", tag.Error(err))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "internal error")
	}

	if h.HTTPTraceProvider != nil {
		traceLogger := log.With(logger, tag.AttemptStart(time.Now().UTC()))
		if trace := h.HTTPTraceProvider.NewForwardingTrace(traceLogger); trace != nil {
			ctx = httptrace.WithClientTrace(ctx, trace)
		}
	}

	var completion nexusrpc.CompleteOperationOptions
	switch r.State {
	case nexus.OperationStateSucceeded:
		completion = nexusrpc.CompleteOperationOptions{
			Result:         r.Result.Reader,
			OperationToken: r.OperationToken,
			StartTime:      r.StartTime,
			CloseTime:      r.CloseTime,
			Links:          r.Links,
		}
	case nexus.OperationStateFailed, nexus.OperationStateCanceled:
		// For unsuccessful operations, the Nexus framework reads and closes the original request body to deserialize
		// the failure, so we must construct a new completion to forward.
		completion = nexusrpc.CompleteOperationOptions{
			Error:          r.Error,
			OperationToken: r.OperationToken,
			StartTime:      r.StartTime,
			CloseTime:      r.CloseTime,
			Links:          r.Links,
		}
	default:
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation state: %q", r.State)
	}

	rCtx.originalHeaders.Set(interceptor.DCRedirectionAPIHeaderName, "true")
	rCtx.originalHeaders.Set(interceptor.DCRedirectionSourceCellHeaderName, h.ClusterMetadata.GetCurrentClusterName())
	cc := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		HTTPCaller: (&forwardingHTTPHeaderWrapper{
			client:                 client,
			originalRequestHeaders: rCtx.originalHeaders,
		}).Do,
	})
	return cc.CompleteOperation(ctx, forwardURL, completion)
}

func (h *nexusCompletionHTTPHandler) RegisterRoutes(r *mux.Router) {
	r.Path("/" + commonnexus.RouteCompletionCallback.Representation()).HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, rpc.MaxNexusAPIRequestBodyBytes)
		h.httpHandler.ServeHTTP(w, r)
	})
	r.Path(commonnexus.PathCompletionCallbackNoIdentifier).HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, rpc.MaxNexusAPIRequestBodyBytes)
		h.httpHandler.ServeHTTP(w, r)
	})
}

type forwardingHTTPHeaderWrapper struct {
	client                 *common.FrontendHTTPClient
	originalRequestHeaders http.Header
}

func (f *forwardingHTTPHeaderWrapper) Do(req *http.Request) (*http.Response, error) {
	// For forwarded requests, copy the original HTTP headers without sanitization.
	for k, v := range f.originalRequestHeaders {
		if req.Header.Get(k) == "" {
			req.Header.Set(k, v[0])
		}
	}
	return f.client.Do(req)
}

type requestContext struct {
	*nexusCompletionHandler
	logger                        log.Logger
	metricsHandler                metrics.Handler
	metricsHandlerForInterceptors metrics.Handler
	namespace                     *namespace.Namespace
	businessID                    string
	cleanupFunctions              []func(error)
	requestStartTime              time.Time
	outcomeTag                    metrics.Tag
	forwarded                     bool
	originalHeaders               http.Header
}

func (c *requestContext) augmentContext(ctx context.Context, header http.Header) context.Context {
	ctx = metrics.AddMetricsContext(ctx)
	ctx = interceptor.AddTelemetryContext(ctx, c.metricsHandlerForInterceptors)
	ctx = interceptor.PopulateCallerInfo(
		ctx,
		func() string { return c.namespace.Name().String() },
		func() string { return nexusCompletionMethodName },
	)
	if userAgent := header.Get(headerUserAgent); userAgent != "" {
		// Preserve original strict behavior: only process if exactly one delimiter present.
		if strings.Count(userAgent, clientNameVersionDelim) == 1 {
			parts := strings.SplitN(userAgent, clientNameVersionDelim, 2)
			if len(parts) == 2 { // defensive
				mdIncoming, ok := metadata.FromIncomingContext(ctx)
				if !ok {
					mdIncoming = metadata.MD{}
				}
				mdIncoming.Set(headers.ClientNameHeaderName, parts[0])
				mdIncoming.Set(headers.ClientVersionHeaderName, parts[1])
				ctx = metadata.NewIncomingContext(ctx, mdIncoming)
			}
		}
	}
	return headers.Propagate(ctx)
}

func (c *requestContext) capturePanicAndRecordMetrics(ctxPtr *context.Context, errPtr *error) {
	recovered := recover() //nolint:revive
	if recovered != nil {
		err, ok := recovered.(error)
		if !ok {
			err = fmt.Errorf("panic: %v", recovered)
		}

		st := string(debug.Stack())
		c.logger.Error("Panic captured", tag.SysStackTrace(st), tag.Error(err))
		*errPtr = err
	}
	if *errPtr == nil {
		if c.forwarded {
			c.metricsHandler = c.metricsHandler.WithTags(metrics.OutcomeTag("request_forwarded"))
		} else {
			c.metricsHandler = c.metricsHandler.WithTags(metrics.OutcomeTag("success"))
		}
	} else if c.outcomeTag.Key != "" {
		c.metricsHandler = c.metricsHandler.WithTags(c.outcomeTag)
	} else {
		if he, ok := errors.AsType[*nexus.HandlerError](*errPtr); ok {
			c.metricsHandler = c.metricsHandler.WithTags(metrics.OutcomeTag("error_" + strings.ToLower(string(he.Type))))
		} else {
			c.metricsHandler = c.metricsHandler.WithTags(metrics.OutcomeTag("error_internal"))
		}
	}

	// Record Nexus-specific metrics
	c.metricsHandler.Counter(metrics.NexusCompletionRequests.Name()).Record(1)
	c.metricsHandler.Histogram(metrics.NexusCompletionLatencyHistogram.Name(), metrics.Milliseconds).Record(time.Since(c.requestStartTime).Milliseconds())

	// Record general telemetry metrics
	metrics.ServiceRequests.With(c.metricsHandlerForInterceptors).Record(1)
	c.TelemetryInterceptor.RecordLatencyMetrics(*ctxPtr, c.requestStartTime, c.metricsHandlerForInterceptors)

	for _, fn := range c.cleanupFunctions {
		fn(*errPtr)
	}
}

// TODO(bergundy): Merge this with the interceptRequest method in nexus_handler.go.
func (c *requestContext) interceptRequest(ctx context.Context, request *nexusrpc.CompletionRequest) error {
	var tlsInfo *credentials.TLSInfo
	if request.HTTPRequest.TLS != nil {
		tlsInfo = &credentials.TLSInfo{
			State:          *request.HTTPRequest.TLS,
			CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity},
		}
	}

	authInfo := c.AuthInterceptor.GetAuthInfo(tlsInfo, request.HTTPRequest.Header, func() string {
		if !c.Config.NexusEnforceJWTAudience() {
			return ""
		}
		return c.AuthInterceptor.HTTPAudience(ctx, request.HTTPRequest.Header)
	})

	var claims *authorization.Claims
	var err error
	if authInfo != nil {
		claims, err = c.AuthInterceptor.GetClaims(authInfo)
		if err != nil {
			return err
		}
		// Make the auth info and claims available on the context.
		ctx = c.AuthInterceptor.EnhanceContext(ctx, authInfo, claims)
	}

	_, err = c.AuthInterceptor.Authorize(ctx, claims, &authorization.CallTarget{
		APIName:   nexusCompletionAPIName,
		Namespace: c.namespace.Name().String(),
		Request:   request,
	})
	if err != nil {
		// If frontend.exposeAuthorizerErrors is false, Authorize err is either an explicitly set reason,
		// a marked NotFound rejection, or a generic "Request unauthorized." message.
		// Otherwise, expose the underlying error.
		if nfErr := authorization.NotFoundError(err); nfErr != nil {
			c.outcomeTag = metrics.OutcomeTag("unauthorized")
			return commonnexus.ConvertGRPCError(nfErr, true)
		}
		if permissionDeniedError, ok := errors.AsType[*serviceerror.PermissionDenied](err); ok {
			c.outcomeTag = metrics.OutcomeTag("unauthorized")
			return commonnexus.AdaptAuthorizeError(permissionDeniedError)
		}
		c.outcomeTag = metrics.OutcomeTag("internal_auth_error")
		c.logger.Error("Authorization internal error with processing nexus callback", tag.Error(err))
		return commonnexus.ConvertGRPCError(err, false)
	}

	if err := c.NamespaceValidationInterceptor.ValidateState(c.namespace, nexusCompletionAPIName, c.businessID); err != nil {
		c.outcomeTag = metrics.OutcomeTag("invalid_namespace_state")
		return commonnexus.ConvertGRPCError(err, false)
	}

	// Redirect if current cluster is passive for this namespace.
	if c.namespace.ActiveClusterName(namespace.RoutingKey{ID: c.businessID}) != c.ClusterMetadata.GetCurrentClusterName() {
		if c.shouldForwardRequest(ctx, request.HTTPRequest.Header, c.businessID) {
			c.forwarded = true
			handler, forwardStartTime := c.RedirectionInterceptor.BeforeCall(nexusCompletionMethodName)
			c.cleanupFunctions = append(c.cleanupFunctions, func(retErr error) {
				c.RedirectionInterceptor.AfterCall(handler, forwardStartTime, c.namespace.ActiveClusterName(namespace.RoutingKey{ID: c.businessID}), c.namespace.Name().String(), retErr)
			})
			// Handler methods should have special logic to forward requests if this method returns a serviceerror.NamespaceNotActive error.
			return serviceerror.NewNamespaceNotActive(c.namespace.Name().String(), c.ClusterMetadata.GetCurrentClusterName(), c.namespace.ActiveClusterName(namespace.RoutingKey{ID: c.businessID}))
		}
		c.metricsHandler = c.metricsHandler.WithTags(metrics.OutcomeTag("namespace_inactive_forwarding_disabled"))
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "cluster inactive")
	}

	c.cleanupFunctions = append(c.cleanupFunctions, func(retErr error) {
		if retErr != nil {
			c.RequestErrorHandler.HandleError(
				request,
				nexusCompletionAPIName,
				c.metricsHandlerForInterceptors,
				[]tag.Tag{tag.Operation(nexusCompletionMethodName), tag.WorkflowNamespace(c.namespace.Name().String())},
				retErr,
				c.namespace.Name(),
			)
		}
	})

	cleanup, err := c.NamespaceConcurrencyLimitInterceptor.Allow(c.namespace.Name(), nexusCompletionAPIName, c.metricsHandlerForInterceptors, request)
	c.cleanupFunctions = append(c.cleanupFunctions, func(error) { cleanup() })
	if err != nil {
		c.outcomeTag = metrics.OutcomeTag("namespace_concurrency_limited")
		return commonnexus.ConvertGRPCError(err, false)
	}

	if err := c.NamespaceRateLimitInterceptor.Allow(
		ctx,
		c.namespace.Name(),
		nexusCompletionAPIName,
		request.HTTPRequest.Header,
	); err != nil {
		c.outcomeTag = metrics.OutcomeTag("namespace_rate_limited")
		return commonnexus.ConvertGRPCError(err, true)
	}

	if err := c.RateLimitInterceptor.Allow(nexusCompletionAPIName, request.HTTPRequest.Header); err != nil {
		c.outcomeTag = metrics.OutcomeTag("global_rate_limited")
		return commonnexus.ConvertGRPCError(err, true)
	}

	if err := c.clientVersionChecker.ClientSupported(ctx); err != nil {
		c.outcomeTag = metrics.OutcomeTag("unsupported_client")
		return commonnexus.ConvertGRPCError(err, true)
	}

	return nil
}

// TODO: copied from nexus_handler.go; should be combined with other intercept logic.
// Combines logic from RedirectionInterceptor.redirectionAllowed and some from
// SelectedAPIsForwardingRedirectionPolicy.getTargetClusterAndIsNamespaceNotActiveAutoForwarding so all
// redirection conditions can be checked at once. If either of those methods are updated, this should
// be kept in sync.
func (c *requestContext) shouldForwardRequest(ctx context.Context, header http.Header, businessID string) bool {
	redirectHeader := header.Get(interceptor.DCRedirectionContextHeaderName)
	redirectAllowed, err := strconv.ParseBool(redirectHeader)
	if err != nil {
		redirectAllowed = true
	}
	return redirectAllowed &&
		c.RedirectionInterceptor.RedirectionAllowed(ctx) &&
		c.namespace.IsGlobalNamespace() &&
		c.Config.EnableNamespaceNotActiveAutoForwarding(c.namespace.Name().String())
}
