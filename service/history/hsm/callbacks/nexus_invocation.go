package callbacks

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	queuescommon "go.temporal.io/server/service/history/queues/common"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
)

var retryable4xxErrorTypes = []int{
	http.StatusRequestTimeout,
	http.StatusTooManyRequests,
}

type CanGetNexusCompletion interface {
	GetNexusCompletion(ctx context.Context, requestID string) (nexusrpc.CompleteOperationOptions, error)
}

type nexusInvocation struct {
	nexus             *persistencespb.Callback_Nexus
	completion        nexusrpc.CompleteOperationOptions
	workflowID, runID string
	requestID         string
	attempt           int32
}

func (n nexusInvocation) WrapError(result invocationResult, err error) error {
	if failure, ok := result.(invocationResultRetry); ok {
		if handlerErr, ok := errors.AsType[*nexus.HandlerError](failure.err); ok &&
			handlerErr.Type == nexus.HandlerErrorTypeNotFound {
			return err
		}
		return queueserrors.NewDestinationDownError(failure.err.Error(), err)
	}
	return err
}

func (n nexusInvocation) Invoke(ctx context.Context, ns *namespace.Namespace, e taskExecutor, task InvocationTask) invocationResult {
	callbackLogger := log.With(e.Logger,
		tag.WorkflowNamespace(ns.Name().String()),
		tag.Operation("CompleteNexusOperation"),
		tag.Destination(task.destination),
		tag.WorkflowID(n.workflowID),
		tag.WorkflowRunID(n.runID),
		tag.NexusCompletionSource(chasm.WorkflowArchetype),
		tag.Attempt(n.attempt),
		tag.RequestID(n.requestID),
	)
	if e.HTTPTraceProvider != nil {
		traceLogger := log.With(callbackLogger, tag.AttemptStart(time.Now().UTC()))
		if trace := e.HTTPTraceProvider.NewTrace(n.attempt, traceLogger); trace != nil {
			ctx = httptrace.WithClientTrace(ctx, trace)
		}
	}

	client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		HTTPCaller: e.HTTPCallerProvider(queuescommon.NamespaceIDAndDestination{
			NamespaceID: ns.ID().String(),
			Destination: task.Destination(),
		}),
		Serializer: commonnexus.PayloadSerializer,
	})
	// Make the call and record metrics.
	startTime := time.Now()

	n.completion.Header = n.nexus.Header
	err := client.CompleteOperation(ctx, n.nexus.Url, n.completion)

	namespaceTag := metrics.NamespaceTag(ns.Name().String())
	destTag := metrics.DestinationTag(task.Destination())
	statusCodeTag := metrics.OutcomeTag(outcomeTag(ctx, err))
	completionSourceTag := metrics.NexusCompletionSourceTag(chasm.WorkflowArchetype)
	e.MetricsHandler.Counter(RequestCounter.Name()).Record(1, namespaceTag, destTag, statusCodeTag, completionSourceTag)
	e.MetricsHandler.Timer(RequestLatencyHistogram.Name()).Record(time.Since(startTime), namespaceTag, destTag, statusCodeTag, completionSourceTag)

	if err != nil {
		retryable := isRetryableCallError(err)
		callbackLogger.Error(
			"Callback request failed",
			tag.Error(err),
			tag.Bool("retryable", retryable),
		)
		if retryable {
			return invocationResultRetry{err}
		}
		return invocationResultFail{err}
	}
	return invocationResultOK{}
}

func outcomeTag(callCtx context.Context, callErr error) string {
	if callErr != nil {
		if callCtx.Err() != nil {
			return "request-timeout"
		}
		if handlerErr, ok := errors.AsType[*nexus.HandlerError](callErr); ok {
			return "handler-error:" + commonnexus.BoundHandlerErrorType(string(handlerErr.Type))
		}
		return "unknown-error"
	}
	return "success"
}

func isRetryableCallError(err error) bool {
	if handlerError, ok := errors.AsType[*nexus.HandlerError](err); ok {
		return handlerError.Retryable()
	}
	// Redirects are never followed, and the destination will keep redirecting.
	return !errors.Is(err, commonnexus.ErrRedirectNotAllowed)
}
