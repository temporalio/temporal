package nexusoperations_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/converter"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/resource"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/hsmtest"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

var endpointEntry = &persistencespb.NexusEndpointEntry{
	Id: "enpdoint-id",
	Endpoint: &persistencespb.NexusEndpoint{
		Spec: &persistencespb.NexusEndpointSpec{
			Name: "endpoint",
			Target: &persistencespb.NexusEndpointTarget{
				Variant: &persistencespb.NexusEndpointTarget_External_{
					External: &persistencespb.NexusEndpointTarget_External{
						Url: "http://" + uuid.NewString(),
					},
				},
			},
		},
	},
}

func mustToPayload(t *testing.T, input any) *commonpb.Payload {
	conv := converter.GetDefaultDataConverter()
	payload, err := conv.ToPayload(input)
	require.NoError(t, err)
	return payload
}

func TestProcessInvocationTask(t *testing.T) {
	workflowNow := time.Date(2027, time.January, 1, 12, 0, 0, 0, time.UTC)
	handlerLink := &commonpb.Link_WorkflowEvent{
		Namespace:  "handler-ns",
		WorkflowId: "handler-wf-id",
		RunId:      "handler-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{
			EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			},
		},
	}
	handlerNexusLink := commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink)

	cases := []struct {
		name                       string
		endpointNotFound           bool
		eventHasNoEndpointID       bool
		cancelBeforeStart          bool
		header                     nexus.Header
		checkStartOperationOptions func(t *testing.T, options nexus.StartOperationOptions)
		onStartOperation           func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error)
		expectedMetricOutcome      string
		checkOutcome               func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent)
		checkCallerMetrics         func(t *testing.T, snapshot metricstest.CaptureSnapshot)
		requestTimeout             time.Duration
		schedToCloseTimeout        time.Duration
		startToCloseTimeout        time.Duration
		schedToStartTimeout        time.Duration
		destinationDown            bool
		expectDeleted              bool
		endpointLookupDelay        time.Duration
		// httpCallerErr, when set, fails the outbound HTTP call with this error instead of
		// performing a real request.
		httpCallerErr error
	}{
		{
			name:            "async start",
			requestTimeout:  time.Hour,
			destinationDown: false,
			checkStartOperationOptions: func(t *testing.T, options nexus.StartOperationOptions) {
				require.Len(t, options.Links, 1)
				var links []*commonpb.Link
				for _, nexusLink := range options.Links {
					link, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(nexusLink)
					require.NoError(t, err)
					links = append(links, &commonpb.Link{
						Variant: &commonpb.Link_WorkflowEvent_{
							WorkflowEvent: link,
						},
					})
				}
				require.NotNil(t, links[0].GetWorkflowEvent())
				protorequire.ProtoEqual(t, &commonpb.Link_WorkflowEvent{
					Namespace:  "ns-name",
					WorkflowId: "wf-id",
					RunId:      "run-id",
					Reference: &commonpb.Link_WorkflowEvent_EventRef{
						EventRef: &commonpb.Link_WorkflowEvent_EventReference{
							EventId:   1,
							EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
						},
					},
				}, links[0].GetWorkflowEvent())
			},
			onStartOperation: func(
				ctx context.Context,
				service, operation string,
				input *nexus.LazyValue,
				options nexus.StartOperationOptions,
			) (nexus.HandlerStartOperationResult[any], error) {
				nexus.AddHandlerLinks(ctx, handlerNexusLink)
				return &nexus.HandlerStartOperationResultAsync{
					OperationToken: "op-token",
				}, nil
			},
			expectedMetricOutcome: "pending",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_STARTED, op.State())
				require.Equal(t, workflowNow, op.StartedTime.AsTime(),
					"start-to-close deadlines must be anchored to workflow logical time")
				require.Len(t, events, 1)
				require.Equal(t, events[0].GetEventTime().AsTime(), op.StartedTime.AsTime(),
					"operation state and started history event must use the same timestamp")
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED, events[0].EventType)
				protorequire.ProtoEqual(t, &historypb.NexusOperationStartedEventAttributes{
					ScheduledEventId: 1,
					OperationToken:   "op-token",
					OperationId:      "op-token", //nolint:staticcheck // Verify compatibility with older servers.
					RequestId:        op.RequestId,
				}, events[0].GetNexusOperationStartedEventAttributes())
				require.Len(t, events[0].Links, 1)
				protorequire.ProtoEqual(t, handlerLink, events[0].Links[0].GetWorkflowEvent())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// Async start emits schedule-to-start; no terminal outcome counter yet.
				scheduleToStart := snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()]
				require.Len(t, scheduleToStart, 1)
				require.Equal(t, time.Duration(0), scheduleToStart[0].Value)
				require.Equal(t, "namespace-name", scheduleToStart[0].Tags["namespace"])
				require.Equal(t, "endpoint", scheduleToStart[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", scheduleToStart[0].Tags["workflowType"])
				require.Empty(t, snapshot[chasmnexus.NexusOperationSuccessCount.Name()])
			},
		},
		{
			name:                "sync start",
			requestTimeout:      time.Hour,
			schedToCloseTimeout: time.Hour,
			// To test this value is ignored when ScheduleToCloseTimeout is set (but still set on the header).
			header:          nexus.Header{nexus.HeaderOperationTimeout: commonnexus.FormatDuration(time.Millisecond)},
			destinationDown: false,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				// Also use this test case to check the input and options provided.
				if service != "service" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation name")
				}
				if operation != "operation" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation name")
				}
				if options.CallbackHeader.Get("temporal-callback-token") == "" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "empty callback token")
				}
				if options.CallbackURL != "http://localhost/callback" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback URL")
				}
				if options.Header.Get(nexus.HeaderOperationTimeout) != "1ms" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation timeout header: %s", options.Header.Get(nexus.HeaderOperationTimeout))
				}
				var v string
				if err := input.Consume(&v); err != nil || v != "input" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid input")
				}
				return &nexus.HandlerStartOperationResultSync[any]{Value: "result"}, nil
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SUCCEEDED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, events[0].EventType)
				attrs := &historypb.NexusOperationCompletedEventAttributes{
					ScheduledEventId: 1,
					Result:           mustToPayload(t, "result"),
					RequestId:        op.RequestId,
				}
				protorequire.ProtoEqual(t, attrs, events[0].GetNexusOperationCompletedEventAttributes())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				successCount := snapshot[chasmnexus.NexusOperationSuccessCount.Name()]
				require.Len(t, successCount, 1)
				require.Equal(t, int64(1), successCount[0].Value)
				require.Equal(t, "namespace-name", successCount[0].Tags["namespace"])
				require.Equal(t, "endpoint", successCount[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", successCount[0].Tags["workflowType"])
				// Sync success never started, so schedule-to-start (not start-to-close) is recorded.
				scheduleToClose := snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()]
				require.Len(t, scheduleToClose, 1)
				require.Equal(t, time.Duration(0), scheduleToClose[0].Value)
				scheduleToStart := snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()]
				require.Len(t, scheduleToStart, 1)
				require.Equal(t, time.Duration(0), scheduleToStart[0].Value)
				require.Empty(t, snapshot[chasmnexus.NexusOperationStartToCloseLatency.Name()])
			},
		},
		{
			name:            "sync failed",
			requestTimeout:  time.Hour,
			destinationDown: false,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, &nexus.OperationError{
					State:   nexus.OperationStateFailed,
					Message: "operation failed from handler",
					Cause: &nexus.FailureError{
						Failure: nexus.Failure{Message: "cause", Metadata: map[string]string{"encoding": "json/plain"}, Details: json.RawMessage("\"details\"")},
					},
				}
			},
			expectedMetricOutcome: "operation-unsuccessful:failed",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED, events[0].EventType)
				attrs := &historypb.NexusOperationFailedEventAttributes{
					ScheduledEventId: 1,
					RequestId:        op.RequestId,
					Failure: &failurepb.Failure{
						Message: "nexus operation completed unsuccessfully",
						FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{
							NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{
								ScheduledEventId: 1,
								Endpoint:         "endpoint",
								Service:          "service",
								Operation:        "operation",
							},
						},
						Cause: &failurepb.Failure{
							Message: "operation failed from handler",
							FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
									Type:         "OperationError",
									NonRetryable: true,
								},
							},
							Cause: &failurepb.Failure{
								Message: "cause",
								FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
									ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
										Type: "NexusFailure",
										Details: &commonpb.Payloads{
											Payloads: []*commonpb.Payload{
												mustToPayload(t, nexus.Failure{
													Metadata: map[string]string{"encoding": "json/plain"},
													Details:  json.RawMessage("\"details\""),
												}),
											},
										},
									},
								},
							},
						},
					},
				}
				protorequire.ProtoEqual(t, attrs, events[0].GetNexusOperationFailedEventAttributes())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// A synchronous OperationError(failed) emits the fail counter at the executor site.
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, int64(1), failedCount[0].Value)
				require.Equal(t, "namespace-name", failedCount[0].Tags["namespace"])
				require.Equal(t, "endpoint", failedCount[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", failedCount[0].Tags["workflowType"])
				require.Equal(t, "operation_error", failedCount[0].Tags["reason"])
				require.Empty(t, snapshot[chasmnexus.NexusOperationSuccessCount.Name()])
				require.Empty(t, snapshot[chasmnexus.NexusOperationCancelCount.Name()])
				require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()], 1)
				require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()], 1)
			},
		},
		{
			name:            "sync canceled",
			requestTimeout:  time.Hour,
			destinationDown: false,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, &nexus.OperationError{
					State:   nexus.OperationStateCanceled,
					Message: "operation canceled from handler",
					Cause: &nexus.FailureError{
						Failure: nexus.Failure{Message: "cause", Metadata: map[string]string{"encoding": "json/plain"}, Details: json.RawMessage("\"details\"")},
					},
				}
			},
			expectedMetricOutcome: "operation-unsuccessful:canceled",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_CANCELED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED, events[0].EventType)
				attrs := &historypb.NexusOperationCanceledEventAttributes{
					ScheduledEventId: 1,
					RequestId:        op.RequestId,
					Failure: &failurepb.Failure{
						Message: "nexus operation completed unsuccessfully",
						FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{
							NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{
								ScheduledEventId: 1,
								Endpoint:         "endpoint",
								Service:          "service",
								Operation:        "operation",
							},
						},
						Cause: &failurepb.Failure{
							Message: "operation canceled from handler",
							FailureInfo: &failurepb.Failure_CanceledFailureInfo{
								CanceledFailureInfo: &failurepb.CanceledFailureInfo{},
							},
							Cause: &failurepb.Failure{
								Message: "cause",
								FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
									ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
										Type: "NexusFailure",
										Details: &commonpb.Payloads{
											Payloads: []*commonpb.Payload{
												mustToPayload(t, nexus.Failure{
													Metadata: map[string]string{"encoding": "json/plain"},
													Details:  json.RawMessage("\"details\""),
												}),
											},
										},
									},
								},
							},
						},
					},
				}
				protorequire.ProtoEqual(t, attrs, events[0].GetNexusOperationCanceledEventAttributes())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// A synchronous OperationError(canceled) emits the cancel counter at the executor site.
				cancelCount := snapshot[chasmnexus.NexusOperationCancelCount.Name()]
				require.Len(t, cancelCount, 1)
				require.Equal(t, int64(1), cancelCount[0].Value)
				require.Equal(t, "namespace-name", cancelCount[0].Tags["namespace"])
				require.Equal(t, "endpoint", cancelCount[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", cancelCount[0].Tags["workflowType"])
				require.Empty(t, snapshot[chasmnexus.NexusOperationSuccessCount.Name()])
				require.Empty(t, snapshot[chasmnexus.NexusOperationFailedCount.Name()])
				require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()], 1)
				require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()], 1)
			},
		},
		{
			name:            "transient error",
			requestTimeout:  time.Hour,
			destinationDown: true,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "internal server error")
			},
			expectedMetricOutcome: "handler-error:INTERNAL",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.Equal(t, workflowNow, op.LastAttemptCompleteTime.AsTime(),
					"retry deadlines must be anchored to workflow logical time")
				require.Equal(t, string(nexus.HandlerErrorTypeInternal), op.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
				require.Equal(t, "internal server error", op.LastAttemptFailure.Message)
				require.Empty(t, events)
			},
		},
		{
			name:           "non-retryable handler error",
			requestTimeout: time.Hour,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "bad request")
			},
			expectedMetricOutcome: "handler-error:BAD_REQUEST",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationFailedEventAttributes().Failure.Cause
				require.Equal(t, string(nexus.HandlerErrorTypeBadRequest), failure.GetNexusHandlerFailureInfo().GetType())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, "handler_error", failedCount[0].Tags["reason"])
			},
		},
		{
			name:           "sync failed caused by handler error",
			requestTimeout: time.Hour,
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, &nexus.OperationError{
					State:   nexus.OperationStateFailed,
					Message: "operation failed from handler",
					Cause:   nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "not found"),
				}
			},
			expectedMetricOutcome: "operation-unsuccessful:failed",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// The handler reported the operation as failed; the handler error is only its cause.
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, "operation_error", failedCount[0].Tags["reason"])
			},
		},
		{
			name:           "transient service error wrapped by HTTP caller",
			requestTimeout: time.Hour,
			httpCallerErr: &url.Error{
				Op:  "Post",
				URL: "http://unavailable",
				Err: serviceerror.NewUnavailable("no frontend host to route request to"),
			},
			expectedMetricOutcome: "service-error:Unavailable",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.False(t, op.LastAttemptFailure.GetServerFailureInfo().GetNonRetryable())
				require.Contains(t, op.LastAttemptFailure.Message, "Unavailable")
				require.Empty(t, events)
			},
		},
		{
			name:           "redirect rejected by HTTP client",
			requestTimeout: time.Hour,
			httpCallerErr: &url.Error{
				Op:  "Post",
				URL: "http://169.254.169.254/latest/meta-data/",
				Err: commonnexus.ErrRedirectNotAllowed,
			},
			expectedMetricOutcome: "unknown-error",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationFailedEventAttributes().Failure.Cause
				require.Contains(t, failure.Message, commonnexus.ErrRedirectNotAllowed.Error())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, "caller_error", failedCount[0].Tags["reason"])
			},
		},
		{
			name:                  "invocation timeout by request timeout",
			requestTimeout:        2 * time.Millisecond,
			schedToCloseTimeout:   time.Hour,
			destinationDown:       true,
			expectedMetricOutcome: "request-timeout",
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				time.Sleep(time.Millisecond * 100) //nolint:forbidigo // Allow time.Sleep for timeout tests
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "op-token"}, nil
			},
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.NotNil(t, op.LastAttemptFailure.GetApplicationFailureInfo())
				require.Regexp(t, "request timed out", op.LastAttemptFailure.Message)
				require.Empty(t, events)
			},
		},
		{
			name:                  "invocation timeout by ScheduleToCloseTimeout",
			requestTimeout:        time.Hour,
			schedToCloseTimeout:   10 * time.Millisecond,
			destinationDown:       true,
			expectedMetricOutcome: "request-timeout",
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				opTimeout, err := time.ParseDuration(options.Header.Get(nexus.HeaderOperationTimeout))
				if err != nil || opTimeout > 10*time.Millisecond {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation timeout header: %s", options.Header.Get(nexus.HeaderOperationTimeout))
				}
				time.Sleep(time.Millisecond * 100) //nolint:forbidigo // Allow time.Sleep for timeout tests
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "op-token"}, nil
			},
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.NotNil(t, op.LastAttemptFailure.GetApplicationFailureInfo())
				require.Regexp(t, "request timed out", op.LastAttemptFailure.Message)
				require.Empty(t, events)
			},
		},
		{
			name:                  "invocation timeout by ScheduleToStartTimeout",
			requestTimeout:        time.Hour,
			schedToStartTimeout:   10 * time.Millisecond,
			destinationDown:       true,
			expectedMetricOutcome: "request-timeout",
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				if options.Header.Get(nexus.HeaderOperationTimeout) != "" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "operation timeout header should not be set, got: %s", options.Header.Get(nexus.HeaderOperationTimeout))
				}
				time.Sleep(time.Millisecond * 100) //nolint:forbidigo // Allow time.Sleep for timeout tests
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "op-token"}, nil
			},
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.NotNil(t, op.LastAttemptFailure.GetApplicationFailureInfo())
				require.Regexp(t, "request timed out", op.LastAttemptFailure.Message)
				require.Empty(t, events)
			},
		},
		{
			name:                  "operation timeout header set by StartToCloseTimeout",
			requestTimeout:        time.Hour,
			startToCloseTimeout:   1 * time.Minute,
			destinationDown:       false,
			expectedMetricOutcome: "pending",
			onStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				if options.Header.Get(nexus.HeaderOperationTimeout) != "60000ms" {
					return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation timeout header: %s", options.Header.Get(nexus.HeaderOperationTimeout))
				}
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "op-token"}, nil
			},
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_STARTED, op.State())
				require.Len(t, events, 1)
			},
		},
		{
			name:                  "ScheduleToCloseTimeout less than MinRequestTimeout",
			expectDeleted:         true,
			requestTimeout:        time.Hour,
			schedToCloseTimeout:   time.Microsecond,
			destinationDown:       false,
			expectedMetricOutcome: "operation-timeout",
			onStartOperation:      nil, // This should not be called if the operation has timed out.
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_TIMED_OUT, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationTimedOutEventAttributes().Failure.Cause
				require.NotNil(t, failure.GetTimeoutFailureInfo())
				require.Equal(t, "operation timed out", failure.Message)
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				recordings := snapshot[chasmnexus.NexusOperationTimeoutCount.Name()]
				require.Len(t, recordings, 1)
				require.Equal(t, int64(1), recordings[0].Value)
				require.Equal(t, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.String(), recordings[0].Tags["timeout_type"])
				scheduleToClose := snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()]
				require.Len(t, scheduleToClose, 1)
				require.Equal(t, time.Duration(0), scheduleToClose[0].Value)
			},
		},
		{
			name:                  "endpoint lookup consumes ScheduleToCloseTimeout",
			expectDeleted:         true,
			requestTimeout:        time.Hour,
			schedToCloseTimeout:   time.Second,
			endpointLookupDelay:   2 * time.Second,
			onStartOperation:      nil,
			expectedMetricOutcome: "operation-timeout",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_TIMED_OUT, op.State())
				require.Len(t, events, 1)
			},
		},
		{
			name:             "endpoint not found",
			endpointNotFound: true,
			requestTimeout:   time.Hour,
			destinationDown:  false,
			onStartOperation: nil, // This should not be called if the endpoint is not found.
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationFailedEventAttributes().Failure.Cause
				require.Equal(t, string(nexus.HandlerErrorTypeNotFound), failure.GetNexusHandlerFailureInfo().GetType())
				require.Equal(t, "endpoint not registered", failure.Message)
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, "handler_error", failedCount[0].Tags["reason"])
			},
		},
		{
			name:                 "endpoint not found on command processing",
			eventHasNoEndpointID: true,
			requestTimeout:       time.Hour,
			destinationDown:      false,
			onStartOperation:     nil, // This should not be called if the endpoint is not found.
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationFailedEventAttributes().Failure.Cause
				require.Equal(t, string(nexus.HandlerErrorTypeNotFound), failure.GetNexusHandlerFailureInfo().GetType())
				require.Equal(t, "endpoint not registered", failure.Message)
			},
		},
		{
			name:              "cancel before start",
			cancelBeforeStart: true,
			requestTimeout:    time.Hour,
			destinationDown:   false,
			onStartOperation: func(
				ctx context.Context,
				service, operation string,
				input *nexus.LazyValue,
				options nexus.StartOperationOptions,
			) (nexus.HandlerStartOperationResult[any], error) {
				nexus.AddHandlerLinks(ctx, handlerNexusLink)
				return &nexus.HandlerStartOperationResultAsync{
					OperationToken: "op-token",
				}, nil
			},
			expectedMetricOutcome: "pending",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_STARTED, op.State())
				require.Nil(t, op.LastAttemptFailure)
				require.Len(t, events, 1)
			},
		},
		{
			name:            "token to long",
			requestTimeout:  time.Hour,
			destinationDown: false,
			onStartOperation: func(
				ctx context.Context,
				service, operation string,
				input *nexus.LazyValue,
				options nexus.StartOperationOptions,
			) (nexus.HandlerStartOperationResult[any], error) {
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "12345678901"}, nil
			},
			expectedMetricOutcome: "invalid-operation-token",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				failure := events[0].GetNexusOperationFailedEventAttributes().Failure.Cause
				require.NotNil(t, failure.GetApplicationFailureInfo())
				require.Equal(t, "invalid operation token: length exceeds allowed limit (11/10)", failure.Message)
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, "caller_error", failedCount[0].Tags["reason"])
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			listenAddr := nexustest.AllocListenAddress()
			h := nexustest.Handler{}
			h.OnStartOperation = func(
				ctx context.Context,
				service, operation string,
				input *nexus.LazyValue,
				options nexus.StartOperationOptions,
			) (nexus.HandlerStartOperationResult[any], error) {
				if tc.checkStartOperationOptions != nil {
					tc.checkStartOperationOptions(t, options)
				}
				return tc.onStartOperation(ctx, service, operation, input, options)
			}
			nexustest.NewNexusServer(t, listenAddr, h)

			reg := newRegistry(t)
			event := mustNewScheduledEvent(workflowNow, &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(tc.schedToCloseTimeout),
				ScheduleToStartTimeout: durationpb.New(tc.schedToStartTimeout),
				StartToCloseTimeout:    durationpb.New(tc.startToCloseTimeout),
			})
			if tc.eventHasNoEndpointID {
				event.GetNexusOperationScheduledEventAttributes().EndpointId = ""
			}
			if tc.header != nil {
				event.GetNexusOperationScheduledEventAttributes().NexusHeader = tc.header
			}
			backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
			backend.WorkflowTimeFn = func() time.Time { return workflowNow }
			node := newOperationNode(t, backend, backend.Events[0])
			wallNow := workflowNow.Add(-time.Hour)
			env := fakeEnv{node: node, nowFn: func() time.Time { return wallNow }}
			if tc.cancelBeforeStart {
				op, err := hsm.MachineData[nexusoperations.Operation](node)
				require.NoError(t, err)
				_, err = op.Cancel(node, time.Now(), 0)
				require.NoError(t, err)
				c, err := op.Cancelation(node)
				require.NoError(t, err)
				require.NotNil(t, c)
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_UNSPECIFIED, c.State())
			}
			namespaceRegistry := namespace.NewMockRegistry(ctrl)
			namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
				namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil)

			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			defer captureHandler.StopCapture(capture)

			metricsHandler := metrics.NewMockHandler(ctrl)
			// Outbound-request metrics are asserted on the mock below; caller-side operation metrics
			// are emitted via a tagged handler, so route those to a capture handler the cases assert.
			metricsHandler.EXPECT().WithTags(gomock.Any()).DoAndReturn(func(tags ...metrics.Tag) metrics.Handler {
				return captureHandler.WithTags(tags...)
			}).AnyTimes()
			if tc.expectedMetricOutcome != "" {
				counter := metrics.NewMockCounterIface(ctrl)
				timer := metrics.NewMockTimerIface(ctrl)
				metricsHandler.EXPECT().Counter(chasmnexus.OutboundRequestCounter.Name()).Return(counter)
				counter.EXPECT().Record(int64(1),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag("endpoint"),
					metrics.NexusMethodTag("StartOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
				metricsHandler.EXPECT().Timer(chasmnexus.OutboundRequestLatency.Name()).Return(timer)
				timer.EXPECT().Record(gomock.Any(),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag("endpoint"),
					metrics.NexusMethodTag("StartOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
			}

			endpointReg := nexustest.FakeEndpointRegistry{
				OnGetByID: func(ctx context.Context, endpointID string) (*persistencespb.NexusEndpointEntry, error) {
					require.Equal(t, "endpoint-id", endpointID)
					wallNow = wallNow.Add(tc.endpointLookupDelay)
					if tc.endpointNotFound {
						return nil, serviceerror.NewNotFound("endpoint not found")
					}
					return endpointEntry, nil
				},
				OnGetByName: func(ctx context.Context, namespaceID namespace.ID, endpointName string) (*persistencespb.NexusEndpointEntry, error) {
					require.Equal(t, "endpoint", endpointName)
					require.Equal(t, "ns-id", namespaceID.String())
					wallNow = wallNow.Add(tc.endpointLookupDelay)
					if tc.endpointNotFound {
						return nil, serviceerror.NewNotFound("endpoint not found")
					}
					return endpointEntry, nil
				},
			}
			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				Config: &nexusoperations.Config{
					RequestTimeout:                  dynamicconfig.GetDurationPropertyFnFilteredByDestination(tc.requestTimeout),
					MaxOperationTokenLength:         dynamicconfig.GetIntPropertyFnFilteredByNamespace(10),
					MinRequestTimeout:               dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
					PayloadSizeLimit:                dynamicconfig.GetIntPropertyFnFilteredByNamespace(2 * 1024 * 1024),
					CallbackURLTemplate:             dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
					UseNewFailureWireFormat:         dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
					EnableNexusEndpointNameFallback: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
					EnablePrincipalPropagation:      dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
					RetryPolicy: func() backoff.RetryPolicy {
						return backoff.NewExponentialRetryPolicy(time.Second)
					},
					EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
				},
				CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
				NamespaceRegistry:      namespaceRegistry,
				MetricsHandler:         metricsHandler,
				Logger:                 log.NewNoopLogger(),
				EndpointRegistry:       endpointReg,
				ClientProvider: func(ctx context.Context, namespaceID string, entry *persistencespb.NexusEndpointEntry, service string) (*nexusrpc.HTTPClient, error) {
					options := nexusrpc.HTTPClientOptions{
						BaseURL:    "http://" + listenAddr,
						Service:    service,
						Serializer: commonnexus.PayloadSerializer,
					}
					if tc.httpCallerErr != nil {
						options.HTTPCaller = func(*http.Request) (*http.Response, error) {
							return nil, tc.httpCallerErr
						}
					}
					return nexusrpc.NewHTTPClient(options)
				},
			}))

			err := reg.ExecuteImmediateTask(
				context.Background(),
				env,
				hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				},
				nexusoperations.InvocationTask{EndpointName: "endpoint-id"},
			)
			if tc.destinationDown {
				var destinationDownErr *queueserrors.DestinationDownError
				require.ErrorAs(t, err, &destinationDownErr)
			} else {
				require.NoError(t, err)
			}
			op, err := hsm.MachineData[nexusoperations.Operation](node)
			require.NoError(t, err)
			tc.checkOutcome(t, op, backend.Events[1:]) // Ignore the original scheduled event.
			if tc.expectDeleted {
				_, err = node.Parent.Child([]hsm.Key{node.Key})
				require.ErrorIs(t, err, hsm.ErrStateMachineNotFound)
			}
			if tc.checkCallerMetrics != nil {
				tc.checkCallerMetrics(t, capture.Snapshot())
			}
			if tc.cancelBeforeStart {
				c, err := op.Cancelation(node)
				require.NoError(t, err)
				require.NotNil(t, c)
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED, c.State())
			}
		})
	}
}

func TestProcessBackoffTask(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	env := fakeEnv{node: node}

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{MetricsHandler: metrics.NoopMetricsHandler, Config: &nexusoperations.Config{}}))
	err := hsm.MachineTransition(node, func(op nexusoperations.Operation) (hsm.TransitionOutput, error) {
		return nexusoperations.TransitionAttemptFailed.Apply(op, nexusoperations.EventAttemptFailed{
			Node:        node,
			Time:        time.Now(),
			Failure:     &failurepb.Failure{Message: "test"},
			RetryPolicy: backoff.NewExponentialRetryPolicy(time.Second),
		})
	})
	require.NoError(t, err)

	err = reg.ExecuteTimerTask(
		env,
		node,
		nexusoperations.BackoffTask{},
	)
	require.NoError(t, err)
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SCHEDULED, op.State())
	require.Empty(t, backend.Events)
}

func TestProcessTimeoutTask(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	env := fakeEnv{node: node}

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{MetricsHandler: metrics.NoopMetricsHandler, Config: &nexusoperations.Config{}}))

	err := reg.ExecuteTimerTask(
		env,
		node,
		nexusoperations.ScheduleToCloseTimeoutTask{},
	)
	require.NoError(t, err)
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_TIMED_OUT, op.State())
	_, err = node.Parent.Child([]hsm.Key{node.Key})
	require.ErrorIs(t, err, hsm.ErrStateMachineNotFound)
	require.Len(t, backend.Events, 1)
	require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, backend.Events[0].EventType)
	protorequire.ProtoEqual(t, &historypb.NexusOperationTimedOutEventAttributes{
		ScheduledEventId: 1,
		RequestId:        op.RequestId,
		Failure: &failurepb.Failure{
			Message: "nexus operation completed unsuccessfully",
			FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{
				NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{
					ScheduledEventId: 1,
					Endpoint:         "endpoint",
					Service:          "service",
					Operation:        "operation",
				},
			},
			Cause: &failurepb.Failure{
				Message: "operation timed out",
				FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
					TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
						TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
					},
				},
			},
		},
	}, backend.Events[0].GetNexusOperationTimedOutEventAttributes())
}

func TestProcessTimeoutTaskDoesNotEmitMetricWhenDeletionFails(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), nil))
	// A parent without the operation makes deletion fail after the timeout transition.
	node.Parent = newRoot(t, backend)
	captureHandler := metricstest.NewCaptureHandler()
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)
	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
		LinkValidator:  test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
		MetricsHandler: captureHandler,
		Config:         &nexusoperations.Config{},
	}))

	err := reg.ExecuteTimerTask(fakeEnv{node: node}, node, nexusoperations.ScheduleToCloseTimeoutTask{})
	require.ErrorIs(t, err, hsm.ErrStateMachineNotFound)
	require.Empty(t, capture.Snapshot()[chasmnexus.NexusOperationTimeoutCount.Name()])
}

func TestProcessTimeoutTask_EmitsCallerMetrics(t *testing.T) {
	workflowNow := time.Date(2027, time.January, 1, 12, 0, 0, 0, time.UTC)
	scheduledTime := workflowNow.Add(-time.Minute)
	startedTime := workflowNow.Add(-30 * time.Second)
	wallNow := workflowNow.Add(-time.Hour)

	testCases := []struct {
		name             string
		started          bool // transition the operation to STARTED before timing out
		includeServiceOp bool // opt into the optional service/operation tags
		timerTask        hsm.Task
		wantTimeoutType  enumspb.TimeoutType
	}{
		{
			name:            "schedule-to-close before start",
			timerTask:       nexusoperations.ScheduleToCloseTimeoutTask{},
			wantTimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		},
		{
			name:             "schedule-to-close before start with service and operation tags",
			includeServiceOp: true,
			timerTask:        nexusoperations.ScheduleToCloseTimeoutTask{},
			wantTimeoutType:  enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		},
		{
			name:            "start-to-close after start",
			started:         true,
			timerTask:       nexusoperations.StartToCloseTimeoutTask{},
			wantTimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := newRegistry(t)
			backend := &hsmtest.NodeBackend{WorkflowTimeFn: func() time.Time { return workflowNow }}
			node := newOperationNode(t, backend, mustNewScheduledEvent(scheduledTime, &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(time.Hour),
			}))
			env := fakeEnv{node: node, nowFn: func() time.Time { return wallNow }}

			if tc.started {
				require.NoError(t, hsm.MachineTransition(node, func(op nexusoperations.Operation) (hsm.TransitionOutput, error) {
					return nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
						Node:       node,
						Time:       startedTime,
						Attributes: &historypb.NexusOperationStartedEventAttributes{OperationToken: "token"},
					})
				}))
			}

			config := &nexusoperations.Config{}
			if tc.includeServiceOp {
				config.MetricTagConfig = func() chasmnexus.NexusMetricTagConfig {
					return chasmnexus.NexusMetricTagConfig{IncludeServiceTag: true, IncludeOperationTag: true}
				}
			}

			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			defer captureHandler.StopCapture(capture)

			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator:  test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				MetricsHandler: captureHandler,
				Config:         config,
			}))

			require.NoError(t, reg.ExecuteTimerTask(env, node, tc.timerTask))

			snapshot := capture.Snapshot()

			// Exactly one timeout counter, value 1, with the full expected tag set.
			timeoutCount := snapshot[chasmnexus.NexusOperationTimeoutCount.Name()]
			require.Len(t, timeoutCount, 1)
			require.Equal(t, int64(1), timeoutCount[0].Value)
			require.Equal(t, "namespace-name", timeoutCount[0].Tags["namespace"])
			require.Equal(t, "endpoint", timeoutCount[0].Tags["nexus_endpoint"])
			require.Equal(t, "workflow-type", timeoutCount[0].Tags["workflowType"])
			require.Equal(t, tc.wantTimeoutType.String(), timeoutCount[0].Tags["timeout_type"])

			// schedule-to-close is always recorded once; the second latency depends on whether the
			// operation had started: start-to-close when started, schedule-to-start otherwise.
			scheduleToClose := snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()]
			require.Len(t, scheduleToClose, 1)
			require.Equal(t, time.Minute, scheduleToClose[0].Value)
			if tc.started {
				startToClose := snapshot[chasmnexus.NexusOperationStartToCloseLatency.Name()]
				require.Len(t, startToClose, 1)
				require.Equal(t, 30*time.Second, startToClose[0].Value)
				require.Empty(t, snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()])
			} else {
				scheduleToStart := snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()]
				require.Len(t, scheduleToStart, 1)
				require.Equal(t, time.Minute, scheduleToStart[0].Value)
				require.Empty(t, snapshot[chasmnexus.NexusOperationStartToCloseLatency.Name()])
			}

			// The optional service/operation tags are emitted on both the counter and the latency
			// (they share the enriched handler) only when the tag config opts in.
			if tc.includeServiceOp {
				require.Equal(t, "service", timeoutCount[0].Tags["nexus_service"])
				require.Equal(t, "operation", timeoutCount[0].Tags["nexus_operation"])
				require.Equal(t, "service", scheduleToClose[0].Tags["nexus_service"])
				require.Equal(t, "operation", scheduleToClose[0].Tags["nexus_operation"])
			} else {
				require.NotContains(t, timeoutCount[0].Tags, "nexus_service")
				require.NotContains(t, timeoutCount[0].Tags, "nexus_operation")
				require.NotContains(t, scheduleToClose[0].Tags, "nexus_service")
				require.NotContains(t, scheduleToClose[0].Tags, "nexus_operation")
			}
		})
	}
}

func TestProcessScheduleToStartTimeoutTask(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	env := fakeEnv{node: node}

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{MetricsHandler: metrics.NoopMetricsHandler, Config: &nexusoperations.Config{}}))

	err := reg.ExecuteTimerTask(
		env,
		node,
		nexusoperations.ScheduleToStartTimeoutTask{},
	)
	require.NoError(t, err)
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_TIMED_OUT, op.State())
	_, err = node.Parent.Child([]hsm.Key{node.Key})
	require.ErrorIs(t, err, hsm.ErrStateMachineNotFound)
	require.Len(t, backend.Events, 1)
	require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, backend.Events[0].EventType)
	protorequire.ProtoEqual(t, &historypb.NexusOperationTimedOutEventAttributes{
		ScheduledEventId: 1,
		RequestId:        op.RequestId,
		Failure: &failurepb.Failure{
			Message: "nexus operation completed unsuccessfully",
			FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{
				NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{
					ScheduledEventId: 1,
					Endpoint:         "endpoint",
					Service:          "service",
					Operation:        "operation",
				},
			},
			Cause: &failurepb.Failure{
				Message: "operation timed out",
				FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
					TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
						TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
					},
				},
			},
		},
	}, backend.Events[0].GetNexusOperationTimedOutEventAttributes())
}

func TestProcessStartToCloseTimeoutTask(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	env := fakeEnv{node: node}

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{MetricsHandler: metrics.NoopMetricsHandler, Config: &nexusoperations.Config{}}))

	// Transition to STARTED state first
	err := hsm.MachineTransition(node, func(op nexusoperations.Operation) (hsm.TransitionOutput, error) {
		return nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
			Node: node,
			Time: time.Now(),
			Attributes: &historypb.NexusOperationStartedEventAttributes{
				OperationToken: "test-token",
			},
		})
	})
	require.NoError(t, err)

	// Now execute the start-to-close timeout
	err = reg.ExecuteTimerTask(
		env,
		node,
		nexusoperations.StartToCloseTimeoutTask{},
	)
	require.NoError(t, err)
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_TIMED_OUT, op.State())
	_, err = node.Parent.Child([]hsm.Key{node.Key})
	require.ErrorIs(t, err, hsm.ErrStateMachineNotFound)
	// Should have TIMED_OUT event (STARTED event is not added by the transition)
	require.Len(t, backend.Events, 1)
	require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, backend.Events[0].EventType)
	// Verify timeout type and message
	timedOutAttrs := backend.Events[0].GetNexusOperationTimedOutEventAttributes()
	require.Equal(t, int64(1), timedOutAttrs.ScheduledEventId)
	require.Equal(t, op.RequestId, timedOutAttrs.RequestId)
	require.NotNil(t, timedOutAttrs.Failure)
	require.Equal(t, "nexus operation completed unsuccessfully", timedOutAttrs.Failure.Message)
	require.NotNil(t, timedOutAttrs.Failure.Cause)
	require.Equal(t, "operation timed out", timedOutAttrs.Failure.Cause.Message)
	require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timedOutAttrs.Failure.Cause.GetTimeoutFailureInfo().TimeoutType)
	// Verify operation token is present in failure info
	nexusFailureInfo := timedOutAttrs.Failure.GetNexusOperationExecutionFailureInfo()
	require.NotNil(t, nexusFailureInfo)
	require.Equal(t, "test-token", nexusFailureInfo.OperationToken)
}

func TestProcessCancelationTask(t *testing.T) {
	workflowNow := time.Date(2027, time.January, 1, 13, 0, 0, 0, time.UTC)
	cases := []struct {
		name                        string
		endpointNotFound            bool
		onCancelOperation           func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error
		expectedMetricOutcome       string
		checkOutcome                func(t *testing.T, op nexusoperations.Cancelation)
		requestTimeout              time.Duration
		schedToCloseTimeout         time.Duration
		startToCloseTimeout         time.Duration
		destinationDown             bool
		header                      map[string]string
		disableNewFailureWireFormat bool
		endpointLookupDelay         time.Duration
	}{
		{
			name:            "failure",
			requestTimeout:  time.Hour,
			destinationDown: false,
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				// Check non retryable internal error.
				return &nexus.HandlerError{
					Type:          nexus.HandlerErrorTypeInternal,
					Message:       "operation not found",
					RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
				}
			},
			expectedMetricOutcome: "handler-error:INTERNAL",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
				require.Equal(t, string(nexus.HandlerErrorTypeInternal), c.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
				require.Equal(t, "operation not found", c.LastAttemptFailure.Message)
			},
		},
		{
			name:            "success",
			requestTimeout:  time.Hour,
			destinationDown: false,
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				return nil
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, c.State())
				require.Nil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
			},
		},
		{
			name:            "success with temporal failure capability and user headers",
			requestTimeout:  time.Hour,
			destinationDown: false,
			header:          map[string]string{"key": "value"},
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				if options.Header["key"] != "value" {
					return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, `"key" header is not equal to "value"`)
				}
				if options.Header.Get(nexusrpc.HeaderTemporalNexusFailureSupport) != "true" {
					return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "temporal failure capability is not enabled")
				}
				return nil
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, c.State())
				require.Nil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
			},
		},
		{
			name:                        "success without temporal failure capability",
			requestTimeout:              time.Hour,
			header:                      map[string]string{"key": "value"},
			disableNewFailureWireFormat: true,
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				if options.Header["key"] != "value" {
					return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, `"key" header is not equal to "value"`)
				}
				if options.Header.Get(nexusrpc.HeaderTemporalNexusFailureSupport) != "" {
					return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "temporal failure capability is enabled")
				}
				return nil
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, c.State())
				require.Nil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
			},
		},
		{
			name:            "transient error",
			requestTimeout:  time.Hour,
			destinationDown: true,
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "internal server error")
			},
			expectedMetricOutcome: "handler-error:INTERNAL",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, c.State())
				require.Equal(t, workflowNow, c.LastAttemptCompleteTime.AsTime(),
					"cancellation retry deadlines must be anchored to workflow logical time")
				require.NotNil(t, c.LastAttemptFailure.GetNexusHandlerFailureInfo())
				require.Equal(t, "internal server error", c.LastAttemptFailure.Message)
			},
		},
		{
			name:            "invocation timeout",
			requestTimeout:  10 * time.Millisecond,
			destinationDown: true,
			onCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				time.Sleep(time.Millisecond * 100) //nolint:forbidigo // Allow time.Sleep for timeout tests
				return nil
			},
			expectedMetricOutcome: "request-timeout",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, c.State())
				require.NotNil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
				require.Regexp(t, "Post \"http://localhost:\\d+/service/operation/cancel\": context deadline exceeded", c.LastAttemptFailure.Message)
			},
		},
		{
			name:                  "operation timeout by ScheduleToCloseTimeout",
			requestTimeout:        time.Hour,
			schedToCloseTimeout:   time.Microsecond,
			destinationDown:       false,
			onCancelOperation:     nil, // This should not be called if the operation has timed out.
			expectedMetricOutcome: "operation-timeout",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
				require.NotNil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
				require.Contains(t, "not enough time to execute another request before ScheduleToClose timeout", c.LastAttemptFailure.Message)
			},
		},
		{
			name:                  "operation timeout by StartToCloseTimeout",
			requestTimeout:        time.Hour,
			startToCloseTimeout:   time.Microsecond,
			destinationDown:       false,
			onCancelOperation:     nil, // This should not be called if the operation has timed out.
			expectedMetricOutcome: "operation-timeout",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
				require.NotNil(t, c.LastAttemptFailure.GetApplicationFailureInfo())
				require.Contains(t, "not enough time to execute another request before StartToClose timeout", c.LastAttemptFailure.Message)
			},
		},
		{
			name:                  "endpoint lookup consumes StartToCloseTimeout",
			requestTimeout:        time.Hour,
			startToCloseTimeout:   2 * time.Second,
			endpointLookupDelay:   2 * time.Second,
			onCancelOperation:     nil,
			expectedMetricOutcome: "operation-timeout",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
				require.Contains(t, c.LastAttemptFailure.Message, "not enough time to execute another request before StartToClose timeout")
			},
		},
		{
			name:              "endpoint not found",
			endpointNotFound:  true,
			requestTimeout:    time.Hour,
			destinationDown:   false,
			onCancelOperation: nil, // This should not be called if the endpoint is not found.
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
				require.Equal(t, string(nexus.HandlerErrorTypeNotFound), c.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
				require.Equal(t, "endpoint not registered", c.LastAttemptFailure.Message)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			listenAddr := nexustest.AllocListenAddress()
			h := nexustest.Handler{}
			h.OnCancelOperation = tc.onCancelOperation
			nexustest.NewNexusServer(t, listenAddr, h)

			reg := newRegistry(t)
			event := mustNewScheduledEvent(workflowNow.Add(-time.Second), &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(tc.schedToCloseTimeout),
				StartToCloseTimeout:    durationpb.New(tc.startToCloseTimeout),
			})
			if tc.header != nil {
				event.GetNexusOperationScheduledEventAttributes().NexusHeader = tc.header
			}
			backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
			backend.WorkflowTimeFn = func() time.Time { return workflowNow }
			node := newOperationNode(t, backend, backend.Events[0])
			op, err := hsm.MachineData[nexusoperations.Operation](node)
			require.NoError(t, err)
			_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
				Time: workflowNow.Add(-time.Second),
				Attributes: &historypb.NexusOperationStartedEventAttributes{
					OperationToken: "op-token",
				},
				Node: node,
			})
			require.NoError(t, err)
			_, err = op.Cancel(node, workflowNow, 0)
			require.NoError(t, err)
			node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
			require.NoError(t, err)

			wallNow := workflowNow.Add(-time.Hour)
			env := fakeEnv{node: node, nowFn: func() time.Time { return wallNow }}
			namespaceRegistry := namespace.NewMockRegistry(ctrl)
			namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
				namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil)

			metricsHandler := metrics.NewMockHandler(ctrl)
			if tc.expectedMetricOutcome != "" {
				counter := metrics.NewMockCounterIface(ctrl)
				timer := metrics.NewMockTimerIface(ctrl)
				metricsHandler.EXPECT().Counter(chasmnexus.OutboundRequestCounter.Name()).Return(counter)
				counter.EXPECT().Record(int64(1),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag("endpoint"),
					metrics.NexusMethodTag("CancelOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
				metricsHandler.EXPECT().Timer(chasmnexus.OutboundRequestLatency.Name()).Return(timer)
				timer.EXPECT().Record(gomock.Any(),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag("endpoint"),
					metrics.NexusMethodTag("CancelOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
			}
			endpointReg := nexustest.FakeEndpointRegistry{
				OnGetByID: func(ctx context.Context, endpointID string) (*persistencespb.NexusEndpointEntry, error) {
					require.Equal(t, "endpoint-id", endpointID)
					wallNow = wallNow.Add(tc.endpointLookupDelay)
					if tc.endpointNotFound {
						return nil, serviceerror.NewNotFound("endpoint not found")
					}
					return endpointEntry, nil
				},
				OnGetByName: func(ctx context.Context, namespaceID namespace.ID, endpointName string) (*persistencespb.NexusEndpointEntry, error) {
					require.Equal(t, "endpoint", endpointName)
					require.Equal(t, "ns-id", namespaceID.String())
					wallNow = wallNow.Add(tc.endpointLookupDelay)
					if tc.endpointNotFound {
						return nil, serviceerror.NewNotFound("endpoint not found")
					}
					return endpointEntry, nil
				},
			}

			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				Config: &nexusoperations.Config{
					RequestTimeout:                      dynamicconfig.GetDurationPropertyFnFilteredByDestination(tc.requestTimeout),
					MinRequestTimeout:                   dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
					RecordCancelRequestCompletionEvents: dynamicconfig.GetBoolPropertyFn(true),
					UseNewFailureWireFormat:             dynamicconfig.GetBoolPropertyFnFilteredByNamespace(!tc.disableNewFailureWireFormat),
					EnableNexusEndpointNameFallback:     dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
					EnablePrincipalPropagation:          dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
					RetryPolicy: func() backoff.RetryPolicy {
						return backoff.NewExponentialRetryPolicy(time.Second)
					},
					EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
				},
				NamespaceRegistry: namespaceRegistry,
				MetricsHandler:    metricsHandler,
				Logger:            log.NewNoopLogger(),
				EndpointRegistry:  endpointReg,
				ClientProvider: func(ctx context.Context, namespaceID string, entry *persistencespb.NexusEndpointEntry, service string) (*nexusrpc.HTTPClient, error) {
					return nexusrpc.NewHTTPClient(nexusrpc.HTTPClientOptions{
						BaseURL:    "http://" + listenAddr,
						Service:    service,
						Serializer: commonnexus.PayloadSerializer,
					})
				},
			}))

			err = reg.ExecuteImmediateTask(
				context.Background(),
				env,
				hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				},
				nexusoperations.CancelationTask{EndpointName: "endpoint-id"},
			)
			if tc.destinationDown {
				var destinationDownErr *queueserrors.DestinationDownError
				require.ErrorAs(t, err, &destinationDownErr)
			} else {
				require.NoError(t, err)
			}
			cancelation, err := hsm.MachineData[nexusoperations.Cancelation](node)
			require.NoError(t, err)
			tc.checkOutcome(t, cancelation)
			require.Equal(t, workflowNow, cancelation.LastAttemptCompleteTime.AsTime(),
				"cancellation attempt timestamps must be anchored to workflow logical time")
		})
	}
}

func TestProcessCancelationTask_OperationCompleted(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)

	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
		Time: time.Now(),
		Attributes: &historypb.NexusOperationStartedEventAttributes{
			OperationToken: "op-token",
		},
		Node: node,
	})
	require.NoError(t, err)
	_, err = op.Cancel(node, time.Now(), 0)
	require.NoError(t, err)
	_, err = nexusoperations.TransitionSucceeded.Apply(op, nexusoperations.EventSucceeded{
		Node: node,
	})
	require.NoError(t, err)
	node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
	require.NoError(t, err)

	env := fakeEnv{node: node}
	namespaceRegistry := namespace.NewMockRegistry(ctrl)
	namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
		namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil)

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
		LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
		Config: &nexusoperations.Config{
			RequestTimeout:                  dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
			UseNewFailureWireFormat:         dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			EnableNexusEndpointNameFallback: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			EnablePrincipalPropagation:      dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			RetryPolicy: func() backoff.RetryPolicy {
				return backoff.NewExponentialRetryPolicy(time.Second)
			},
		},
		NamespaceRegistry: namespaceRegistry,
		EndpointRegistry: nexustest.FakeEndpointRegistry{
			OnGetByID: func(ctx context.Context, endpointID string) (*persistencespb.NexusEndpointEntry, error) {
				return endpointEntry, nil
			},
		},
		ClientProvider: func(ctx context.Context, namespaceID string, entry *persistencespb.NexusEndpointEntry, service string) (*nexusrpc.HTTPClient, error) {
			return nil, serviceerror.NewInternal("shouldn't get here")
		},
	}))

	err = reg.ExecuteImmediateTask(
		context.Background(),
		env,
		hsm.Ref{
			WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
			StateMachineRef: &persistencespb.StateMachineRef{},
		},
		nexusoperations.CancelationTask{EndpointName: "endpoint-name"},
	)
	require.ErrorIs(t, err, consts.ErrStaleReference)
}

func TestProcessCancelationTask_SystemEndpoint(t *testing.T) {
	cases := []struct {
		name                  string
		setupHistoryClient    func(*testing.T, *gomock.Controller) resource.HistoryClient
		setupChasmRegistry    func(*testing.T) *chasm.Registry
		expectedMetricOutcome string
		checkOutcome          func(t *testing.T, c nexusoperations.Cancelation)
	}{
		{
			name: "success",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().CancelNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					&historyservice.CancelNexusOperationResponse{}, nil,
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				// The input is processed only to route the cancellation, and the processor is told so.
				serviceProcessor := chasm.NewNexusServiceProcessor("service")
				serviceProcessor.MustRegisterOperation("operation", chasm.NewRegisterableNexusOperationProcessor(&testOperationProcessor{
					result: &chasm.NexusOperationProcessorResult{RoutingKey: mockNexusOperationRoutingKey{shardID: 1}},
					checkContext: func(ctx chasm.NexusOperationProcessorContext) error {
						if !ctx.ForCancellation {
							return errors.New("input not processed for a cancellation")
						}
						return nil
					},
				}))
				endpointProcessor := chasm.NewNexusEndpointProcessor()
				endpointProcessor.MustRegisterServiceProcessor(serviceProcessor)
				return &chasm.Registry{NexusEndpointProcessor: endpointProcessor}
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, c.State())
				require.Nil(t, c.LastAttemptFailure)
			},
		},
		{
			name: "history service error - retryable",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().CancelNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					nil, serviceerror.NewUnavailable("service unavailable"),
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				)
				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "service-error:Unavailable",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, c.State())
				require.NotNil(t, c.LastAttemptFailure.GetServerFailureInfo())
				require.Contains(t, c.LastAttemptFailure.Message, "Unavailable")
			},
		},
		{
			name: "history service error - InvalidArgument (treated as retryable)",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().CancelNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					nil, serviceerror.NewInvalidArgument("invalid argument"),
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				)
				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "service-error:InvalidArgument",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				// Note: Service errors in cancelation path are always treated as retryable
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, c.State())
				require.NotNil(t, c.LastAttemptFailure.GetServerFailureInfo())
				require.Contains(t, c.LastAttemptFailure.Message, "InvalidArgument")
			},
		},
		{
			name: "chasm processor error",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				// Should not be called if processor fails
				return historyservicemock.NewMockHistoryServiceClient(ctrl)
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					nil,
					errors.New("processor failed"),
				)
				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "operation-processor-failed",
			checkOutcome: func(t *testing.T, c nexusoperations.Cancelation) {
				require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, c.State())
				require.Contains(t, c.LastAttemptFailure.Message, "processor failed")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)

			reg := newRegistry(t)
			event := mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(time.Hour),
			})
			event.GetNexusOperationScheduledEventAttributes().Input = mustToPayload(t, testOperationProcessorInput{"test"})
			// Set endpoint to SystemEndpoint
			event.GetNexusOperationScheduledEventAttributes().Endpoint = commonnexus.SystemEndpoint
			backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
			node := newOperationNode(t, backend, backend.Events[0])

			// Transition to STARTED state
			op, err := hsm.MachineData[nexusoperations.Operation](node)
			require.NoError(t, err)
			_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
				Time: time.Now(),
				Attributes: &historypb.NexusOperationStartedEventAttributes{
					OperationToken: "system-op-token",
				},
				Node: node,
			})
			require.NoError(t, err)

			// Cancel the operation
			_, err = op.Cancel(node, time.Now(), 0)
			require.NoError(t, err)
			node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
			require.NoError(t, err)

			env := fakeEnv{node: node}
			namespaceRegistry := namespace.NewMockRegistry(ctrl)
			namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
				namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil)

			metricsHandler := metrics.NewMockHandler(ctrl)
			if tc.expectedMetricOutcome != "" {
				counter := metrics.NewMockCounterIface(ctrl)
				timer := metrics.NewMockTimerIface(ctrl)
				metricsHandler.EXPECT().Counter(chasmnexus.OutboundRequestCounter.Name()).Return(counter)
				counter.EXPECT().Record(int64(1),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag(commonnexus.SystemEndpoint),
					metrics.NexusMethodTag("CancelOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
				metricsHandler.EXPECT().Timer(chasmnexus.OutboundRequestLatency.Name()).Return(timer)
				timer.EXPECT().Record(gomock.Any(),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag(commonnexus.SystemEndpoint),
					metrics.NexusMethodTag("CancelOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
			}

			historyClient := tc.setupHistoryClient(t, ctrl)
			chasmRegistry := tc.setupChasmRegistry(t)

			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				Config: &nexusoperations.Config{
					RequestTimeout:                      dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
					MinRequestTimeout:                   dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
					RecordCancelRequestCompletionEvents: dynamicconfig.GetBoolPropertyFn(true),
					EnablePrincipalPropagation:          dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
					NumHistoryShards:                    4,
					RetryPolicy: func() backoff.RetryPolicy {
						return backoff.NewExponentialRetryPolicy(time.Second)
					},
					EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
				},
				NamespaceRegistry: namespaceRegistry,
				MetricsHandler:    metricsHandler,
				Logger:            log.NewNoopLogger(),
				HistoryClient:     historyClient,
				ChasmRegistry:     chasmRegistry,
				// No EndpointRegistry or ClientProvider needed for system endpoint
			}))

			err = reg.ExecuteImmediateTask(
				context.Background(),
				env,
				hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				},
				nexusoperations.CancelationTask{EndpointName: commonnexus.SystemEndpoint},
			)
			var destinationDownErr *queueserrors.DestinationDownError
			require.NotErrorAs(t, err, &destinationDownErr)
			cancelation, err := hsm.MachineData[nexusoperations.Cancelation](node)
			require.NoError(t, err)
			tc.checkOutcome(t, cancelation)
		})
	}
}

func TestProcessCancelationBackoffTask(t *testing.T) {
	reg := newRegistry(t)
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
	}))
	op, err := hsm.MachineData[nexusoperations.Operation](node)
	require.NoError(t, err)
	_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
		Time: time.Now(),
		Attributes: &historypb.NexusOperationStartedEventAttributes{
			OperationToken: "op-token",
		},
		Node: node,
	})
	require.NoError(t, err)
	_, err = op.Cancel(node, time.Now(), 0)
	require.NoError(t, err)

	node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
	require.NoError(t, err)

	err = hsm.MachineTransition(node, func(c nexusoperations.Cancelation) (hsm.TransitionOutput, error) {
		return nexusoperations.TransitionCancelationAttemptFailed.Apply(c, nexusoperations.EventCancelationAttemptFailed{
			Time:        time.Now(),
			Failure:     &failurepb.Failure{Message: "test attempt failed"},
			Node:        node,
			RetryPolicy: backoff.NewExponentialRetryPolicy(time.Second),
		})
	})
	require.NoError(t, err)

	env := fakeEnv{node: node}

	require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{MetricsHandler: metrics.NoopMetricsHandler, Config: &nexusoperations.Config{}}))

	err = reg.ExecuteTimerTask(
		env,
		node,
		nexusoperations.CancelationBackoffTask{},
	)
	require.NoError(t, err)
	c, err := hsm.MachineData[nexusoperations.Cancelation](node)
	require.NoError(t, err)
	require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED, c.State())
	require.Empty(t, backend.Events)
}

// mockNexusOperationRoutingKey is a simple mock implementation of the routing key interface
type mockNexusOperationRoutingKey struct {
	shardID int32
}

func (m mockNexusOperationRoutingKey) ShardID(numShards int32) int32 {
	return m.shardID
}

type testOperationProcessorInput struct {
	Value string
}

// testOperationProcessor is a simple operation processor for testing
type testOperationProcessor struct {
	result *chasm.NexusOperationProcessorResult
	err    error
	// checkContext, if set, checks the context the processor is called with.
	checkContext func(chasm.NexusOperationProcessorContext) error
}

func (t *testOperationProcessor) ProcessInput(ctx chasm.NexusOperationProcessorContext, input *testOperationProcessorInput) (*chasm.NexusOperationProcessorResult, error) {
	if t.checkContext != nil {
		if err := t.checkContext(ctx); err != nil {
			return nil, err
		}
	}
	// Mutate the input to verify that the mutated input is passed to the history service.
	input.Value = "processed:" + input.Value
	return t.result, t.err
}

// createTestNexusEndpointProcessor creates a NexusEndpointProcessor with a mock operation for testing
func createTestNexusEndpointProcessor(result *chasm.NexusOperationProcessorResult, err error) *chasm.NexusEndpointProcessor {
	processor := chasm.NewNexusEndpointProcessor()
	serviceProcessor := chasm.NewNexusServiceProcessor("service")

	testOp := &testOperationProcessor{
		result: result,
		err:    err,
	}

	serviceProcessor.MustRegisterOperation("operation", chasm.NewRegisterableNexusOperationProcessor(testOp))
	processor.MustRegisterServiceProcessor(serviceProcessor)

	return processor
}

// TestProcessInvocationTask_SystemEndpoint tests the system endpoint execution path
func TestProcessInvocationTask_SystemEndpoint(t *testing.T) {
	handlerLink := &commonpb.Link_WorkflowEvent{
		Namespace:  "handler-ns",
		WorkflowId: "handler-wf-id",
		RunId:      "handler-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{
			EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			},
		},
	}

	cases := []struct {
		name                  string
		setupHistoryClient    func(*testing.T, *gomock.Controller) resource.HistoryClient
		setupChasmRegistry    func(*testing.T) *chasm.Registry
		expectedMetricOutcome string
		checkOutcome          func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent)
		checkCallerMetrics    func(t *testing.T, snapshot metricstest.CaptureSnapshot)
	}{
		{
			name: "async start",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().StartNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					&historyservice.StartNexusOperationResponse{
						Response: &nexuspb.StartOperationResponse{
							Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
								AsyncSuccess: &nexuspb.StartOperationResponse_Async{
									OperationToken: "system-op-token",
									Links: commonnexus.ConvertLinksToProto([]nexus.Link{
										commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink),
									}),
								},
							},
						},
					}, nil,
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				// The processor is told the caller's operation token limit.
				serviceProcessor := chasm.NewNexusServiceProcessor("service")
				serviceProcessor.MustRegisterOperation("operation", chasm.NewRegisterableNexusOperationProcessor(&testOperationProcessor{
					result: &chasm.NexusOperationProcessorResult{RoutingKey: mockNexusOperationRoutingKey{shardID: 1}},
					checkContext: func(ctx chasm.NexusOperationProcessorContext) error {
						if ctx.MaxOperationTokenLength == nil || *ctx.MaxOperationTokenLength != 1000 {
							return fmt.Errorf("MaxOperationTokenLength is %v, want 1000", ctx.MaxOperationTokenLength)
						}
						return nil
					},
				}))
				endpointProcessor := chasm.NewNexusEndpointProcessor()
				endpointProcessor.MustRegisterServiceProcessor(serviceProcessor)
				return &chasm.Registry{NexusEndpointProcessor: endpointProcessor}
			},
			expectedMetricOutcome: "pending",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_STARTED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED, events[0].EventType)
				protorequire.ProtoEqual(t, &historypb.NexusOperationStartedEventAttributes{
					ScheduledEventId: 1,
					OperationToken:   "system-op-token",
					OperationId:      "system-op-token", //nolint:staticcheck // Verify compatibility with older servers.
					RequestId:        op.RequestId,
				}, events[0].GetNexusOperationStartedEventAttributes())
				require.Len(t, events[0].Links, 1)
				protorequire.ProtoEqual(t, handlerLink, events[0].Links[0].GetWorkflowEvent())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// Async start emits schedule-to-start; no terminal outcome counter yet.
				scheduleToStart := snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()]
				require.Len(t, scheduleToStart, 1)
				require.Equal(t, "namespace-name", scheduleToStart[0].Tags["namespace"])
				require.Equal(t, commonnexus.SystemEndpoint, scheduleToStart[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", scheduleToStart[0].Tags["workflowType"])
				require.Empty(t, snapshot[chasmnexus.NexusOperationSuccessCount.Name()])
			},
		},
		{
			name: "sync start",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().StartNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *historyservice.StartNexusOperationRequest, opts ...grpc.CallOption) (*historyservice.StartNexusOperationResponse, error) {
					var input testOperationProcessorInput
					if err := payloads.Decode(&commonpb.Payloads{Payloads: []*commonpb.Payload{request.Request.Payload}}, &input); err != nil {
						return nil, err
					}
					if input.Value != "processed:test" {
						return nil, fmt.Errorf("unexpected input: %v", input.Value)
					}
					return &historyservice.StartNexusOperationResponse{
						Response: &nexuspb.StartOperationResponse{
							Variant: &nexuspb.StartOperationResponse_SyncSuccess{
								SyncSuccess: &nexuspb.StartOperationResponse_Sync{
									Payload: mustToPayload(t, "result"),
								},
							},
						},
					}, nil
				})
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				)

				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "successful",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SUCCEEDED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, events[0].EventType)
				protorequire.ProtoEqual(t, &historypb.NexusOperationCompletedEventAttributes{
					ScheduledEventId: 1,
					Result:           mustToPayload(t, "result"),
					RequestId:        op.RequestId,
				}, events[0].GetNexusOperationCompletedEventAttributes())
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				successCount := snapshot[chasmnexus.NexusOperationSuccessCount.Name()]
				require.Len(t, successCount, 1)
				require.Equal(t, int64(1), successCount[0].Value)
				require.Equal(t, "namespace-name", successCount[0].Tags["namespace"])
				require.Equal(t, commonnexus.SystemEndpoint, successCount[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", successCount[0].Tags["workflowType"])
				require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()], 1)
			},
		},
		{
			name: "operation error",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().StartNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					&historyservice.StartNexusOperationResponse{
						Response: &nexuspb.StartOperationResponse{
							Variant: &nexuspb.StartOperationResponse_Failure{
								Failure: &failurepb.Failure{
									Message: "operation failed",
									FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
										ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{},
									},
								},
							},
						},
					}, nil,
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				)

				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "operation-unsuccessful:failed",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
				require.Len(t, events, 1)
				require.Equal(t, enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED, events[0].EventType)
				attrs := events[0].GetNexusOperationFailedEventAttributes()
				require.Equal(t, int64(1), attrs.ScheduledEventId)
				require.Equal(t, "nexus operation completed unsuccessfully", attrs.Failure.Message)
			},
			checkCallerMetrics: func(t *testing.T, snapshot metricstest.CaptureSnapshot) {
				// A synchronous operation failure emits the fail counter at the executor site.
				failedCount := snapshot[chasmnexus.NexusOperationFailedCount.Name()]
				require.Len(t, failedCount, 1)
				require.Equal(t, int64(1), failedCount[0].Value)
				require.Equal(t, "namespace-name", failedCount[0].Tags["namespace"])
				require.Equal(t, commonnexus.SystemEndpoint, failedCount[0].Tags["nexus_endpoint"])
				require.Equal(t, "workflow-type", failedCount[0].Tags["workflowType"])
				require.Equal(t, "operation_error", failedCount[0].Tags["reason"])
				require.Empty(t, snapshot[chasmnexus.NexusOperationSuccessCount.Name()])
			},
		},
		{
			name: "history service error - retryable",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
				mockHistoryClient.EXPECT().StartNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).Return(
					nil, serviceerror.NewUnavailable("service unavailable"),
				)
				return mockHistoryClient
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				)

				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "service-error:Unavailable",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.NotNil(t, op.LastAttemptFailure.GetServerFailureInfo())
				require.Contains(t, op.LastAttemptFailure.Message, "Unavailable")
				require.Empty(t, events)
			},
		},
		{
			name: "chasm processor error",
			setupHistoryClient: func(t *testing.T, ctrl *gomock.Controller) resource.HistoryClient {
				// Should not be called if processor fails
				return historyservicemock.NewMockHistoryServiceClient(ctrl)
			},
			setupChasmRegistry: func(t *testing.T) *chasm.Registry {
				endpointProcessor := createTestNexusEndpointProcessor(
					nil,
					errors.New("processor failed"),
				)

				registry := &chasm.Registry{
					NexusEndpointProcessor: endpointProcessor,
				}
				return registry
			},
			expectedMetricOutcome: "operation-processor-failed",
			checkOutcome: func(t *testing.T, op nexusoperations.Operation, events []*historypb.HistoryEvent) {
				require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, op.State())
				require.Contains(t, op.LastAttemptFailure.Message, "processor failed")
				require.Empty(t, events)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)

			reg := newRegistry(t)
			event := mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(time.Hour),
			})
			event.GetNexusOperationScheduledEventAttributes().Input = mustToPayload(t, testOperationProcessorInput{"test"})
			// Set endpoint to SystemEndpoint
			event.GetNexusOperationScheduledEventAttributes().Endpoint = commonnexus.SystemEndpoint
			backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
			node := newOperationNode(t, backend, backend.Events[0])
			env := fakeEnv{node: node}

			namespaceRegistry := namespace.NewMockRegistry(ctrl)
			namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
				namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil)

			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			defer captureHandler.StopCapture(capture)

			metricsHandler := metrics.NewMockHandler(ctrl)
			// Outbound-request metrics are asserted on the mock below; caller-side operation metrics
			// are emitted via a tagged handler, so route those to a capture handler the cases assert.
			metricsHandler.EXPECT().WithTags(gomock.Any()).DoAndReturn(func(tags ...metrics.Tag) metrics.Handler {
				return captureHandler.WithTags(tags...)
			}).AnyTimes()
			if tc.expectedMetricOutcome != "" {
				counter := metrics.NewMockCounterIface(ctrl)
				timer := metrics.NewMockTimerIface(ctrl)
				metricsHandler.EXPECT().Counter(chasmnexus.OutboundRequestCounter.Name()).Return(counter)
				counter.EXPECT().Record(int64(1),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag(commonnexus.SystemEndpoint),
					metrics.NexusMethodTag("StartOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
				metricsHandler.EXPECT().Timer(chasmnexus.OutboundRequestLatency.Name()).Return(timer)
				timer.EXPECT().Record(gomock.Any(),
					metrics.NamespaceTag("ns-name"),
					metrics.DestinationTag(commonnexus.SystemEndpoint),
					metrics.NexusMethodTag("StartOperation"),
					metrics.OutcomeTag(tc.expectedMetricOutcome),
					metrics.FailureSourceTag("_unknown_"))
			}

			historyClient := tc.setupHistoryClient(t, ctrl)
			chasmRegistry := tc.setupChasmRegistry(t)

			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				Config: &nexusoperations.Config{
					RequestTimeout:             dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
					MinRequestTimeout:          dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
					PayloadSizeLimit:           dynamicconfig.GetIntPropertyFnFilteredByNamespace(2 * 1024 * 1024),
					MaxOperationTokenLength:    dynamicconfig.GetIntPropertyFnFilteredByNamespace(1000),
					CallbackURLTemplate:        dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
					UseNewFailureWireFormat:    dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
					EnablePrincipalPropagation: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
					NumHistoryShards:           4,
					RetryPolicy: func() backoff.RetryPolicy {
						return backoff.NewExponentialRetryPolicy(time.Second)
					},
					EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
				},
				CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
				NamespaceRegistry:      namespaceRegistry,
				MetricsHandler:         metricsHandler,
				Logger:                 log.NewNoopLogger(),
				HistoryClient:          historyClient,
				ChasmRegistry:          chasmRegistry,
				// No EndpointRegistry or ClientProvider needed for system endpoint
			}))

			err := reg.ExecuteImmediateTask(
				context.Background(),
				env,
				hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				},
				nexusoperations.InvocationTask{EndpointName: commonnexus.SystemEndpoint},
			)
			// For chasm processor error, expect a destination down error
			var destinationDownErr *queueserrors.DestinationDownError
			require.NotErrorAs(t, err, &destinationDownErr)
			op, err := hsm.MachineData[nexusoperations.Operation](node)
			require.NoError(t, err)
			tc.checkOutcome(t, op, backend.Events[1:]) // Ignore the original scheduled event.
			if tc.checkCallerMetrics != nil {
				tc.checkCallerMetrics(t, capture.Snapshot())
			}
		})
	}
}

// tasks.Tags can't import this package, so it matches these task types by their "nexusoperations." prefix.
// This test fails if they are renamed without updating tasks.Tags.
func TestOutboundTasksTaggedAsCallerOutbound(t *testing.T) {
	for _, taskType := range []string{
		nexusoperations.TaskTypeInvocation,
		nexusoperations.TaskTypeCancelation,
	} {
		task := &tasks.StateMachineOutboundTask{
			StateMachineTask: tasks.StateMachineTask{Info: &persistencespb.StateMachineTaskInfo{Type: taskType}},
		}
		require.Contains(t, tasks.Tags(task), tag.NexusStageCallerOutbound, taskType)
	}
}

func TestCallerRPSLimitRetriesInQueue(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"start", "cancel"} {
		for _, tc := range []struct {
			name              string
			outboundEnabled   bool
			controllerEnabled bool
		}{
			{"outbound disabled", false, true},
			{"controller disabled", true, false},
			{"enabled", true, true},
		} {
			t.Run(fmt.Sprintf("%s %s", method, tc.name), func(t *testing.T) {
				t.Parallel()
				enabled := tc.outboundEnabled && tc.controllerEnabled
				resourceErr := &serviceerror.ResourceExhausted{
					Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT,
					Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
					Message: "caller rate limit exceeded",
				}
				registry := newRegistry(t)
				event := mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{})
				backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
				node := newOperationNode(t, backend, event)
				operation, err := hsm.MachineData[nexusoperations.Operation](node)
				require.NoError(t, err)
				var task hsm.Task = nexusoperations.InvocationTask{EndpointName: "endpoint"}
				if method == "cancel" {
					_, err = nexusoperations.TransitionStarted.Apply(operation, nexusoperations.EventStarted{
						Time: time.Now(), Attributes: &historypb.NexusOperationStartedEventAttributes{OperationToken: "token"}, Node: node,
					})
					require.NoError(t, err)
					_, err = operation.Cancel(node, time.Now(), 0)
					require.NoError(t, err)
					node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
					require.NoError(t, err)
					task = nexusoperations.CancelationTask{EndpointName: "endpoint"}
				}
				endpoint := &persistencespb.NexusEndpointEntry{
					Id: "endpoint-id",
					Endpoint: &persistencespb.NexusEndpoint{Spec: &persistencespb.NexusEndpointSpec{
						Name: "endpoint",
						Target: &persistencespb.NexusEndpointTarget{Variant: &persistencespb.NexusEndpointTarget_Worker_{
							Worker: &persistencespb.NexusEndpointTarget_Worker{NamespaceId: "handler-ns"},
						}},
					}},
				}
				namespaces := namespace.NewMockRegistry(gomock.NewController(t))
				namespaces.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
					namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "caller"}, nil, false, nil, 0), nil,
				)
				require.NoError(t, nexusoperations.RegisterExecutor(registry, nexusoperations.TaskExecutorOptions{
					Config: &nexusoperations.Config{
						CallbackURLTemplate:                  dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
						RequestTimeout:                       dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
						MinRequestTimeout:                    dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
						MaxOperationTokenLength:              dynamicconfig.GetIntPropertyFnFilteredByNamespace(100),
						PayloadSizeLimit:                     dynamicconfig.GetIntPropertyFnFilteredByNamespace(1024),
						UseNewFailureWireFormat:              dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
						EnablePrincipalPropagation:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
						RecordCancelRequestCompletionEvents:  dynamicconfig.GetBoolPropertyFn(true),
						RetryPolicy:                          func() backoff.RetryPolicy { return backoff.NewExponentialRetryPolicy(time.Second) },
						EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(tc.outboundEnabled),
						TaskThrottleControllerSettings:       dynamicconfig.GetTypedPropertyFn(dynamicconfig.TaskThrottleControllerSettings{Enabled: tc.controllerEnabled}),
					},
					NamespaceRegistry:      namespaces,
					CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
					MetricsHandler:         metrics.NoopMetricsHandler,
					Logger:                 log.NewNoopLogger(),
					EndpointRegistry: nexustest.FakeEndpointRegistry{
						OnGetByID: func(context.Context, string) (*persistencespb.NexusEndpointEntry, error) { return endpoint, nil },
					},
					ClientProvider: func(context.Context, string, *persistencespb.NexusEndpointEntry, string) (*nexusrpc.HTTPClient, error) {
						return nexusrpc.NewHTTPClient(nexusrpc.HTTPClientOptions{
							BaseURL: "http://nexus.test", Service: "service", Serializer: commonnexus.PayloadSerializer,
							HTTPCaller: func(*http.Request) (*http.Response, error) {
								return nil, commonnexus.ConvertGRPCError(resourceErr, true)
							},
						})
					},
				}))
				err = registry.ExecuteImmediateTask(t.Context(), fakeEnv{node: node}, hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "workflow", "run"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				}, task)
				if enabled {
					require.Equal(t, resourceErr, err)
				} else {
					var destinationDown *queueserrors.DestinationDownError
					require.ErrorAs(t, err, &destinationDown)
					require.NoError(t, destinationDown.Unwrap())
				}
				if method == "start" {
					if enabled {
						require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SCHEDULED, operation.State())
						require.Nil(t, operation.NextAttemptScheduleTime)
						require.Nil(t, operation.LastAttemptFailure)
					} else {
						require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_BACKING_OFF, operation.State())
						require.NotNil(t, operation.NextAttemptScheduleTime)
						require.Equal(t, string(nexus.HandlerErrorTypeResourceExhausted), operation.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
					}
				} else {
					cancellation, err := hsm.MachineData[nexusoperations.Cancelation](node)
					require.NoError(t, err)
					if enabled {
						require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED, cancellation.State())
						require.Nil(t, cancellation.NextAttemptScheduleTime)
						require.Nil(t, cancellation.LastAttemptFailure)
					} else {
						require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF, cancellation.State())
						require.NotNil(t, cancellation.NextAttemptScheduleTime)
						require.Equal(t, string(nexus.HandlerErrorTypeResourceExhausted), cancellation.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
					}
				}
			})
		}
	}
}

type principalCheckingEnv struct {
	fakeEnv
	t             *testing.T
	taskPrincipal *commonpb.Principal
}

func (e principalCheckingEnv) Access(ctx context.Context, ref hsm.Ref, accessType hsm.AccessType, accessor func(*hsm.Node) error) error {
	protorequire.ProtoEqual(e.t, e.taskPrincipal, headers.GetPrincipal(ctx))
	return e.fakeEnv.Access(ctx, ref, accessType, accessor)
}

func TestInvocationSchedulerPrincipal(t *testing.T) {
	t.Parallel()

	for _, cancelOperation := range []bool{false, true} {
		name := "start"
		if cancelOperation {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range []struct {
				name               string
				principal          *commonpb.Principal
				propagationEnabled bool
				wantPrincipal      *commonpb.Principal
			}{
				{
					name:               "with auth context",
					principal:          &commonpb.Principal{Type: "service-account", Name: "scheduler", AuthContext: []byte("scheduler-id")},
					propagationEnabled: true,
					wantPrincipal:      &commonpb.Principal{Type: "service-account", Name: "scheduler", AuthContext: []byte("scheduler-id")},
				},
				{
					name:               "legacy principal",
					principal:          &commonpb.Principal{Type: "service-account", Name: "scheduler"},
					propagationEnabled: true,
					wantPrincipal:      &commonpb.Principal{Type: "service-account", Name: "scheduler"},
				},
				{
					name:               "no principal",
					propagationEnabled: true,
				},
				{
					name:               "propagation disabled drops recorded principal",
					principal:          &commonpb.Principal{Type: "service-account", Name: "scheduler", AuthContext: []byte("scheduler-id")},
					propagationEnabled: false,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					ctrl := gomock.NewController(t)
					reg := newRegistry(t)
					event := mustNewScheduledEvent(time.Now(), nil)
					event.Principal = tc.principal
					backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
					node := newOperationNode(t, backend, event)
					var task hsm.Task = nexusoperations.InvocationTask{EndpointName: "endpoint"}
					var backoffTask hsm.Task = nexusoperations.BackoffTask{}
					if cancelOperation {
						op, err := hsm.MachineData[nexusoperations.Operation](node)
						require.NoError(t, err)
						_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
							Time:       time.Now(),
							Attributes: &historypb.NexusOperationStartedEventAttributes{OperationToken: "op-token"},
							Node:       node,
						})
						require.NoError(t, err)
						_, err = op.Cancel(node, time.Now(), 0)
						require.NoError(t, err)
						node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
						require.NoError(t, err)
						task = nexusoperations.CancelationTask{EndpointName: "endpoint"}
						backoffTask = nexusoperations.CancelationBackoffTask{}
					}
					taskPrincipal := &commonpb.Principal{Type: "user", Name: "other-caller", AuthContext: []byte("other-id")}
					ctx := headers.SetPrincipal(t.Context(), taskPrincipal)
					env := principalCheckingEnv{fakeEnv: fakeEnv{node: node}, t: t, taskPrincipal: taskPrincipal}
					namespaceRegistry := namespace.NewMockRegistry(ctrl)
					namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
						namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns-name"}, nil, false, nil, 0), nil,
					).Times(2)
					var nameLookups, clientCalls, httpCalls int
					require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
						Config: &nexusoperations.Config{
							RequestTimeout:                       dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
							MinRequestTimeout:                    dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
							CallbackURLTemplate:                  dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
							UseNewFailureWireFormat:              dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
							EnableNexusEndpointNameFallback:      dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
							EnablePrincipalPropagation:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.propagationEnabled),
							RecordCancelRequestCompletionEvents:  dynamicconfig.GetBoolPropertyFn(true),
							EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
							RetryPolicy: func() backoff.RetryPolicy {
								return backoff.NewExponentialRetryPolicy(time.Second)
							},
						},
						CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
						NamespaceRegistry:      namespaceRegistry,
						MetricsHandler:         metrics.NoopMetricsHandler,
						Logger:                 log.NewNoopLogger(),
						EndpointRegistry: nexustest.FakeEndpointRegistry{
							OnGetByID: func(ctx context.Context, _ string) (*persistencespb.NexusEndpointEntry, error) {
								protorequire.ProtoEqual(t, taskPrincipal, headers.GetPrincipal(ctx))
								return nil, serviceerror.NewNotFound("endpoint not replicated")
							},
							OnGetByName: func(ctx context.Context, _ namespace.ID, _ string) (*persistencespb.NexusEndpointEntry, error) {
								nameLookups++
								protorequire.ProtoEqual(t, taskPrincipal, headers.GetPrincipal(ctx))
								return endpointEntry, nil
							},
						},
						ClientProvider: func(ctx context.Context, _ string, _ *persistencespb.NexusEndpointEntry, service string) (*nexusrpc.HTTPClient, error) {
							clientCalls++
							protorequire.ProtoEqual(t, tc.wantPrincipal, headers.GetPrincipal(ctx))
							return nexusrpc.NewHTTPClient(nexusrpc.HTTPClientOptions{
								BaseURL:    "http://localhost",
								Service:    service,
								Serializer: commonnexus.PayloadSerializer,
								HTTPCaller: func(req *http.Request) (*http.Response, error) {
									httpCalls++
									protorequire.ProtoEqual(t, tc.wantPrincipal, headers.GetPrincipal(req.Context()))
									return nil, errors.New("transport unavailable")
								},
							})
						},
					}))
					for attempt := range 2 {
						if attempt > 0 {
							require.NoError(t, reg.ExecuteTimerTask(env, node, backoffTask))
						}
						err := reg.ExecuteImmediateTask(ctx, env, hsm.Ref{
							WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
							StateMachineRef: &persistencespb.StateMachineRef{},
						}, task)
						var destinationDownErr *queueserrors.DestinationDownError
						require.ErrorAs(t, err, &destinationDownErr)
					}
					require.Equal(t, 2, nameLookups)
					require.Equal(t, 2, clientCalls)
					require.Equal(t, 2, httpCalls)
				})
			}
		})
	}
}

func TestSystemEndpointInvocationOmitsSchedulerPrincipal(t *testing.T) {
	t.Parallel()

	for _, cancelOperation := range []bool{false, true} {
		method := "start"
		if cancelOperation {
			method = "cancel"
		}
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			reg := newRegistry(t)

			var historyCalls int
			checkHistoryCallCtx := func(ctx context.Context) {
				historyCalls++
				require.Nil(t, headers.GetPrincipal(ctx))
				outgoing, _ := metadata.FromOutgoingContext(headers.Propagate(ctx))
				require.Nil(t, headers.GetPrincipal(metadata.NewIncomingContext(t.Context(), outgoing)))
			}

			event := mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(time.Hour),
			})
			event.GetNexusOperationScheduledEventAttributes().Input = mustToPayload(t, testOperationProcessorInput{"test"})
			event.GetNexusOperationScheduledEventAttributes().Endpoint = commonnexus.SystemEndpoint
			event.Principal = &commonpb.Principal{Type: "users", Name: "scheduler", AuthContext: []byte("scheduler-id")}

			backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
			node := newOperationNode(t, backend, event)

			mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
			var task hsm.Task
			if cancelOperation {
				op, err := hsm.MachineData[nexusoperations.Operation](node)
				require.NoError(t, err)
				_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
					Time: time.Now(),
					Attributes: &historypb.NexusOperationStartedEventAttributes{
						OperationToken: "system-op-token",
					},
					Node: node,
				})
				require.NoError(t, err)
				_, err = op.Cancel(node, time.Now(), 0)
				require.NoError(t, err)
				node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
				require.NoError(t, err)

				task = nexusoperations.CancelationTask{EndpointName: commonnexus.SystemEndpoint}
				mockHistoryClient.EXPECT().CancelNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *historyservice.CancelNexusOperationRequest, _ ...grpc.CallOption) (*historyservice.CancelNexusOperationResponse, error) {
						checkHistoryCallCtx(ctx)
						return &historyservice.CancelNexusOperationResponse{}, nil
					})
			} else {
				task = nexusoperations.InvocationTask{EndpointName: commonnexus.SystemEndpoint}
				mockHistoryClient.EXPECT().StartNexusOperation(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *historyservice.StartNexusOperationRequest, _ ...grpc.CallOption) (*historyservice.StartNexusOperationResponse, error) {
						checkHistoryCallCtx(ctx)
						return &historyservice.StartNexusOperationResponse{
							Response: &nexuspb.StartOperationResponse{
								Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
									AsyncSuccess: &nexuspb.StartOperationResponse_Async{OperationToken: "system-op-token"},
								},
							},
						}, nil
					})
			}

			namespaceRegistry := namespace.NewMockRegistry(ctrl)
			namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
				namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns-name"}, nil, false, nil, 0), nil,
			)

			chasmRegistry := &chasm.Registry{
				NexusEndpointProcessor: createTestNexusEndpointProcessor(
					&chasm.NexusOperationProcessorResult{
						RoutingKey: mockNexusOperationRoutingKey{shardID: 1},
					},
					nil,
				),
			}

			require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
				LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
				Config: &nexusoperations.Config{
					RequestTimeout:                       dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
					MinRequestTimeout:                    dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
					CallbackURLTemplate:                  dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
					UseNewFailureWireFormat:              dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
					EnablePrincipalPropagation:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
					RecordCancelRequestCompletionEvents:  dynamicconfig.GetBoolPropertyFn(true),
					NumHistoryShards:                     4,
					MaxOperationTokenLength:              dynamicconfig.GetIntPropertyFnFilteredByNamespace(1000),
					EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
					RetryPolicy: func() backoff.RetryPolicy {
						return backoff.NewExponentialRetryPolicy(time.Second)
					},
				},
				CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
				NamespaceRegistry:      namespaceRegistry,
				MetricsHandler:         metrics.NoopMetricsHandler,
				Logger:                 log.NewNoopLogger(),
				HistoryClient:          mockHistoryClient,
				ChasmRegistry:          chasmRegistry,
			}))

			ctx := headers.SetPrincipal(t.Context(), &commonpb.Principal{Type: "users", Name: "different-caller", AuthContext: []byte("different-id")})
			ctx = headers.Propagate(ctx)
			err := reg.ExecuteImmediateTask(
				ctx,
				fakeEnv{node: node},
				hsm.Ref{
					WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
					StateMachineRef: &persistencespb.StateMachineRef{},
				},
				task,
			)
			require.NoError(t, err)
			require.Equal(t, 1, historyCalls)
		})
	}
}

func TestExecutors_EnableEndpointNameFallback(t *testing.T) {
	t.Parallel()

	for _, cancelOperation := range []bool{false, true} {
		opKind := "invocation"
		if cancelOperation {
			opKind = "cancellation"
		}
		for _, fallbackEnabled := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/fallback=%v", opKind, fallbackEnabled), func(t *testing.T) {
				t.Parallel()
				ctrl := gomock.NewController(t)

				listenAddr := nexustest.AllocListenAddress()
				var startCalls, cancelCalls int
				h := nexustest.Handler{
					OnStartOperation: func(
						_ context.Context,
						_, _ string,
						_ *nexus.LazyValue,
						_ nexus.StartOperationOptions,
					) (nexus.HandlerStartOperationResult[any], error) {
						startCalls++
						return &nexus.HandlerStartOperationResultSync[any]{Value: "ok"}, nil
					},
					OnCancelOperation: func(
						_ context.Context,
						_, _, _ string,
						_ nexus.CancelOperationOptions,
					) error {
						cancelCalls++
						return nil
					},
				}
				nexustest.NewNexusServer(t, listenAddr, h)

				reg := newRegistry(t)
				event := mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
					ScheduleToCloseTimeout: durationpb.New(time.Hour),
				})
				backend := &hsmtest.NodeBackend{Events: []*historypb.HistoryEvent{event}}
				node := newOperationNode(t, backend, event)

				var task hsm.Task
				if cancelOperation {
					op, err := hsm.MachineData[nexusoperations.Operation](node)
					require.NoError(t, err)
					_, err = nexusoperations.TransitionStarted.Apply(op, nexusoperations.EventStarted{
						Time: time.Now(),
						Attributes: &historypb.NexusOperationStartedEventAttributes{
							OperationToken: "op-token",
						},
						Node: node,
					})
					require.NoError(t, err)
					_, err = op.Cancel(node, time.Now(), 0)
					require.NoError(t, err)
					node, err = node.Child([]hsm.Key{nexusoperations.CancelationMachineKey})
					require.NoError(t, err)
					task = nexusoperations.CancelationTask{EndpointName: "endpoint"}
				} else {
					task = nexusoperations.InvocationTask{EndpointName: "endpoint"}
				}

				namespaceRegistry := namespace.NewMockRegistry(ctrl)
				namespaceRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(
					namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0), nil,
				)

				var getByNameCalls int
				endpointReg := nexustest.FakeEndpointRegistry{
					OnGetByID: func(_ context.Context, endpointID string) (*persistencespb.NexusEndpointEntry, error) {
						require.Equal(t, "endpoint-id", endpointID)
						return nil, serviceerror.NewNotFound("endpoint not found")
					},
					OnGetByName: func(_ context.Context, namespaceID namespace.ID, endpointName string) (*persistencespb.NexusEndpointEntry, error) {
						getByNameCalls++
						require.Equal(t, "ns-id", namespaceID.String())
						require.Equal(t, "endpoint", endpointName)
						return endpointEntry, nil
					},
				}

				var checkedNamespace string
				require.NoError(t, nexusoperations.RegisterExecutor(reg, nexusoperations.TaskExecutorOptions{
					LinkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
					Config: &nexusoperations.Config{
						RequestTimeout:                      dynamicconfig.GetDurationPropertyFnFilteredByDestination(time.Hour),
						MinRequestTimeout:                   dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Millisecond),
						MaxOperationTokenLength:             dynamicconfig.GetIntPropertyFnFilteredByNamespace(100),
						PayloadSizeLimit:                    dynamicconfig.GetIntPropertyFnFilteredByNamespace(2 * 1024 * 1024),
						CallbackURLTemplate:                 dynamicconfig.GetStringPropertyFn("http://localhost/callback"),
						UseNewFailureWireFormat:             dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
						RecordCancelRequestCompletionEvents: dynamicconfig.GetBoolPropertyFn(true),
						EnableNexusEndpointNameFallback: func(nsName string) bool {
							checkedNamespace = nsName
							return fallbackEnabled
						},
						EnablePrincipalPropagation:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
						EnableOutboundTaskThrottleController: dynamicconfig.GetBoolPropertyFn(false),
						RetryPolicy: func() backoff.RetryPolicy {
							return backoff.NewExponentialRetryPolicy(time.Second)
						},
					},
					CallbackTokenGenerator: commonnexus.NewCallbackTokenGenerator(),
					NamespaceRegistry:      namespaceRegistry,
					MetricsHandler:         metrics.NoopMetricsHandler,
					Logger:                 log.NewNoopLogger(),
					EndpointRegistry:       endpointReg,
					ClientProvider: func(_ context.Context, _ string, _ *persistencespb.NexusEndpointEntry, service string) (*nexusrpc.HTTPClient, error) {
						return nexusrpc.NewHTTPClient(nexusrpc.HTTPClientOptions{
							BaseURL:    "http://" + listenAddr,
							Service:    service,
							Serializer: commonnexus.PayloadSerializer,
						})
					},
				}))

				err := reg.ExecuteImmediateTask(
					t.Context(),
					fakeEnv{node: node},
					hsm.Ref{
						WorkflowKey:     definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
						StateMachineRef: &persistencespb.StateMachineRef{},
					},
					task,
				)
				require.NoError(t, err)
				require.Equal(t, "ns-name", checkedNamespace)

				if fallbackEnabled {
					require.Equal(t, 1, getByNameCalls)
					if cancelOperation {
						require.Equal(t, 1, cancelCalls)
						c, err := hsm.MachineData[nexusoperations.Cancelation](node)
						require.NoError(t, err)
						require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, c.State())
					} else {
						require.Equal(t, 1, startCalls)
						op, err := hsm.MachineData[nexusoperations.Operation](node)
						require.NoError(t, err)
						require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SUCCEEDED, op.State())
					}
				} else {
					require.Zero(t, getByNameCalls)
					require.Zero(t, startCalls)
					require.Zero(t, cancelCalls)
					if cancelOperation {
						c, err := hsm.MachineData[nexusoperations.Cancelation](node)
						require.NoError(t, err)
						require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, c.State())
						require.Equal(t, string(nexus.HandlerErrorTypeNotFound), c.LastAttemptFailure.GetNexusHandlerFailureInfo().GetType())
						require.Equal(t, "endpoint not registered", c.LastAttemptFailure.Message)
					} else {
						op, err := hsm.MachineData[nexusoperations.Operation](node)
						require.NoError(t, err)
						require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_FAILED, op.State())
						require.Len(t, backend.Events, 2)
						failure := backend.Events[1].GetNexusOperationFailedEventAttributes().GetFailure().GetCause()
						require.Equal(t, string(nexus.HandlerErrorTypeNotFound), failure.GetNexusHandlerFailureInfo().GetType())
						require.Equal(t, "endpoint not registered", failure.GetMessage())
					}
				}
			})
		}
	}
}
