package nexusoperations_test

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1/workflowservicenexus"
	enumsspb "go.temporal.io/server/api/enums/v1"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics/metricstest"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/hsmtest"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestCompletionHandlerRejectsInvalidRequestID(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, requestID string }{
		{"empty", ""},
		{"mismatched", "other-request-id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node := newOperationNode(t, &hsmtest.NodeBackend{}, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
				RequestId: "request-id", ScheduleToCloseTimeout: durationpb.New(time.Hour),
			}))
			handler := nexusoperations.NewCompletionHandler(metricstest.NewCaptureHandler(), &nexusoperations.Config{})
			err := handler.Handle(context.Background(), fakeEnv{node: node}, hsm.Ref{}, tc.requestID, "token", nil, nil, &commonpb.Payload{}, nil)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			op, err := hsm.MachineData[nexusoperations.Operation](node)
			require.NoError(t, err)
			require.Equal(t, enumsspb.NEXUS_OPERATION_STATE_SCHEDULED, op.NexusOperationInfo.State)
		})
	}
}

func TestCompletionHandler_EmitsCallerMetrics(t *testing.T) {
	// All cases drive a completion that arrives before the start response, so the handler
	// fabricates the started transition (emitting schedule-to-start) and then resolves the
	// operation to the terminal outcome under test.
	allOutcomeCounters := []string{
		chasmnexus.NexusOperationSuccessCount.Name(),
		chasmnexus.NexusOperationFailedCount.Name(),
		chasmnexus.NexusOperationCancelCount.Name(),
	}

	testCases := []struct {
		name              string
		result            *commonpb.Payload
		opErr             *nexus.OperationError
		wantCounter       string
		wantReason        string
		includeBackendTag bool
	}{
		{
			name:              "succeeded",
			result:            &commonpb.Payload{},
			wantCounter:       chasmnexus.NexusOperationSuccessCount.Name(),
			includeBackendTag: true,
		},
		{
			name: "failed",
			opErr: &nexus.OperationError{
				State:           nexus.OperationStateFailed,
				Message:         "operation failed",
				OriginalFailure: &nexus.Failure{Message: "operation failed"},
			},
			wantCounter: chasmnexus.NexusOperationFailedCount.Name(),
			wantReason:  "operation_error",
		},
		{
			name: "canceled",
			opErr: &nexus.OperationError{
				State:           nexus.OperationStateCanceled,
				Message:         "operation canceled",
				OriginalFailure: &nexus.Failure{Message: "operation canceled"},
			},
			wantCounter: chasmnexus.NexusOperationCancelCount.Name(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			backend := &hsmtest.NodeBackend{}
			node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
				ScheduleToCloseTimeout: durationpb.New(time.Hour),
				RequestId:              "request-id",
			}))

			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			defer captureHandler.StopCapture(capture)

			completionHandler := nexusoperations.NewCompletionHandler(captureHandler, &nexusoperations.Config{
				MetricTagConfig: dynamicconfig.GetTypedPropertyFn(chasmnexus.NexusMetricTagConfig{IncludeBackendTag: tc.includeBackendTag}),
			})
			require.NoError(t, completionHandler.Handle(
				context.Background(),
				fakeEnv{node: node},
				hsm.Ref{},
				"request-id", // requestID
				"token",      // operationToken
				nil,          // startTime
				nil,          // links
				tc.result,
				tc.opErr,
			))

			snapshot := capture.Snapshot()
			for metric, recordings := range snapshot {
				for _, recording := range recordings {
					if tc.includeBackendTag {
						require.Equal(t, "hsm", recording.Tags["backend"], metric)
					} else {
						require.NotContains(t, recording.Tags, "backend", metric)
					}
				}
			}

			counter := snapshot[tc.wantCounter]
			require.Len(t, counter, 1)
			require.Equal(t, int64(1), counter[0].Value)
			require.Equal(t, "namespace-name", counter[0].Tags["namespace"])
			require.Equal(t, "workflow-type", counter[0].Tags["workflowType"])
			require.Equal(t, "endpoint", counter[0].Tags["nexus_endpoint"])
			require.Equal(t, tc.wantReason, counter[0].Tags["reason"], "only the failed counter carries a reason")

			// Exactly the outcome counter under test is recorded, and no sibling counters leak.
			for _, name := range allOutcomeCounters {
				if name == tc.wantCounter {
					require.Len(t, snapshot[name], 1, "expected counter %s recorded", name)
					continue
				}
				require.Empty(t, snapshot[name], "unexpected counter %s recorded", name)
			}

			// The fabricated start emits schedule-to-start; the terminal close emits schedule-to-close.
			require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()], 1)
			require.Len(t, snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()], 1)
		})
	}
}

func TestCompletionHandler_AlreadyStartedMetricsUseWorkflowTime(t *testing.T) {
	workflowNow := time.Date(2027, time.January, 1, 12, 0, 0, 0, time.UTC)
	scheduledTime := workflowNow.Add(-time.Minute)
	startedTime := workflowNow.Add(-30 * time.Second)
	wallNow := workflowNow.Add(-time.Hour)

	backend := &hsmtest.NodeBackend{WorkflowTimeFn: func() time.Time { return workflowNow }}
	node := newOperationNode(t, backend, mustNewScheduledEvent(scheduledTime, &historypb.NexusOperationScheduledEventAttributes{
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
		RequestId:              "request-id",
	}))
	require.NoError(t, hsm.MachineTransition(node, func(operation nexusoperations.Operation) (hsm.TransitionOutput, error) {
		return nexusoperations.TransitionStarted.Apply(operation, nexusoperations.EventStarted{
			Time: startedTime,
			Node: node,
			Attributes: &historypb.NexusOperationStartedEventAttributes{
				OperationToken: "token",
			},
		})
	}))

	captureHandler := metricstest.NewCaptureHandler()
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)

	completionHandler := nexusoperations.NewCompletionHandler(captureHandler, &nexusoperations.Config{})
	require.NoError(t, completionHandler.Handle(
		context.Background(),
		fakeEnv{node: node, nowFn: func() time.Time { return wallNow }},
		hsm.Ref{},
		"request-id", // requestID
		"token",      // operationToken
		nil,          // startTime
		nil,          // links
		&commonpb.Payload{},
		nil,
	))

	snapshot := capture.Snapshot()
	scheduleToClose := snapshot[chasmnexus.NexusOperationScheduleToCloseLatency.Name()]
	require.Len(t, scheduleToClose, 1)
	require.Equal(t, time.Minute, scheduleToClose[0].Value)
	startToClose := snapshot[chasmnexus.NexusOperationStartToCloseLatency.Name()]
	require.Len(t, startToClose, 1)
	require.Equal(t, 30*time.Second, startToClose[0].Value)
	require.Empty(t, snapshot[chasmnexus.NexusOperationScheduleToStartLatency.Name()])
}

// resultFailureCompletion delivers a completion whose failure is the workflow result encoding to an operation
// scheduled with the given endpoint, service and operation, and returns the failed event's cause.
func resultFailureCompletion(t *testing.T, endpoint, service, operation string, opErr *nexus.OperationError) (*failurepb.Failure, error) {
	t.Helper()
	backend := &hsmtest.NodeBackend{}
	node := newOperationNode(t, backend, mustNewScheduledEvent(time.Now(), &historypb.NexusOperationScheduledEventAttributes{
		Endpoint:               endpoint,
		Service:                service,
		Operation:              operation,
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
		RequestId:              "request-id",
	}))
	handler := nexusoperations.NewCompletionHandler(metricstest.NewCaptureHandler(), &nexusoperations.Config{})
	err := handler.Handle(context.Background(), fakeEnv{node: node}, hsm.Ref{}, "request-id", "token", nil, nil, nil, opErr)
	if err != nil {
		return nil, err
	}
	for _, event := range backend.Events {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED {
			return event.GetNexusOperationFailedEventAttributes().GetFailure().GetCause(), nil
		}
	}
	require.Fail(t, "no failed event")
	return nil, nil
}

func TestCompletionHandlerDecodesWorkflowResultFailureOnlyForTheResultOperation(t *testing.T) {
	t.Parallel()

	resultService := workflowservicenexus.TemporalAPIWorkflowserviceV1WorkflowService.ServiceName
	original := &failurepb.Failure{
		Message: "workflow failed", Source: "GoSDK",
		Cause: &failurepb.Failure{Message: "inner", Source: "JavaSDK"},
	}
	_, resultErr, err := commonnexus.WorkflowResultFromCloseEvent(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{
			WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{Failure: original},
		},
	}, 1<<20)
	require.NoError(t, err)

	// The same Nexus failure that anyone could send: the type and arbitrary details.
	spoofed := &nexus.OperationError{State: nexus.OperationStateFailed}
	spoofed.OriginalFailure = &nexus.Failure{
		Metadata: map[string]string{"unwrap-error": "true"},
		Cause: &nexus.Failure{
			Message:  "cause",
			Metadata: map[string]string{"type": commonnexus.WorkflowResultFailureType},
			Details:  []byte(`{"a":1}`),
		},
	}
	require.NoError(t, nexusrpc.MarkAsWrapperError(nexusrpc.DefaultFailureConverter(), spoofed))
	spoofed.OriginalFailure.Metadata["unwrap-error"] = "true"

	t.Run("trusted result operation decodes the whole failure", func(t *testing.T) {
		t.Parallel()
		cause, err := resultFailureCompletion(t, commonnexus.SystemEndpoint, resultService, commonnexus.GetWorkflowExecutionResultOperation, resultErr)
		require.NoError(t, err)
		require.True(t, proto.Equal(original, cause))
	})
	for name, tc := range map[string]struct{ endpoint, service, operation string }{
		"ordinary operation":                   {"endpoint", "service", "operation"},
		"result names on a user endpoint":      {"endpoint", resultService, commonnexus.GetWorkflowExecutionResultOperation},
		"another system operation":             {commonnexus.SystemEndpoint, resultService, "SignalWithStartWorkflowExecution"},
		"result operation name, other service": {commonnexus.SystemEndpoint, "service", commonnexus.GetWorkflowExecutionResultOperation},
	} {
		t.Run(name+" keeps the baseline conversion", func(t *testing.T) {
			t.Parallel()
			cause, err := resultFailureCompletion(t, tc.endpoint, tc.service, tc.operation, spoofed)
			require.NoError(t, err)
			require.Equal(t, "cause", cause.GetMessage())
			require.Equal(t, "NexusFailure", cause.GetApplicationFailureInfo().GetType())
		})
	}

	t.Run("a result failure with an unknown group is rejected and nothing is recorded", func(t *testing.T) {
		t.Parallel()
		// One unknown group: Go would store it, and prost counts its nesting, so no group is stored.
		withGroup := &failurepb.Failure{Message: "outer"}
		withGroup.ProtoReflect().SetUnknown(protowire.AppendTag(protowire.AppendTag(nil, 1000, protowire.StartGroupType), 1000, protowire.EndGroupType))
		data, err := proto.Marshal(withGroup)
		require.NoError(t, err)
		grouped := &nexus.OperationError{State: nexus.OperationStateFailed}
		grouped.OriginalFailure = &nexus.Failure{
			Metadata: map[string]string{"unwrap-error": "true"},
			Cause: &nexus.Failure{
				Metadata: map[string]string{"type": commonnexus.WorkflowResultFailureType},
				Details:  []byte(`"` + base64.StdEncoding.EncodeToString(data) + `"`),
			},
		}
		_, err = resultFailureCompletion(t, commonnexus.SystemEndpoint, resultService, commonnexus.GetWorkflowExecutionResultOperation, grouped)
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	})

	t.Run("a malformed result failure is rejected and nothing is recorded", func(t *testing.T) {
		t.Parallel()
		malformed := &nexus.OperationError{State: nexus.OperationStateFailed}
		malformed.OriginalFailure = &nexus.Failure{
			Metadata: map[string]string{"unwrap-error": "true"},
			Cause:    &nexus.Failure{Metadata: map[string]string{"type": commonnexus.WorkflowResultFailureType}, Details: []byte(`"!!"`)},
		}
		_, err := resultFailureCompletion(t, commonnexus.SystemEndpoint, resultService, commonnexus.GetWorkflowExecutionResultOperation, malformed)
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	})
}
