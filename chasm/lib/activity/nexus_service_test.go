package activity

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	apiactivitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/payloads"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestStartRequestValidator(t *testing.T, enabled bool) startRequestValidator {
	return startRequestValidator{
		config: &Config{
			Enabled:                       func(string) bool { return true },
			EnableInternalNexusOperations: func(string) bool { return enabled },
			BlobSizeLimitError:            defaultBlobSizeLimitError,
			BlobSizeLimitWarn:             defaultBlobSizeLimitWarn,
			MaxIDLengthLimit:              func() int { return defaultMaxIDLengthLimit },
			MaxUserMetadataDetailsSize:    defaultMaxUserMetadataDetailsSize,
			MaxUserMetadataSummarySize:    defaultMaxUserMetadataSummarySize,
			DefaultActivityRetryPolicy:    getDefaultRetrySettings,
			StartDelayEnabled:             func(string) bool { return true },
			EnableEagerStart:              func(string) bool { return false },
		},
		logger:        log.NewNoopLogger(),
		linkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
	}
}

func newTestStartRequest() *activitypb.StartActivityRequest {
	return &activitypb.StartActivityRequest{
		ActivityId:   defaultActivityID,
		ActivityType: &commonpb.ActivityType{Name: defaultActivityType},
		Options: &apiactivitypb.ActivityOptions{
			TaskQueue:           &taskqueuepb.TaskQueue{Name: defaultTaskQueue},
			StartToCloseTimeout: durationpb.New(10 * time.Second),
		},
	}
}

func newTestProcessorContext() chasm.NexusOperationProcessorContext {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "ns-id", Name: defaultNamespaceID}, nil, "active")
	return chasm.NexusOperationProcessorContext{Namespace: ns, RequestID: "operation-request-id"}
}

func TestStartActivityExecutionProcessor(t *testing.T) {
	t.Parallel()
	processorCtx := newTestProcessorContext()

	t.Run("normalizes and routes by activity ID", func(t *testing.T) {
		t.Parallel()
		req := newTestStartRequest()
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		// Normalization is applied to the input, which is re-serialized as the operation input.
		require.NotNil(t, req.GetOptions().GetRetryPolicy())
		require.Equal(t, enumspb.TASK_QUEUE_KIND_NORMAL, req.GetOptions().GetTaskQueue().GetKind())
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.StartActivityRequest)
		enabled bool
		wantErr string
	}{
		{name: "disabled", enabled: false, wantErr: "internal ActivityService Nexus operations are disabled"},
		{
			name:    "use-existing conflict policy",
			enabled: true,
			mutate: func(r *activitypb.StartActivityRequest) {
				r.IdConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
			},
			wantErr: "IdConflictPolicy USE_EXISTING is not supported",
		},
		{
			name:    "scheduler extension without a schedule ID",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityRequest) { r.SchedulerExtension = &activitypb.SchedulerExtension{} },
			wantErr: "SchedulerExtension.ScheduleId is required",
		},
		{
			name:    "scheduler extension over the size limit",
			enabled: true,
			mutate: func(r *activitypb.StartActivityRequest) {
				r.SchedulerExtension = &activitypb.SchedulerExtension{
					ScheduleId:           "schedule-id",
					LastCompletionResult: payloads.EncodeBytes(make([]byte, 2*1024*1024+1)),
				}
			},
			wantErr: "SchedulerExtension exceeds size limit",
		},
		// The same validation as WorkflowService.StartActivityExecution applies.
		{
			name:    "missing activity type",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityRequest) { r.ActivityType = nil },
			wantErr: "activityType is not set",
		},
		{
			name:    "missing timeouts",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityRequest) { r.Options.StartToCloseTimeout = nil },
			wantErr: "StartToCloseTimeout or ScheduleToCloseTimeout must be set",
		},
		{
			name:    "missing options",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityRequest) { r.Options = nil },
			wantErr: "taskQueue is not set",
		},
		{
			name:    "negative start delay",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityRequest) { r.Options.StartDelay = durationpb.New(-time.Second) },
			wantErr: "invalid StartDelay",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := newTestStartRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("empty request", func(t *testing.T) {
		t.Parallel()
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(processorCtx, nil)
		require.ErrorContains(t, err, "Request is empty")
	})

	t.Run("validates the caller's links", func(t *testing.T) {
		t.Parallel()
		ctx := newTestProcessorContext()
		// More links than the validator allows per request.
		for i := range 11 {
			ctx.Links = append(ctx.Links, newCallerLink(fmt.Sprintf("caller-workflow-%d", i)))
		}
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(ctx, newTestStartRequest())
		require.ErrorContains(t, err, "cannot attach more than 10 links per request")
	})
}

// newCallerLink returns a Nexus link to an event of the caller's workflow.
func newCallerLink(workflowID string) nexus.Link {
	return commonnexus.ConvertLinkWorkflowEventToNexusLink(&commonpb.Link_WorkflowEvent{
		Namespace:  "namespace",
		WorkflowId: workflowID,
		RunId:      "caller-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{EventRef: &commonpb.Link_WorkflowEvent_EventReference{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		}},
	})
}

func TestStartActivityExecutionProcessorTokenLimit(t *testing.T) {
	t.Parallel()
	activityID := strings.Repeat("a", 1000)
	processorCtx := newTestProcessorContext()
	tokenLength, err := internalOperationTokenLength("ns-id", activityID, processorCtx.RequestID)
	require.NoError(t, err)
	// The prediction matches the encoding, for a UUID run ID.
	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		NamespaceId: "ns-id",
		ActivityId:  activityID,
		RunId:       "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
		RequestId:   processorCtx.RequestID,
	})
	require.NoError(t, err)
	require.Len(t, token, tokenLength)

	process := func(t *testing.T, limit *int) error {
		ctx := newTestProcessorContext()
		ctx.MaxOperationTokenLength = limit
		req := newTestStartRequest()
		req.ActivityId = activityID
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(ctx, req)
		return err
	}

	t.Run("fits", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, process(t, new(tokenLength)))
	})
	t.Run("no known limit", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, process(t, nil))
	})
	for name, limit := range map[string]int{"exceeds": tokenLength - 1, "zero": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := process(t, new(limit))
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, "operation token would exceed the caller's limit")
		})
	}
}

func TestStartActivityExecutionProcessorForCancellation(t *testing.T) {
	t.Parallel()
	cancelCtx := newTestProcessorContext()
	cancelCtx.ForCancellation = true

	t.Run("routes without start admission", func(t *testing.T) {
		t.Parallel()
		// The start would be rejected now: the internal operations are disabled and the start delay is invalid.
		req := newTestStartRequest()
		req.Options.StartDelay = durationpb.New(-time.Second)
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, false)}
		res, err := processor.ProcessInput(cancelCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
	})

	t.Run("requires an activity ID", func(t *testing.T) {
		t.Parallel()
		req := newTestStartRequest()
		req.ActivityId = ""
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(cancelCtx, req)
		require.ErrorContains(t, err, "ActivityId is required")
	})
}

func TestInternalNexusServiceRejectsWorkflowCallers(t *testing.T) {
	t.Parallel()
	endpoint := chasm.NewNexusEndpointProcessor()
	endpoint.MustRegisterServiceProcessor(newInternalNexusServiceProcessor(newTestStartRequestValidator(t, true)))
	for _, op := range []string{
		InternalNexusService.StartActivityExecution.Name(),
		InternalNexusService.TerminateActivityExecution.Name(),
	} {
		err := endpoint.CheckWorkflowCall(InternalNexusService.ServiceName, op)
		require.ErrorContains(t, err, "can't be called from a workflow", op)
	}
}

// TestToFrontendStartRequest checks that every activity setting of the operation input reaches the frontend request,
// and that the input sets none of the transport fields or unsupported options.
func TestToFrontendStartRequest(t *testing.T) {
	t.Parallel()
	req := &activitypb.StartActivityRequest{
		ActivityId:   "activity-id",
		ActivityType: &commonpb.ActivityType{Name: "activity-type"},
		Options: &apiactivitypb.ActivityOptions{
			TaskQueue:              &taskqueuepb.TaskQueue{Name: "task-queue"},
			ScheduleToCloseTimeout: durationpb.New(time.Hour),
			ScheduleToStartTimeout: durationpb.New(time.Minute),
			StartToCloseTimeout:    durationpb.New(10 * time.Minute),
			HeartbeatTimeout:       durationpb.New(time.Second),
			RetryPolicy:            &commonpb.RetryPolicy{MaximumAttempts: 3},
			Priority:               &commonpb.Priority{PriorityKey: 2},
			StartDelay:             durationpb.New(5 * time.Second),
		},
		Input:            payloads.EncodeString("input"),
		Header:           &commonpb.Header{Fields: map[string]*commonpb.Payload{"trace": payloads.EncodeString("trace").GetPayloads()[0]}},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"Keyword01": payloads.EncodeString("v").GetPayloads()[0]}},
		UserMetadata:     &sdkpb.UserMetadata{Summary: payloads.EncodeString("summary").GetPayloads()[0]},
		IdReusePolicy:    enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE,
		IdConflictPolicy: enumspb.ACTIVITY_ID_CONFLICT_POLICY_FAIL,
	}
	frontendReq := toFrontendStartRequest("namespace", req)

	var set []string
	frontendReq.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		set = append(set, string(fd.Name()))
		return true
	})
	// Request ID, identity, callbacks, links and serialization context come from the Nexus request and the server.
	// Eager execution and on-conflict options aren't supported.
	require.ElementsMatch(t, []string{
		"namespace", "activity_id", "activity_type", "task_queue", "schedule_to_close_timeout",
		"schedule_to_start_timeout", "start_to_close_timeout", "heartbeat_timeout", "retry_policy", "priority",
		"start_delay", "input", "header", "search_attributes", "user_metadata", "id_reuse_policy", "id_conflict_policy",
	}, set)

	// Copying the validated request back to the input preserves it.
	roundTrip := proto.CloneOf(req)
	applyNormalizedStartRequest(frontendReq, roundTrip)
	protorequire.ProtoEqual(t, req, roundTrip)
}

func TestTerminateActivityExecutionProcessor(t *testing.T) {
	t.Parallel()
	processorCtx := newTestProcessorContext()
	newRequest := func() *activitypb.TerminateActivityRequest {
		return &activitypb.TerminateActivityRequest{
			ActivityId: defaultActivityID,
			RunId:      "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
			Reason:     "terminated by test",
		}
	}

	t.Run("routes by activity ID", func(t *testing.T) {
		t.Parallel()
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, newRequest())
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
	})

	t.Run("not gated by the internal operations setting", func(t *testing.T) {
		t.Parallel()
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, false)}
		_, err := processor.ProcessInput(processorCtx, newRequest())
		require.NoError(t, err)
	})

	t.Run("standalone activities disabled", func(t *testing.T) {
		t.Parallel()
		validator := newTestStartRequestValidator(t, true)
		validator.config.Enabled = func(string) bool { return false }
		processor := terminateActivityExecutionProcessor{validator: validator}
		_, err := processor.ProcessInput(processorCtx, newRequest())
		require.ErrorIs(t, err, ErrStandaloneActivityDisabled)
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.TerminateActivityRequest)
		enabled bool
		wantErr string
	}{
		{
			name:    "missing run ID",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityRequest) { r.RunId = "" },
			wantErr: "RunId is required",
		},
		{
			name:    "invalid run ID",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityRequest) { r.RunId = "not-a-uuid" },
			wantErr: "invalid run id",
		},
		{
			name:    "missing activity ID",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityRequest) { r.ActivityId = "" },
			wantErr: "activity ID is required",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := newRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("empty request", func(t *testing.T) {
		t.Parallel()
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(processorCtx, nil)
		require.ErrorContains(t, err, "Request is empty")
	})
}

func TestInternalOperationToken(t *testing.T) {
	t.Parallel()

	t.Run("round trip", func(t *testing.T) {
		t.Parallel()
		want := &activitypb.InternalOperationToken{NamespaceId: "ns-id", ActivityId: defaultActivityID, RunId: "run-id", RequestId: "request-id"}
		token, err := encodeInternalOperationToken(want)
		require.NoError(t, err)
		decoded, err := decodeInternalOperationToken(token, "ns-id")
		require.NoError(t, err)
		protorequire.ProtoEqual(t, want, decoded)
	})

	t.Run("length is bounded by the namespace ID, activity ID and request ID lengths", func(t *testing.T) {
		t.Parallel()
		// Characters that JSON would escape take one byte each in the proto encoding.
		want := &activitypb.InternalOperationToken{
			NamespaceId: "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5f",
			ActivityId:  strings.Repeat("&", defaultMaxIDLengthLimit),
			RunId:       "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
			RequestId:   strings.Repeat("&", defaultMaxIDLengthLimit),
		}
		token, err := encodeInternalOperationToken(want)
		require.NoError(t, err)
		require.Len(t, token, len(`{"v":1,"d":""}`)+base64.URLEncoding.EncodedLen(proto.Size(want)))
		// Within the caller's default operation token limit (4,096 bytes).
		require.Less(t, len(token), 3000)
		decoded, err := decodeInternalOperationToken(token, want.GetNamespaceId())
		require.NoError(t, err)
		protorequire.ProtoEqual(t, want, decoded)
	})

	envelope := func(version int, msg *activitypb.InternalOperationToken) string {
		b, err := proto.Marshal(msg)
		require.NoError(t, err)
		return fmt.Sprintf(`{"v":%d,"d":%q}`, version, base64.URLEncoding.EncodeToString(b))
	}
	for _, tc := range []struct {
		name    string
		token   string
		wantErr string
	}{
		{name: "not JSON", token: "not a token", wantErr: "failed to decode"},
		{name: "unknown version", token: envelope(2, &activitypb.InternalOperationToken{NamespaceId: "ns-id", ActivityId: "a", RunId: "r", RequestId: "q"}), wantErr: "unsupported operation token version 2"},
		{name: "not base64", token: `{"v":1,"d":"!!"}`, wantErr: "failed to decode"},
		{name: "not a proto", token: `{"v":1,"d":"` + base64.URLEncoding.EncodeToString([]byte{0xff}) + `"}`, wantErr: "failed to decode"},
		{name: "missing namespace ID", token: envelope(1, &activitypb.InternalOperationToken{ActivityId: "a", RunId: "r", RequestId: "q"}), wantErr: "missing the namespace ID, activity ID, run ID or request ID"},
		{name: "missing run ID", token: envelope(1, &activitypb.InternalOperationToken{NamespaceId: "ns-id", ActivityId: "a", RequestId: "q"}), wantErr: "missing the namespace ID, activity ID, run ID or request ID"},
		{name: "missing activity ID", token: envelope(1, &activitypb.InternalOperationToken{NamespaceId: "ns-id", RunId: "r", RequestId: "q"}), wantErr: "missing the namespace ID, activity ID, run ID or request ID"},
		{name: "missing request ID", token: envelope(1, &activitypb.InternalOperationToken{NamespaceId: "ns-id", ActivityId: "a", RunId: "r"}), wantErr: "missing the namespace ID, activity ID, run ID or request ID"},
		{name: "other namespace", token: envelope(1, &activitypb.InternalOperationToken{NamespaceId: "other-ns-id", ActivityId: "a", RunId: "r", RequestId: "q"}), wantErr: "not valid in this namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := decodeInternalOperationToken(tc.token, "ns-id")
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// testOperationNamespace is the namespace of the activities newStartTestHandler's engine creates.
var testOperationNamespace = namespace.NewLocalNamespaceForTest(
	&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "namespace"}, nil, "active")

// newCallbackToken returns a callback token, as the server generates it for a CHASM caller.
func newCallbackToken(t *testing.T, namespaceID string, archetypeID chasm.ArchetypeID, businessID string) string {
	t.Helper()
	ref, err := proto.Marshal(&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  businessID,
		ArchetypeId: uint32(archetypeID),
	})
	require.NoError(t, err)
	token, err := commonnexus.NewCallbackTokenGenerator().Tokenize(&tokenspb.NexusOperationCompletion{
		ComponentRef: ref,
		RequestId:    "caller-request-id",
	})
	require.NoError(t, err)
	return token
}

// testCallerArchetypeID is the archetype of a CHASM caller that isn't a schedule.
const testCallerArchetypeID = chasm.ArchetypeID(12345)

// newTestStartOptions returns the Nexus start options of a caller that isn't a schedule.
func newTestStartOptions(t *testing.T, requestID string) nexus.StartOperationOptions {
	return nexus.StartOperationOptions{
		RequestID:   requestID,
		CallbackURL: commonnexus.SystemCallbackURL,
		CallbackHeader: nexus.Header{
			commonnexus.CallbackTokenHeader: newCallbackToken(t, "namespace-id", testCallerArchetypeID, "caller-id"),
		},
	}
}

// newTestOperationRequest returns a processed start operation input, as the operation handler receives it.
func newTestOperationRequest() *activitypb.StartActivityRequest {
	return &activitypb.StartActivityRequest{
		ActivityId:   "activity-id",
		ActivityType: &commonpb.ActivityType{Name: "activity-type"},
		Options: &apiactivitypb.ActivityOptions{
			TaskQueue:           &taskqueuepb.TaskQueue{Name: "activity-task-queue"},
			StartToCloseTimeout: durationpb.New(time.Minute),
		},
		IdReusePolicy:    enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		IdConflictPolicy: enumspb.ACTIVITY_ID_CONFLICT_POLICY_FAIL,
	}
}

func startInternalOperation(
	ctx context.Context,
	op *startActivityExecutionOperation,
	req *activitypb.StartActivityRequest,
	options nexus.StartOperationOptions,
) (*nexus.HandlerStartOperationResultAsync, []nexus.Link, error) {
	ctx = nexus.WithHandlerContext(ctx, nexus.HandlerInfo{
		Service:   InternalNexusService.ServiceName,
		Operation: op.Name(),
		Header:    nexus.Header{},
	})
	result, err := op.Start(ctx, req, options)
	if err != nil {
		return nil, nil, err
	}
	async, ok := result.(*nexus.HandlerStartOperationResultAsync)
	if !ok {
		return nil, nil, &unexpectedResultError{result: result}
	}
	return async, nexus.HandlerLinks(ctx), nil
}

type unexpectedResultError struct{ result any }

func (e *unexpectedResultError) Error() string { return "unexpected operation result type" }

// readTestActivity reads the activity newStartTestHandler's engine created.
func readTestActivity[T any](ctx context.Context, t *testing.T, read func(*Activity, chasm.Context) T) T {
	t.Helper()
	ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{NamespaceID: "namespace-id", BusinessID: "activity-id"})
	v, err := chasm.ReadComponent(ctx, ref, func(a *Activity, ctx chasm.Context, _ any) (T, error) {
		return read(a, ctx), nil
	}, nil)
	require.NoError(t, err)
	return v
}

func TestStartActivityExecutionOperation(t *testing.T) {
	t.Parallel()

	newOperation := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		return &startActivityExecutionOperation{handler: h}, chasm.WithNexusOperationNamespace(ctx, testOperationNamespace)
	}

	t.Run("starts asynchronously with the Nexus request's transport data", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		options := newTestStartOptions(t, "request-1")
		options.Links = []nexus.Link{newCallerLink("caller-workflow-id")}

		result, links, err := startInternalOperation(ctx, op, newTestOperationRequest(), options)
		require.NoError(t, err)
		require.Equal(t, 1, callbackCount(ctx, t))

		// The unit test engine doesn't assign run IDs, so parse without decodeInternalOperationToken's checks.
		// Functional tests cover the run ID.
		token, err := parseInternalOperationToken(result.OperationToken)
		require.NoError(t, err)
		require.Equal(t, "activity-id", token.GetActivityId())
		require.Equal(t, "request-1", token.GetRequestId())
		require.Equal(t, "namespace-id", token.GetNamespaceId())

		// The handler links to the run it started.
		require.Equal(t, []nexus.Link{commonnexus.ConvertLinkActivityToNexusLink(&commonpb.Link_Activity{
			Namespace:  "namespace",
			ActivityId: "activity-id",
			RunId:      token.GetRunId(),
		})}, links)

		// The activity records the caller's links and the operation's serialization context.
		activityLinks := readTestActivity(ctx, t, func(a *Activity, ctx chasm.Context) []*commonpb.Link {
			return ctx.Links(a)
		})
		require.Len(t, activityLinks, 1)
		require.Equal(t, "caller-workflow-id", activityLinks[0].GetWorkflowEvent().GetWorkflowId())
		serializationContext := readTestActivity(ctx, t, func(a *Activity, ctx chasm.Context) *nexuspb.PropagatedSerializationContext {
			return a.RequestData.Get(ctx).GetPropagatedNexusSerializationContext()
		})
		protorequire.ProtoEqual(t, &nexuspb.PropagatedSerializationContext{
			Endpoint:  commonnexus.SystemEndpoint,
			Service:   InternalNexusService.ServiceName,
			Operation: InternalNexusService.StartActivityExecution.Name(),
		}, serializationContext)
	})

	t.Run("a retry with the same request ID returns the same run without attaching again", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)

		first, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), newTestStartOptions(t, "request-1"))
		require.NoError(t, err)
		retry, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), newTestStartOptions(t, "request-1"))
		require.NoError(t, err)
		require.Equal(t, first.OperationToken, retry.OperationToken)
		require.Equal(t, 1, callbackCount(ctx, t))
	})

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, false)

		_, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), newTestStartOptions(t, "request-1"))
		require.ErrorIs(t, err, ErrInternalNexusOperationsDisabled)
	})

	t.Run("requires the namespace in the context", func(t *testing.T) {
		t.Parallel()
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return true }
		op := &startActivityExecutionOperation{handler: h}
		_, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), newTestStartOptions(t, "request-1"))
		require.ErrorContains(t, err, "namespace not set")
	})

	t.Run("rejects a callback token for another namespace", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		options := newTestStartOptions(t, "request-1")
		options.CallbackHeader = nexus.Header{
			commonnexus.CallbackTokenHeader: newCallbackToken(t, "other-namespace-id", testCallerArchetypeID, "caller-id"),
		}
		_, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), options)
		require.ErrorContains(t, err, "callback token is for another namespace")
	})
}

func TestStartActivityExecutionOperationSchedulerExtension(t *testing.T) {
	t.Parallel()

	ext := &activitypb.SchedulerExtension{
		ScheduleId:           "schedule-id",
		ScheduledTime:        timestamppb.New(time.Unix(1_700_000_000, 0)),
		LastCompletionResult: payloads.EncodeString("last result"),
		ContinuedFailure:     &failurepb.Failure{Message: "last failure"},
	}
	newRequest := func() *activitypb.StartActivityRequest {
		req := newTestOperationRequest()
		req.SchedulerExtension = proto.CloneOf(ext)
		return req
	}
	optionsFrom := func(t *testing.T, archetypeID chasm.ArchetypeID, businessID string) nexus.StartOperationOptions {
		return nexus.StartOperationOptions{
			RequestID:   "request-1",
			CallbackURL: commonnexus.SystemCallbackURL,
			CallbackHeader: nexus.Header{
				commonnexus.CallbackTokenHeader: newCallbackToken(t, "namespace-id", archetypeID, businessID),
			},
		}
	}
	newOperation := func(t *testing.T) (*startActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return true }
		return &startActivityExecutionOperation{handler: h}, chasm.WithNexusOperationNamespace(ctx, testOperationNamespace)
	}

	t.Run("the schedule it names can set it", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t)
		_, _, err := startInternalOperation(ctx, op, newRequest(), optionsFrom(t, chasm.SchedulerArchetypeID, "schedule-id"))
		require.NoError(t, err)
		stored := readTestActivity(ctx, t, func(a *Activity, ctx chasm.Context) *activitypb.SchedulerExtension {
			return a.RequestData.Get(ctx).GetSchedulerExtension()
		})
		protorequire.ProtoEqual(t, ext, stored)
	})

	for name, options := range map[string]func(t *testing.T) nexus.StartOperationOptions{
		"another schedule": func(t *testing.T) nexus.StartOperationOptions {
			return optionsFrom(t, chasm.SchedulerArchetypeID, "other-schedule-id")
		},
		"a caller that isn't a schedule": func(t *testing.T) nexus.StartOperationOptions {
			return optionsFrom(t, testCallerArchetypeID, "schedule-id")
		},
		"a caller without a callback token": func(*testing.T) nexus.StartOperationOptions {
			return nexus.StartOperationOptions{RequestID: "request-1"}
		},
	} {
		t.Run("rejected from "+name, func(t *testing.T) {
			t.Parallel()
			op, ctx := newOperation(t)
			_, _, err := startInternalOperation(ctx, op, newRequest(), options(t))
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, "SchedulerExtension can only be set by the schedule it names")
		})
	}
}

func TestCallerIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		header nexus.Header
		want   string
	}{
		{
			name:   "schedule",
			header: nexus.Header{commonnexus.CallbackTokenHeader: newCallbackToken(t, "namespace-id", chasm.SchedulerArchetypeID, "schedule-id")},
			want:   "temporal-scheduler-namespace-schedule-id",
		},
		{
			name:   "header key in lower case",
			header: nexus.Header{strings.ToLower(commonnexus.CallbackTokenHeader): newCallbackToken(t, "namespace-id", chasm.SchedulerArchetypeID, "schedule-id")},
			want:   "temporal-scheduler-namespace-schedule-id",
		},
		{
			name:   "other CHASM caller",
			header: nexus.Header{commonnexus.CallbackTokenHeader: newCallbackToken(t, "namespace-id", testCallerArchetypeID, "caller-id")},
			want:   "",
		},
		{name: "no callback token", header: nexus.Header{}, want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			caller, ok, err := callerFromCallbackHeader("namespace-id", tc.header)
			require.NoError(t, err)
			require.Equal(t, tc.want, callerIdentity(testOperationNamespace, caller, ok))
		})
	}

	t.Run("malformed callback token", func(t *testing.T) {
		t.Parallel()
		_, _, err := callerFromCallbackHeader("namespace-id", nexus.Header{commonnexus.CallbackTokenHeader: "not a token"})
		var invalidArgument *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgument)
	})
}

func TestTerminateActivityExecutionOperation(t *testing.T) {
	t.Parallel()

	newOperations := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, *terminateActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		ctx = chasm.WithNexusOperationNamespace(ctx, testOperationNamespace)
		return &startActivityExecutionOperation{handler: h}, &terminateActivityExecutionOperation{handler: h}, ctx
	}
	request := &activitypb.TerminateActivityRequest{ActivityId: "activity-id", Reason: "terminated by test"}
	terminateOptions := func(t *testing.T) nexus.StartOperationOptions {
		return nexus.StartOperationOptions{
			RequestID:   "terminate-request-id",
			CallbackURL: commonnexus.SystemCallbackURL,
			CallbackHeader: nexus.Header{
				commonnexus.CallbackTokenHeader: newCallbackToken(t, "namespace-id", chasm.SchedulerArchetypeID, "schedule-id"),
			},
		}
	}

	t.Run("terminates synchronously", func(t *testing.T) {
		t.Parallel()
		start, terminate, ctx := newOperations(t, true)
		_, _, err := startInternalOperation(ctx, start, newTestOperationRequest(), newTestStartOptions(t, "start-request-id"))
		require.NoError(t, err)

		result, err := terminate.Start(ctx, request, terminateOptions(t))
		require.NoError(t, err)
		require.IsType(t, &nexus.HandlerStartOperationResultSync[*activitypb.TerminateActivityResponse]{}, result)
		status := readTestActivity(ctx, t, func(a *Activity, _ chasm.Context) activitypb.ActivityExecutionStatus {
			return a.GetStatus()
		})
		require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED, status)

		// A retry with the same request ID is deduplicated.
		_, err = terminate.Start(ctx, request, terminateOptions(t))
		require.NoError(t, err)
	})

	t.Run("terminates after the internal operations are disabled", func(t *testing.T) {
		t.Parallel()
		start, terminate, ctx := newOperations(t, true)
		_, _, err := startInternalOperation(ctx, start, newTestOperationRequest(), newTestStartOptions(t, "start-request-id"))
		require.NoError(t, err)
		terminate.handler.config.EnableInternalNexusOperations = func(string) bool { return false }

		_, err = terminate.Start(ctx, request, terminateOptions(t))
		require.NoError(t, err)
		status := readTestActivity(ctx, t, func(a *Activity, _ chasm.Context) activitypb.ActivityExecutionStatus {
			return a.GetStatus()
		})
		require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED, status)
	})
}

func TestStartActivityExecutionOperationCancel(t *testing.T) {
	t.Parallel()

	newOperation := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		return &startActivityExecutionOperation{handler: h}, chasm.WithNexusOperationNamespace(ctx, testOperationNamespace)
	}
	// The unit test engine doesn't assign run IDs, so a valid token can't target a started run here; functional tests
	// cover canceling a running activity.
	tokenFor := func(t *testing.T, activityID string) string {
		token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
			NamespaceId: "namespace-id",
			ActivityId:  activityID,
			RunId:       "run-id",
			RequestId:   "start-request-id",
		})
		require.NoError(t, err)
		return token
	}

	t.Run("rejects an invalid token", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		err := op.Cancel(ctx, "not a token", nexus.CancelOperationOptions{})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	})

	t.Run("rejects a token from another namespace", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		_, _, err := startInternalOperation(ctx, op, newTestOperationRequest(), newTestStartOptions(t, "start-request-id"))
		require.NoError(t, err)

		otherNamespace := namespace.NewLocalNamespaceForTest(
			&persistencespb.NamespaceInfo{Id: "other-namespace-id", Name: "other-namespace"}, nil, "active")
		err = op.Cancel(chasm.WithNexusOperationNamespace(ctx, otherNamespace), tokenFor(t, "activity-id"), nexus.CancelOperationOptions{})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		require.ErrorContains(t, err, "invalid operation token")

		// The activity in the token's namespace is untouched.
		state := readTestActivity(ctx, t, func(a *Activity, ctx chasm.Context) activitypb.ActivityExecutionStatus {
			return a.GetStatus()
		})
		require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, state)
	})

	t.Run("a missing run counts as canceled", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		require.NoError(t, op.Cancel(ctx, tokenFor(t, "no-such-activity"), nexus.CancelOperationOptions{}))
	})

	t.Run("not gated by the internal operations setting", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, false)
		require.NoError(t, op.Cancel(ctx, tokenFor(t, "no-such-activity"), nexus.CancelOperationOptions{}))
	})

	t.Run("requires the namespace in the context", func(t *testing.T) {
		t.Parallel()
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return true }
		op := &startActivityExecutionOperation{handler: h}
		err := op.Cancel(ctx, tokenFor(t, "activity-id"), nexus.CancelOperationOptions{})
		require.ErrorContains(t, err, "namespace not set")
	})
}
