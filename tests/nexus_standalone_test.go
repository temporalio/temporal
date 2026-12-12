package tests

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	nexusoperationpb "go.temporal.io/api/nexusoperation/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type NexusStandaloneTestSuite struct {
	parallelsuite.Suite[*NexusStandaloneTestSuite]
}

func TestNexusStandaloneTestSuite(t *testing.T) {
	parallelsuite.Run(t, &NexusStandaloneTestSuite{})
}

func (s *NexusStandaloneTestSuite) newTestEnv(opts ...testcore.TestOption) *NexusTestEnv {
	return newNexusTestEnv(s.T(), true, append(
		opts,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(nexusoperation.Enabled, true),
	)...)
}

func (s *NexusStandaloneTestSuite) TestStartStandaloneNexusOperation() {
	s.Run("StartAndDescribe", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		// Ensure operation reaches STARTED on the first dispatch attempt.
		endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), nexustest.Handler{
			OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
			},
		})

		testInput := payload.EncodeString("test-input")
		testHeader := map[string]string{"test-key": "test-value"}
		testScheduleToCloseTimeout := 24 * time.Hour
		testScheduleToStartTimeout := 24 * time.Hour
		testStartToCloseTimeout := 24 * time.Hour
		testUserMetadata := &sdkpb.UserMetadata{
			Summary: payload.EncodeString("test-summary"),
			Details: payload.EncodeString("test-details"),
		}
		testSearchAttributes := &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				"CustomKeywordField": sadefs.MustEncodeValue("test-value", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			},
		}
		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:            "test-op",
			Endpoint:               endpointName,
			Input:                  testInput,
			NexusHeader:            testHeader,
			ScheduleToCloseTimeout: durationpb.New(testScheduleToCloseTimeout),
			ScheduleToStartTimeout: durationpb.New(testScheduleToStartTimeout),
			StartToCloseTimeout:    durationpb.New(testStartToCloseTimeout),
			UserMetadata:           testUserMetadata,
			SearchAttributes:       testSearchAttributes,
		})
		s.NoError(err)
		s.True(startResp.GetStarted())

		// Ensure the operation is in a stable STARTED state.
		pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, pollResp.GetWaitStage())
		s.ProtoEqual(&nexuspb.PropagatedSerializationContext{
			Endpoint:  endpointName,
			Service:   "test-service",
			Operation: "test-operation",
		}, pollResp.GetPropagatedNexusSerializationContext())

		for _, tc := range []struct {
			name  string
			runID string
		}{
			{name: "WithRunID", runID: startResp.RunId},
			{name: "WithEmptyRunID", runID: ""},
		} {
			s.Run(tc.name, func(s *NexusStandaloneTestSuite) {
				descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace:   env.Namespace().String(),
					OperationId: "test-op",
					RunId:       tc.runID,
				})
				s.NoError(err)
				s.Equal(startResp.RunId, descResp.RunId)

				info := descResp.GetInfo()
				s.ProtoEqual(&nexuspb.NexusOperationExecutionInfo{
					OperationId:            "test-op",
					RunId:                  startResp.RunId,
					Endpoint:               endpointName,
					Service:                "test-service",
					Operation:              "test-operation",
					Status:                 enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
					State:                  enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED,
					ScheduleToCloseTimeout: durationpb.New(testScheduleToCloseTimeout),
					ScheduleToStartTimeout: durationpb.New(testScheduleToStartTimeout),
					StartToCloseTimeout:    durationpb.New(testStartToCloseTimeout),
					NexusHeader:            testHeader,
					UserMetadata:           testUserMetadata,
					SearchAttributes:       testSearchAttributes,
					Attempt:                1,
				}, info, protorequire.IgnoreFields("state_transition_count", "state_size_bytes", "operation_token", "last_attempt_complete_time", "request_id", "schedule_time", "expiration_time", "execution_duration"))
				s.NotEmpty(descResp.GetLongPollToken())
				s.NotEmpty(info.GetRequestId())
				s.NotNil(info.GetScheduleTime())
				s.NotNil(info.GetExpirationTime())
				s.NotNil(info.GetExecutionDuration())
				s.NotEmpty(info.GetOperationToken())
				s.NotNil(info.GetLastAttemptCompleteTime())
				s.NotZero(info.GetStateSizeBytes())
			})
		}

		s.Run("IncludeInput", func(s *NexusStandaloneTestSuite) {
			descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:    env.Namespace().String(),
				OperationId:  "test-op",
				RunId:        startResp.RunId,
				IncludeInput: true,
			})
			s.NoError(err)
			protorequire.ProtoEqual(s.T(), testInput, descResp.GetInput())
		})
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "", // required field
		})
		s.Error(err)
		s.Contains(err.Error(), "operation_id is required")
	})

	s.Run("IDConflictPolicyFail", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		resp1, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			RequestId:   "first-request-id",
		})
		s.NoError(err)

		// Second start with different request ID should fail.
		_, err = s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			RequestId:   "different-request-id",
		})
		s.Error(err)
		var alreadyStartedErr *serviceerror.NexusOperationExecutionAlreadyStarted
		s.ErrorAs(err, &alreadyStartedErr)
		s.ErrorContains(err, "nexus operation execution already started")
		s.Equal(resp1.RunId, alreadyStartedErr.RunId)
		s.Equal("first-request-id", alreadyStartedErr.StartRequestId)

		// Second start with same request ID should return existing run.
		resp2, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			RequestId:   "first-request-id",
		})
		s.NoError(err)
		s.Equal(resp1.RunId, resp2.RunId)
		s.False(resp2.GetStarted())
	})

	s.Run("IDConflictPolicyUseExisting", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createAsyncEndpoint(s.Context(), s.T())
		otherEndpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		resp1, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		resp2, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:      "test-op",
			Endpoint:         endpointName,
			RequestId:        "different-request-id",
			IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		})
		s.NoError(err)
		s.Equal(resp1.RunId, resp2.RunId)
		s.False(resp2.GetStarted())

		resp3, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:      "test-op",
			Endpoint:         otherEndpointName,
			Service:          "different-service",
			Operation:        "different-operation",
			RequestId:        "third-request-id",
			IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		})
		s.NoError(err)
		s.Equal(resp1.RunId, resp3.RunId)
		s.False(resp3.GetStarted())

		pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       resp1.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, pollResp.GetWaitStage())
		s.ProtoEqual(&nexuspb.PropagatedSerializationContext{
			Endpoint:  endpointName,
			Service:   "test-service",
			Operation: "test-operation",
		}, pollResp.GetPropagatedNexusSerializationContext())
	})
}

// standaloneNexusTestLink returns a new workflow event link.
func standaloneNexusTestLink(env *NexusTestEnv, workflowID string) *commonpb.Link {
	return &commonpb.Link{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  env.Namespace().String(),
				WorkflowId: workflowID,
				RunId:      "wf-run-id",
				Reference: &commonpb.Link_WorkflowEvent_EventRef{
					EventRef: &commonpb.Link_WorkflowEvent_EventReference{
						EventId:   1,
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					},
				},
			},
		},
	}
}

// TestStandaloneNexusOperationLinks covers links a caller attaches to a standalone Nexus operation,
// on start and via on_conflict_options, along with the limits enforced on both paths.
func (s *NexusStandaloneTestSuite) TestStandaloneNexusOperationLinks() {
	ctx := context.Background()
	env := s.newTestEnv()

	// The async operation remains STARTED, so it remains open for on-conflict attaches.
	endpointName := env.createAsyncEndpoint(ctx, s.T())

	// Calls Describe- and returns the attached links.
	describeLinks := func(s *NexusStandaloneTestSuite, operationID string) []*commonpb.Link {
		t := s.T()
		t.Helper()
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(
			ctx,
			&workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: operationID,
			})
		require.NoError(t, err)
		return descResp.GetInfo().GetLinks()
	}

	s.Run("AttachedOnStart", func(s *NexusStandaloneTestSuite) {
		t := s.T()
		operationID := uuid.NewString()
		links := []*commonpb.Link{
			standaloneNexusTestLink(env, "start-wf-1"),
			standaloneNexusTestLink(env, "start-wf-2"),
		}

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: operationID,
			Endpoint:    endpointName,
			Links:       links,
		})
		s.NoError(err)
		s.True(startResp.GetStarted())

		gotLinks := describeLinks(s, operationID)
		protorequire.ProtoSliceEqual(t, links, gotLinks)
	})

	s.Run("AttachLinksOnConflictMergesLinks", func(s *NexusStandaloneTestSuite) {
		t := s.T()
		operationID := uuid.NewString()
		firstLink := standaloneNexusTestLink(env, "merge-wf-1")
		secondLink := standaloneNexusTestLink(env, "merge-wf-2")

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: operationID,
			Endpoint:    endpointName,
			RequestId:   "first-request",
			Links:       []*commonpb.Link{firstLink},
		})
		s.NoError(err)
		s.True(startResp.GetStarted())

		// Call Start again with the same operation ID, with the conflict policy to
		// use the existing SANO but attach links.
		attachReq := &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:      operationID,
			Endpoint:         endpointName,
			RequestId:        "second-request",
			Links:            []*commonpb.Link{secondLink},
			IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
			OnConflictOptions: &nexusoperationpb.OnConflictOptions{
				AttachLinks: true,
			},
		}
		attachResp, err := s.startNexusOperation(env, attachReq)
		s.NoError(err)
		s.False(attachResp.GetStarted())
		s.Equal(startResp.GetRunId(), attachResp.GetRunId())

		expected := []*commonpb.Link{firstLink, secondLink}
		// Links are stored per request ID, so their relative order is non-deterministic.
		gotLinks := describeLinks(s, operationID)
		protorequire.ProtoElementsMatch(t, expected, gotLinks)

		// Replaying the same request must not duplicate the links it already attached.
		_, err = s.startNexusOperation(env, attachReq)
		s.NoError(err)
		gotLinks = describeLinks(s, operationID)
		protorequire.ProtoElementsMatch(t, expected, gotLinks)
	})

	s.Run("LinksIgnoredOnConflictWithoutAttachLinks", func(s *NexusStandaloneTestSuite) {
		t := s.T()
		operationID := uuid.NewString()
		firstLink := standaloneNexusTestLink(env, "ignored-wf-1")

		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: operationID,
			Endpoint:    endpointName,
			RequestId:   "first-request",
			Links:       []*commonpb.Link{firstLink},
		})
		s.NoError(err)

		_, err = s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:      operationID,
			Endpoint:         endpointName,
			RequestId:        "second-request",
			Links:            []*commonpb.Link{standaloneNexusTestLink(env, "ignored-wf-2")},
			IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
			// attach_links intentionally omitted — the second request's links must be dropped.
		})
		s.NoError(err)

		gotLinks := describeLinks(s, operationID)
		protorequire.ProtoSliceEqual(t, []*commonpb.Link{firstLink}, gotLinks)
	})

	// The per-request and per-execution link caps are covered by unit tests
	// TestNewStandaloneOperationAttachesLinks and TestOperationAttachLinks.
}

func (s *NexusStandaloneTestSuite) TestStartRetryAfterLinkLimitReduced() {
	s.T().Skip("Known issue: candidate link validation runs before request-ID deduplication")

	for _, tc := range []struct {
		name              string
		onConflictOptions *nexusoperationpb.OnConflictOptions
	}{
		{name: "WithoutOnConflictOptions"},
		{
			name: "AttachLinksOnConflict",
			onConflictOptions: &nexusoperationpb.OnConflictOptions{
				AttachRequestId: true,
				AttachLinks:     true,
			},
		},
	} {
		s.Run(tc.name, func(s *NexusStandaloneTestSuite) {
			t := s.T()
			ctx := s.Context()
			env := s.newTestEnv(testcore.WithDynamicConfig(dynamicconfig.MaxLinksPerComponent, 2))
			req := &workflowservice.StartNexusOperationExecutionRequest{
				OperationId:      env.Tv().Any().String(),
				Endpoint:         env.createAsyncEndpoint(ctx, t),
				RequestId:        env.Tv().RequestID(),
				IdConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
				Links: []*commonpb.Link{
					standaloneNexusTestLink(env, "retry-wf-1"),
					standaloneNexusTestLink(env, "retry-wf-2"),
				},
				OnConflictOptions: tc.onConflictOptions,
			}
			firstResp, err := env.startNexusOperation(ctx, req)
			require.NoError(t, err)
			require.True(t, firstResp.GetStarted())
			expectedRetry := &workflowservice.StartNexusOperationExecutionResponse{RunId: firstResp.GetRunId()}

			// A retry succeeds before the limit changes.
			retryResp, err := env.startNexusOperation(ctx, req)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, expectedRetry, retryResp)

			restoreLimit := env.OverrideDynamicConfig(dynamicconfig.MaxLinksPerComponent, 1)
			defer restoreLimit()

			// A lower link limit must not reject work already accepted under this request ID.
			retryResp, err = env.startNexusOperation(ctx, req)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, expectedRetry, retryResp)

			describeResp := env.describeNexusOperation(ctx, t, req.GetOperationId())
			protorequire.ProtoElementsMatch(t, req.GetLinks(), describeResp.GetInfo().GetLinks())
		})
	}
}

func (s *NexusStandaloneTestSuite) TestDescribeStandaloneNexusOperation() {
	s.Run("NotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "does-not-exist",
		})
		var notFound *serviceerror.NotFound
		s.ErrorAs(err, &notFound)
		s.Equal("operation not found for ID: does-not-exist", notFound.Error())
	})

	s.Run("LongPollStateChange", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Obtain longpoll token.
		firstResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		s.NotEmpty(firstResp.GetLongPollToken())
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, firstResp.GetInfo().GetStatus())

		// Start polling.
		type describeResult struct {
			resp *workflowservice.DescribeNexusOperationExecutionResponse
			err  error
		}
		describeResultCh := make(chan describeResult, 1)

		pollCtx, cancel := context.WithCancel(s.Context())
		defer cancel()
		s.Go(func(s *NexusStandaloneTestSuite) {
			resp, err := env.FrontendClient().DescribeNexusOperationExecution(pollCtx, &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:      env.Namespace().String(),
				OperationId:    "test-op",
				RunId:          startResp.RunId,
				IncludeOutcome: true,
				LongPollToken:  firstResp.GetLongPollToken(),
			})
			s.Snd(describeResultCh, describeResult{resp: resp, err: err})
		})

		// Wait 1s to ensure the poll is still active.
		select {
		case result := <-describeResultCh:
			s.NoError(result.err)
			s.FailNow("DescribeNexusOperationExecution returned before the state changed")
		case <-time.After(1 * time.Second):
		}

		// Terminate the operation.
		terminateErrCh := make(chan error, 1)
		s.Go(func(s *NexusStandaloneTestSuite) {
			_, err := env.FrontendClient().TerminateNexusOperationExecution(pollCtx, &workflowservice.TerminateNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
				Reason:      "test termination",
			})
			s.Snd(terminateErrCh, err)
		})

		s.NoError(s.Rcv(terminateErrCh))

		// Verify the longpoll result.
		result := s.Rcv(describeResultCh)
		s.NoError(result.err)
		longPollResp := result.resp

		s.Equal(startResp.RunId, longPollResp.GetRunId())
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, longPollResp.GetInfo().GetStatus())
		s.Greater(longPollResp.GetInfo().GetStateTransitionCount(), firstResp.GetInfo().GetStateTransitionCount())
	})

	s.Run("LongPollTimeoutReturnsEmptyResponse", func(s *NexusStandaloneTestSuite) {
		// The timeout imposed by the server is essentially
		// Min(CallerTimeout - LongPollBuffer, LongPollTimeout).
		for _, tc := range []struct {
			name      string
			setup     func(*NexusTestEnv)
			callerCtx func(*NexusTestEnv) (context.Context, context.CancelFunc)
		}{
			{
				name: "LongPollTimeoutExpiresBeforeCallerDeadline",
				setup: func(env *NexusTestEnv) {
					env.OverrideDynamicConfig(nexusoperation.LongPollTimeout, 10*time.Millisecond)
				},
				callerCtx: func(env *NexusTestEnv) (context.Context, context.CancelFunc) {
					return context.WithTimeout(s.Context(), 9999*time.Millisecond)
				},
			},
			{
				name: "LongPollTimeoutExpiresWithoutCallerDeadline",
				setup: func(env *NexusTestEnv) {
					env.OverrideDynamicConfig(nexusoperation.LongPollTimeout, 10*time.Millisecond)
				},
				callerCtx: func(env *NexusTestEnv) (context.Context, context.CancelFunc) {
					return s.Context(), func() {}
				},
			},
			{
				name: "LongPollBufferForcesResponse",
				setup: func(env *NexusTestEnv) {
					env.OverrideDynamicConfig(nexusoperation.LongPollBuffer, common.DefaultLongPollTimeout-time.Second)
				},
				callerCtx: func(env *NexusTestEnv) (context.Context, context.CancelFunc) {
					return s.Context(), func() {}
				},
			},
		} {
			env := s.newTestEnv()
			endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), nexustest.Handler{
				OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
					return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
				},
			})

			startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId: "test-op",
				Endpoint:    endpointName,
			})
			s.NoError(err)

			// Ensure the operation is in a stable STARTED state.
			_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
				WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
			})
			s.NoError(err)

			firstResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
			})
			s.NoError(err)
			s.NotEmpty(firstResp.GetLongPollToken())

			tc.setup(env)
			ctx, cancel := tc.callerCtx(env)

			startTime := time.Now()
			longPollResp, err := env.FrontendClient().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:     env.Namespace().String(),
				OperationId:   "test-op",
				RunId:         startResp.RunId,
				LongPollToken: firstResp.GetLongPollToken(),
			})
			cancel()
			s.NoError(err, tc.name)
			s.Less(time.Since(startTime), 5*time.Second, "%s took too long to timeout", tc.name)
			s.True(proto.Equal(&workflowservice.DescribeNexusOperationExecutionResponse{}, longPollResp), tc.name)
		}
	})

	s.Run("IncludeOutcome_Success", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
		endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()
		expectedResult := payload.EncodeString("successful result")
		handlerLink := &commonpb.Link_WorkflowEvent{
			Namespace:  env.Namespace().String(),
			WorkflowId: "handler-workflow",
			RunId:      "handler-run-id",
			Reference: &commonpb.Link_WorkflowEvent_EventRef{
				EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventId:   7,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				},
			},
		}

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		pollerErrCh := make(chan error, 1)
		pollCtx, cancel := context.WithCancel(s.Context())
		defer cancel()
		s.Go(func(s *NexusStandaloneTestSuite) {
			task, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
				Namespace: env.Namespace().String(),
				Identity:  "test-worker",
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: taskQueue,
					Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
				},
			})
			if err != nil {
				s.Snd(pollerErrCh, err)
				return
			}
			expectedLink := commonnexus.ConvertLinkNexusOperationToNexusLink(&commonpb.Link_NexusOperation{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
			})
			startRequest := task.GetRequest().GetStartOperation()
			if len(startRequest.GetLinks()) != 1 {
				s.Snd(pollerErrCh, fmt.Errorf("expected 1 link, got %d", len(startRequest.GetLinks())))
				return
			}
			if startRequest.GetLinks()[0].GetUrl() != expectedLink.URL.String() {
				s.Snd(pollerErrCh, fmt.Errorf("unexpected link url: got %q want %q", startRequest.GetLinks()[0].GetUrl(), expectedLink.URL.String()))
				return
			}
			if startRequest.GetLinks()[0].GetType() != expectedLink.Type {
				s.Snd(pollerErrCh, fmt.Errorf("unexpected link type: got %q want %q", startRequest.GetLinks()[0].GetType(), expectedLink.Type))
				return
			}

			_, err = env.FrontendClient().RespondNexusTaskCompleted(pollCtx, &workflowservice.RespondNexusTaskCompletedRequest{
				Namespace: env.Namespace().String(),
				Identity:  "test-worker",
				TaskToken: task.GetTaskToken(),
				Response: &nexuspb.Response{
					Variant: &nexuspb.Response_StartOperation{
						StartOperation: &nexuspb.StartOperationResponse{
							Variant: &nexuspb.StartOperationResponse_SyncSuccess{
								SyncSuccess: &nexuspb.StartOperationResponse_Sync{
									Payload: expectedResult,
									Links: commonnexus.ConvertLinksToProto([]nexus.Link{
										commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink),
									}),
								},
							},
						},
					},
				},
			})
			s.Snd(pollerErrCh, err)
		})

		s.EventuallyWithT(func(t *assert.CollectT) {
			descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:      env.Namespace().String(),
				OperationId:    "test-op",
				RunId:          startResp.RunId,
				IncludeOutcome: true,
			})
			require.NoError(t, err)
			require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, descResp.GetInfo().GetStatus())
			protorequire.ProtoEqual(t, expectedResult, descResp.GetResult())
			protorequire.ProtoSliceEqual(t, []*commonpb.Link{
				{
					Variant: &commonpb.Link_WorkflowEvent_{
						WorkflowEvent: handlerLink,
					},
				},
			}, descResp.GetInfo().GetLinks())

			pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
				WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
			})
			require.NoError(t, err)
			protorequire.ProtoEqual(t, expectedResult, pollResp.GetResult())
			protorequire.ProtoEqual(t, &nexuspb.PropagatedSerializationContext{
				Endpoint:  endpointName,
				Service:   "test-service",
				Operation: "test-operation",
			}, pollResp.GetPropagatedNexusSerializationContext())
		}, 10*time.Second, 100*time.Millisecond)

		s.NoError(s.Rcv(pollerErrCh))
	})

	s.Run("IncludeOutcome_Failure", func(s *NexusStandaloneTestSuite) {
		// TODO: Add canceled last-attempt-failure coverage here once standalone cancellation tasks
		// can be completed through the public Nexus task APIs.

		s.Run("ScheduleToStartTimeout", func(s *NexusStandaloneTestSuite) {
			env := s.newTestEnv()
			taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
			endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()

			startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId:            "test-op",
				Endpoint:               endpointName,
				ScheduleToStartTimeout: durationpb.New(2 * time.Second),
			})
			s.NoError(err)

			s.EventuallyWithT(func(t *assert.CollectT) {
				descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace:      env.Namespace().String(),
					OperationId:    "test-op",
					RunId:          startResp.RunId,
					IncludeOutcome: true,
				})
				require.NoError(t, err)
				require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT, descResp.GetInfo().GetStatus())
				protorequire.ProtoEqual(t, &failurepb.Failure{
					Message: "operation timed out",
					FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
						TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
							TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
						},
					},
				}, descResp.GetFailure())

				pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
					Namespace:   env.Namespace().String(),
					OperationId: "test-op",
					RunId:       startResp.RunId,
					WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
				})
				require.NoError(t, err)
				protorequire.ProtoEqual(t, &failurepb.Failure{
					Message: "operation timed out",
					FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
						TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
							TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
						},
					},
				}, pollResp.GetFailure())
			}, 10*time.Second, 100*time.Millisecond)
		})

		s.Run("ScheduleToCloseTimeout_BeforeStart", func(s *NexusStandaloneTestSuite) {
			env := s.newTestEnv()
			taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
			endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()

			startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId:            "test-op",
				Endpoint:               endpointName,
				ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
			})
			s.NoError(err)

			s.EventuallyWithT(func(t *assert.CollectT) {
				descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace:      env.Namespace().String(),
					OperationId:    "test-op",
					RunId:          startResp.RunId,
					IncludeOutcome: true,
				})
				require.NoError(t, err)
				require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT, descResp.GetInfo().GetStatus())
				protorequire.ProtoEqual(t, &failurepb.Failure{
					Message: "operation timed out",
					FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
						TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
							TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
						},
					},
				}, descResp.GetFailure())

				pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
					Namespace:   env.Namespace().String(),
					OperationId: "test-op",
					RunId:       startResp.RunId,
					WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
				})
				require.NoError(t, err)
				protorequire.ProtoEqual(t, &failurepb.Failure{
					Message: "operation timed out",
					FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
						TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
							TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
						},
					},
				}, pollResp.GetFailure())
			}, 10*time.Second, 100*time.Millisecond)
		})

		testCases := []struct {
			name          string
			setupReq      func(*workflowservice.StartNexusOperationExecutionRequest)
			respond       func(context.Context, *NexusTestEnv, *workflowservice.PollNexusTaskQueueResponse) error
			assertOutcome func(*assert.CollectT, *workflowservice.DescribeNexusOperationExecutionResponse, *workflowservice.PollNexusOperationExecutionResponse)
		}{
			{
				name: "StartToCloseTimeout",
				setupReq: func(req *workflowservice.StartNexusOperationExecutionRequest) {
					req.StartToCloseTimeout = durationpb.New(2 * time.Second)
				},
				respond: func(ctx context.Context, env *NexusTestEnv, task *workflowservice.PollNexusTaskQueueResponse) error {
					_, err := env.FrontendClient().RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{
						Namespace: env.Namespace().String(),
						Identity:  "test-worker",
						TaskToken: task.GetTaskToken(),
						Response: &nexuspb.Response{
							Variant: &nexuspb.Response_StartOperation{
								StartOperation: &nexuspb.StartOperationResponse{
									Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
										AsyncSuccess: &nexuspb.StartOperationResponse_Async{
											OperationToken: "test-operation-token",
										},
									},
								},
							},
						},
					})
					return err
				},
				assertOutcome: func(t *assert.CollectT, descResp *workflowservice.DescribeNexusOperationExecutionResponse, pollResp *workflowservice.PollNexusOperationExecutionResponse) {
					require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT, descResp.GetInfo().GetStatus())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
							},
						},
					}, descResp.GetFailure())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
							},
						},
					}, pollResp.GetFailure())
				},
			},
			{
				name: "ScheduleToCloseTimeout_AfterStart",
				setupReq: func(req *workflowservice.StartNexusOperationExecutionRequest) {
					req.ScheduleToCloseTimeout = durationpb.New(4 * time.Second)
				},
				respond: func(ctx context.Context, env *NexusTestEnv, task *workflowservice.PollNexusTaskQueueResponse) error {
					_, err := env.FrontendClient().RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{
						Namespace: env.Namespace().String(),
						Identity:  "test-worker",
						TaskToken: task.GetTaskToken(),
						Response: &nexuspb.Response{
							Variant: &nexuspb.Response_StartOperation{
								StartOperation: &nexuspb.StartOperationResponse{
									Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
										AsyncSuccess: &nexuspb.StartOperationResponse_Async{
											OperationToken: "test-operation-token",
										},
									},
								},
							},
						},
					})
					return err
				},
				assertOutcome: func(t *assert.CollectT, descResp *workflowservice.DescribeNexusOperationExecutionResponse, pollResp *workflowservice.PollNexusOperationExecutionResponse) {
					require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT, descResp.GetInfo().GetStatus())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
							},
						},
					}, descResp.GetFailure())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
							},
						},
					}, pollResp.GetFailure())
				},
			},
			{
				name: "TimeoutLastAttemptFailure",
				setupReq: func(req *workflowservice.StartNexusOperationExecutionRequest) {
					req.ScheduleToCloseTimeout = durationpb.New(4 * time.Second)
				},
				respond: func(ctx context.Context, env *NexusTestEnv, task *workflowservice.PollNexusTaskQueueResponse) error {
					_, err := env.FrontendClient().RespondNexusTaskFailed(ctx, &workflowservice.RespondNexusTaskFailedRequest{
						Namespace: env.Namespace().String(),
						Identity:  "test-worker",
						TaskToken: task.GetTaskToken(),
						Error: &nexuspb.HandlerError{
							ErrorType: string(nexus.HandlerErrorTypeInternal),
							Failure: &nexuspb.Failure{
								Message: "last attempt failure",
							},
						},
					})
					return err
				},
				assertOutcome: func(t *assert.CollectT, descResp *workflowservice.DescribeNexusOperationExecutionResponse, pollResp *workflowservice.PollNexusOperationExecutionResponse) {
					require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT, descResp.GetInfo().GetStatus())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
							},
						},
					}, descResp.GetFailure())
					protorequire.ProtoEqual(t, &failurepb.Failure{
						Message: "operation timed out",
						FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
							TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
								TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
							},
						},
					}, pollResp.GetFailure())
				},
			},
			{
				name: "TerminalFailure",
				respond: func(ctx context.Context, env *NexusTestEnv, task *workflowservice.PollNexusTaskQueueResponse) error {
					_, err := env.FrontendClient().RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{
						Namespace: env.Namespace().String(),
						Identity:  "test-worker",
						TaskToken: task.GetTaskToken(),
						Response: &nexuspb.Response{
							Variant: &nexuspb.Response_StartOperation{
								StartOperation: &nexuspb.StartOperationResponse{
									Variant: &nexuspb.StartOperationResponse_Failure{
										Failure: &failurepb.Failure{Message: "final failure"},
									},
								},
							},
						},
					})
					return err
				},
				assertOutcome: func(t *assert.CollectT, descResp *workflowservice.DescribeNexusOperationExecutionResponse, pollResp *workflowservice.PollNexusOperationExecutionResponse) {
					require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED, descResp.GetInfo().GetStatus())
					expected := &failurepb.Failure{Message: "final failure"}
					protorequire.ProtoEqual(t, expected, descResp.GetFailure())
					protorequire.ProtoEqual(t, expected, pollResp.GetFailure())
				},
			},
		}

		for _, tc := range testCases {
			s.Run(tc.name, func(s *NexusStandaloneTestSuite) {
				env := s.newTestEnv()
				taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
				endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()
				startReq := &workflowservice.StartNexusOperationExecutionRequest{
					OperationId: "test-op",
					Endpoint:    endpointName,
				}
				if tc.setupReq != nil {
					tc.setupReq(startReq)
				}

				startResp, err := s.startNexusOperation(env, startReq)
				s.NoError(err)

				pollerErrCh := make(chan error, 1)
				pollCtx, cancel := context.WithCancel(s.Context())
				defer cancel()
				s.Go(func(s *NexusStandaloneTestSuite) {
					task, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
						Namespace: env.Namespace().String(),
						Identity:  "test-worker",
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
					})
					if err != nil {
						s.Snd(pollerErrCh, err)
						return
					}
					s.Snd(pollerErrCh, tc.respond(pollCtx, env, task))
				})

				s.EventuallyWithT(func(t *assert.CollectT) {
					descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
						Namespace:      env.Namespace().String(),
						OperationId:    "test-op",
						RunId:          startResp.RunId,
						IncludeOutcome: true,
					})
					require.NoError(t, err)

					pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
						Namespace:   env.Namespace().String(),
						OperationId: "test-op",
						RunId:       startResp.RunId,
						WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
					})
					require.NoError(t, err)
					tc.assertOutcome(t, descResp, pollResp)
				}, 10*time.Second, 100*time.Millisecond)

				s.NoError(s.Rcv(pollerErrCh))
			})
		}
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace().String(),
		})
		s.Error(err)
		s.ErrorContains(err, "operation_id is required")
	})
}

func (s *NexusStandaloneTestSuite) TestStandaloneNexusOperationCancel() {
	s.Run("RequestCancel", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), nexustest.Handler{
			OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
			},
			OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				return nil
			},
		})

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)
		s.True(startResp.GetStarted())

		// Ensure the operation is in a stable STARTED state.
		_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
		})
		s.NoError(err)

		beforeCancelRequest := time.Now()
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			Reason:      "test cancellation",
		})
		s.NoError(err)
		afterCancelRequest := time.Now()

		// Verify state after cancel — operation is still running
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		protorequire.ProtoEqual(s.T(), &nexuspb.NexusOperationExecutionInfo{
			OperationId:            "test-op",
			RunId:                  startResp.RunId,
			Endpoint:               endpointName,
			Service:                "test-service",
			Operation:              "test-operation",
			Status:                 enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
			State:                  enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED,
			ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			NexusHeader:            map[string]string{},
			SearchAttributes:       &commonpb.SearchAttributes{},
			Attempt:                1,
			StateTransitionCount:   descResp.GetInfo().GetStateTransitionCount(),
			StateSizeBytes:         descResp.GetInfo().GetStateSizeBytes(),
		}, descResp.GetInfo(), protorequire.IgnoreFields("operation_token", "last_attempt_complete_time", "request_id", "schedule_time", "expiration_time", "execution_duration", "cancellation_info"))
		cancellationInfo := descResp.GetInfo().GetCancellationInfo()
		s.NotNil(cancellationInfo)
		s.NotNil(cancellationInfo.GetRequestedTime())
		s.WithinRange(cancellationInfo.GetRequestedTime().AsTime(), beforeCancelRequest, afterCancelRequest)
		s.NotEqual(enumspb.NEXUS_OPERATION_CANCELLATION_STATE_UNSPECIFIED, cancellationInfo.GetState())
		protorequire.ProtoEqual(s.T(), &nexuspb.NexusOperationExecutionCancellationInfo{
			Attempt: 1,
			Reason:  "test cancellation",
		}, cancellationInfo, protorequire.IgnoreFields(
			"requested_time",
			"state",
			"last_attempt_complete_time",
			"last_attempt_failure",
			"next_attempt_schedule_time",
		))
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, descResp.GetInfo().GetStatus())
	})

	s.Run("AlreadyCanceled", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Cancel the operation.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "cancel-request-id",
		})
		s.NoError(err)

		// Cancel again with same request ID — should be idempotent.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "cancel-request-id",
		})
		s.NoError(err)

		// Cancel with a different request ID — should error.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "different-request-id",
		})
		s.Error(err)
		s.Contains(err.Error(), "cancellation already requested")
	})

	s.Run("RetryAfterTerminalStateAndIDReuse", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		firstStartResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		cancelRequest := &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       firstStartResp.RunId,
			RequestId:   "cancel-request-id",
		}
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(
			s.Context(),
			cancelRequest,
		)
		s.NoError(err)

		_, err = env.FrontendClient().TerminateNexusOperationExecution(
			s.Context(),
			&workflowservice.TerminateNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       firstStartResp.RunId,
				RequestId:   "terminate-request-id",
			},
		)
		s.NoError(err)

		secondStartResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			RequestId:   "second-start-request-id",
		})
		s.NoError(err)
		s.NotEqual(firstStartResp.RunId, secondStartResp.RunId)

		// The retry targets the closed execution and must not cancel its replacement.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(
			s.Context(),
			cancelRequest,
		)
		s.NoError(err)

		describeResp, err := env.FrontendClient().DescribeNexusOperationExecution(
			s.Context(),
			&workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       secondStartResp.RunId,
			},
		)
		s.NoError(err)
		s.Nil(describeResp.GetInfo().GetCancellationInfo())
	})

	s.Run("RequestCancel_ForwardsOriginalNexusHeaders", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		taskHeaderCh := make(chan string, 1)
		handler := nexustest.Handler{
			OnStartOperation: func(
				ctx context.Context,
				service string,
				operation string,
				input *nexus.LazyValue,
				options nexus.StartOperationOptions,
			) (nexus.HandlerStartOperationResult[any], error) {
				return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
			},
			OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
				taskHeaderCh <- options.Header.Get("x-test-header")
				return nil
			},
		}
		endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), handler)

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			NexusHeader: map[string]string{"x-test-header": "expected-value"},
		})
		s.NoError(err)

		_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
		})
		s.NoError(err)

		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)

		select {
		case headerValue := <-taskHeaderCh:
			s.Equal("expected-value", headerValue)
		case <-time.After(10 * time.Second):
			s.FailNow("CancelOperation was not invoked")
		}
	})

	s.Run("AlreadyTerminated", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Terminate the operation first.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Identity:    "test-identity",
			Reason:      "test termination",
		})
		s.NoError(err)

		// Cancel a terminated operation — should error.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.Error(err)
		s.Contains(err.Error(), "operation already completed")
	})

	s.Run("NotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "does-not-exist",
		})
		var notFound *serviceerror.NotFound
		s.ErrorAs(err, &notFound)
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "", // required field
		})
		s.Error(err)
		s.Contains(err.Error(), "operation_id is required")
	})
}

func (s *NexusStandaloneTestSuite) TestTerminateStandaloneNexusOperation() {
	s.Run("Terminate", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)
		s.True(startResp.GetStarted())

		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Identity:    "test-identity",
			Reason:      "test termination",
		})
		s.NoError(err)

		// Verify outcome after terminate.
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:      env.Namespace().String(),
			OperationId:    "test-op",
			RunId:          startResp.RunId,
			IncludeOutcome: true,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, descResp.GetInfo().GetStatus())
		failure := descResp.GetFailure()
		s.NotNil(failure)
		s.Equal("test termination", failure.GetMessage())
		s.NotNil(failure.GetTerminatedFailureInfo())
		s.Equal("test-identity", failure.GetTerminatedFailureInfo().GetIdentity())
	})

	s.Run("AlreadyTerminated", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Terminate the operation.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Reason:      "test termination",
		})
		s.NoError(err)

		// Terminate again with same request ID — should be idempotent.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Reason:      "test termination again",
		})
		s.NoError(err)

		// Terminate with a different request ID — should error.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "different-request-id",
			Reason:      "test termination different",
		})
		s.Error(err)
		s.Contains(err.Error(), "already terminated")
	})

	// A cancel request on a running operation only records the cancellation; the operation stays
	// running, so terminate is still accepted and closes it as TERMINATED.
	s.Run("CancelRequestedThenTerminated", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Request cancellation first.
		_, err = env.FrontendClient().RequestCancelNexusOperationExecution(s.Context(), &workflowservice.RequestCancelNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)

		// No worker services this endpoint, so the operation is still running.
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, descResp.GetInfo().GetStatus())
		s.NotNil(descResp.GetInfo().GetCancellationInfo())

		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Reason:      "test termination",
		})
		s.NoError(err)

		descResp, err = env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, descResp.GetInfo().GetStatus())
	})

	s.Run("AlreadyCanceled", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		// The handler cancels on start, closing the operation as CANCELED.
		endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), nexustest.Handler{
			OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
				return nil, &nexus.OperationError{
					State: nexus.OperationStateCanceled,
					Cause: &nexus.FailureError{Failure: nexus.Failure{Message: "canceled by handler"}},
				}
			},
		})

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Ensure the operation actually reached CANCELED before terminating.
		_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		s.NoError(err)

		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED, descResp.GetInfo().GetStatus())

		// Terminating a canceled operation is rejected.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			RequestId:   "terminate-request-id",
			Reason:      "test termination",
		})
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.ErrorContains(err, "operation already completed")

		// The rejected terminate left the outcome untouched.
		descResp, err = env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED, descResp.GetInfo().GetStatus())
	})

	s.Run("NotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "does-not-exist",
			Reason:      "test termination",
		})
		var notFound *serviceerror.NotFound
		s.ErrorAs(err, &notFound)
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "", // required field
		})
		s.Error(err)
		s.Contains(err.Error(), "operation_id is required")
	})
}

func (s *NexusStandaloneTestSuite) TestListStandaloneNexusOperation() {
	s.Run("ListAndVerifyFields", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "list-test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		var listResp *workflowservice.ListNexusOperationExecutionsResponse
		s.EventuallyWithT(func(t *assert.CollectT) {
			var err error
			listResp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     "OperationId = 'list-test-op'",
			})
			require.NoError(t, err)
			require.Len(t, listResp.GetOperations(), 1)
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
		op := listResp.GetOperations()[0]
		protorequire.ProtoEqual(s.T(), &nexuspb.NexusOperationExecutionListInfo{
			OperationId:          "list-test-op",
			RunId:                startResp.RunId,
			Endpoint:             endpointName,
			Service:              "test-service",
			Operation:            "test-operation",
			Status:               enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
			StateTransitionCount: op.GetStateTransitionCount(),
			SearchAttributes:     op.GetSearchAttributes(),
		}, op, protorequire.IgnoreFields("schedule_time"))
		s.NotNil(op.GetScheduleTime())
	})

	s.Run("ListWithCustomSearchAttributes", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		testSA := &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				"CustomKeywordField": sadefs.MustEncodeValue("list-sa-value", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			},
		}
		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:      "sa-op",
			Endpoint:         endpointName,
			SearchAttributes: testSA,
		})
		s.NoError(err)

		var listResp *workflowservice.ListNexusOperationExecutionsResponse
		s.EventuallyWithT(func(t *assert.CollectT) {
			var err error
			listResp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     "CustomKeywordField = 'list-sa-value'",
			})
			require.NoError(t, err)
			require.Len(t, listResp.GetOperations(), 1)
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
		s.Equal("sa-op", listResp.GetOperations()[0].GetOperationId())
		returnedSA := listResp.GetOperations()[0].GetSearchAttributes().GetIndexedFields()["CustomKeywordField"]
		s.NotNil(returnedSA)
		var returnedValue string
		s.NoError(payload.Decode(returnedSA, &returnedValue))
		s.Equal("list-sa-value", returnedValue)
	})

	s.Run("QueryByMultipleFields", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "multi-op",
			Endpoint:    endpointName,
			Service:     "multi-service",
		})
		s.NoError(err)

		var listResp *workflowservice.ListNexusOperationExecutionsResponse
		s.EventuallyWithT(func(t *assert.CollectT) {
			var err error
			listResp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     fmt.Sprintf("Endpoint = '%s' AND Service = 'multi-service'", endpointName),
			})
			require.NoError(t, err)
			require.Len(t, listResp.GetOperations(), 1)
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
		s.Equal("multi-op", listResp.GetOperations()[0].GetOperationId())
	})

	s.Run("QueryBySupportedSearchAttributes", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()
		testStartTime := time.Now().UTC().Format(time.RFC3339Nano)

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "supported-closed-op",
			Endpoint:    endpointName,
			Service:     "supported-closed-service",
			Operation:   "supported-closed-operation",
		})
		s.NoError(err)

		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "supported-closed-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		requestID := descResp.GetInfo().GetRequestId()
		s.NotEmpty(requestID)

		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "supported-closed-op",
			RunId:       startResp.RunId,
			RequestId:   "supported-closed-op-terminate",
			Identity:    "test-identity",
			Reason:      "close for visibility query coverage",
		})
		s.NoError(err)

		for _, tc := range []struct {
			name   string
			query  string
			assert func(*testing.T, *nexuspb.NexusOperationExecutionListInfo)
		}{
			{
				name:  "OperationId",
				query: "OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
				},
			},
			{
				name:  "RunId",
				query: fmt.Sprintf("RunId = '%s'", startResp.RunId),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, startResp.RunId, op.GetRunId())
				},
			},
			{
				name:  "RequestId",
				query: fmt.Sprintf("RequestId = '%s' AND OperationId = 'supported-closed-op'", requestID),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
				},
			},
			{
				name:  "Endpoint",
				query: fmt.Sprintf("Endpoint = '%s' AND OperationId = 'supported-closed-op'", endpointName),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, endpointName, op.GetEndpoint())
				},
			},
			{
				name:  "Service",
				query: "Service = 'supported-closed-service' AND OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-service", op.GetService())
				},
			},
			{
				name:  "Operation",
				query: "Operation = 'supported-closed-operation' AND OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-operation", op.GetOperation())
				},
			},
			{
				name:  "StartTime",
				query: fmt.Sprintf(`StartTime > "%s" AND OperationId = 'supported-closed-op'`, testStartTime),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
				},
			},
			{
				name:  "ExecutionTime",
				query: fmt.Sprintf(`ExecutionTime > "%s" AND OperationId = 'supported-closed-op'`, testStartTime),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
				},
			},
			{
				name:  "CloseTime",
				query: fmt.Sprintf(`CloseTime > "%s" AND OperationId = 'supported-closed-op'`, testStartTime),
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
				},
			},
			{
				name:  "ExecutionStatus",
				query: "ExecutionStatus = 'Terminated' AND OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, op.GetStatus())
				},
			},
			{
				name:  "ExecutionDuration",
				query: "ExecutionDuration > '0s' AND OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
					require.NotNil(t, op.GetExecutionDuration())
				},
			},
			{
				name:  "StateTransitionCount",
				query: "StateTransitionCount > 0 AND OperationId = 'supported-closed-op'",
				assert: func(t *testing.T, op *nexuspb.NexusOperationExecutionListInfo) {
					require.Equal(t, "supported-closed-op", op.GetOperationId())
					require.Positive(t, op.GetStateTransitionCount())
				},
			},
		} {
			var resp *workflowservice.ListNexusOperationExecutionsResponse
			s.EventuallyWithT(func(t *assert.CollectT) {
				var err error
				resp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
					Namespace: env.Namespace().String(),
					PageSize:  10,
					Query:     tc.query,
				})
				require.NoError(t, err, "case=%s query=%s", tc.name, tc.query)
				require.Len(t, resp.GetOperations(), 1, "case=%s query=%s", tc.name, tc.query)
			}, testcore.WaitForESToSettle, 100*time.Millisecond)
			tc.assert(s.T(), resp.GetOperations()[0])
		}
	})

	s.Run("PageSizeCapping", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		for i := range 2 {
			_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId: fmt.Sprintf("paged-op-%d", i),
				Endpoint:    endpointName,
			})
			s.NoError(err)
		}

		// Wait for both to be indexed.
		query := fmt.Sprintf("Endpoint = '%s'", endpointName)
		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     query,
			})
			require.NoError(t, err)
			require.Len(t, resp.GetOperations(), 2)
		}, testcore.WaitForESToSettle, 100*time.Millisecond)

		// Override max page size to 1.
		env.OverrideDynamicConfig(dynamicconfig.FrontendVisibilityMaxPageSize, 1)

		// PageSize 0 should default to max (1), returning only 1 result.
		resp, err := env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			PageSize:  0,
			Query:     query,
		})
		s.NoError(err)
		s.Len(resp.GetOperations(), 1)

		// PageSize > max should also be capped. First page.
		resp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			PageSize:  2,
			Query:     query,
		})
		s.NoError(err)
		s.Len(resp.GetOperations(), 1)

		// Second page.
		resp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace:     env.Namespace().String(),
			PageSize:      2,
			Query:         query,
			NextPageToken: resp.GetNextPageToken(),
		})
		s.NoError(err)
		s.Len(resp.GetOperations(), 1)

		// No more results.
		resp, err = env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace:     env.Namespace().String(),
			PageSize:      2,
			Query:         query,
			NextPageToken: resp.GetNextPageToken(),
		})
		s.NoError(err)
		s.Empty(resp.GetOperations())
		s.Nil(resp.GetNextPageToken())
	})

	s.Run("InvalidQuery", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     "invalid query syntax !!!",
		})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		s.ErrorContains(err, "invalid query")
	})

	s.Run("InvalidSearchAttribute", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     "NonExistentField = 'value'",
		})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		s.ErrorContains(err, "NonExistentField")
	})

	s.Run("NamespaceNotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().ListNexusOperationExecutions(s.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
			Namespace: "non-existent-namespace",
		})
		s.ErrorAs(err, new(*serviceerror.NamespaceNotFound))
		s.ErrorContains(err, "non-existent-namespace")
	})
}

func (s *NexusStandaloneTestSuite) TestCountStandaloneNexusOperation() {
	s.Run("CountByOperationID", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "count-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     "OperationId = 'count-op'",
			})
			require.NoError(t, err)
			require.Equal(t, int64(1), resp.GetCount())
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
	})

	s.Run("CountByEndpoint", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		for i := range 3 {
			_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId: fmt.Sprintf("count-ep-op-%d", i),
				Endpoint:    endpointName,
			})
			s.NoError(err)
		}

		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     fmt.Sprintf("Endpoint = '%s'", endpointName),
			})
			require.NoError(t, err)
			require.Equal(t, int64(3), resp.GetCount())
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
	})

	s.Run("CountByExecutionStatus", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "count-status-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     fmt.Sprintf("ExecutionStatus = 'Running' AND Endpoint = '%s'", endpointName),
			})
			require.NoError(t, err)
			require.Equal(t, int64(1), resp.GetCount())
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
	})

	s.Run("GroupByExecutionStatus", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		for i := range 3 {
			_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId: fmt.Sprintf("group-op-%d", i),
				Endpoint:    endpointName,
			})
			s.NoError(err)
		}

		var countResp *workflowservice.CountNexusOperationExecutionsResponse
		s.EventuallyWithT(func(t *assert.CollectT) {
			var err error
			countResp, err = env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     fmt.Sprintf("Endpoint = '%s' GROUP BY ExecutionStatus", endpointName),
			})
			require.NoError(t, err)
			require.Equal(t, int64(3), countResp.GetCount())
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
		s.Len(countResp.GetGroups(), 1)
		s.Equal(int64(3), countResp.GetGroups()[0].GetCount())
		var groupValue string
		s.NoError(payload.Decode(countResp.GetGroups()[0].GetGroupValues()[0], &groupValue))
		s.Equal("Running", groupValue)
	})

	s.Run("CountByCustomSearchAttribute", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		for i := range 2 {
			_, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
				OperationId: fmt.Sprintf("count-sa-op-%d", i),
				Endpoint:    endpointName,
				SearchAttributes: &commonpb.SearchAttributes{
					IndexedFields: map[string]*commonpb.Payload{
						"CustomKeywordField": sadefs.MustEncodeValue("count-sa-value", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
					},
				},
			})
			s.NoError(err)
		}

		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     "CustomKeywordField = 'count-sa-value'",
			})
			require.NoError(t, err)
			require.Equal(t, int64(2), resp.GetCount())
		}, testcore.WaitForESToSettle, 100*time.Millisecond)
	})

	s.Run("GroupByUnsupportedField", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     "GROUP BY Endpoint",
		})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		s.ErrorContains(err, "'GROUP BY' clause is not supported for search attribute")
	})

	s.Run("InvalidQuery", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     "invalid query syntax !!!",
		})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		s.ErrorContains(err, "invalid query")
	})

	s.Run("InvalidSearchAttribute", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query:     "NonExistentField = 'value'",
		})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		s.ErrorContains(err, "NonExistentField")
	})

	s.Run("NamespaceNotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().CountNexusOperationExecutions(s.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
			Namespace: "non-existent-namespace",
		})
		s.ErrorAs(err, new(*serviceerror.NamespaceNotFound))
		s.ErrorContains(err, "non-existent-namespace")
	})
}

func (s *NexusStandaloneTestSuite) TestDeleteStandaloneNexusOperation() {
	s.Run("Scheduled", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		_, err = env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)

		s.eventuallyDeleted(env, s.T(), "test-op", startResp.RunId)
	})

	s.Run("NoRunID", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
			// RunId not set
		})
		s.NoError(err)

		_, err = env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
		})
		s.NoError(err)

		s.eventuallyDeleted(env, s.T(), "test-op", startResp.RunId)
	})

	s.Run("NotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "does-not-exist",
		})
		s.ErrorAs(err, new(*serviceerror.NotFound))
	})

	s.Run("AlreadyDeleted", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		_, err = env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)

		s.eventuallyDeleted(env, s.T(), "test-op", startResp.RunId)

		_, err = env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.ErrorAs(err, new(*serviceerror.NotFound))
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().DeleteNexusOperationExecution(s.Context(), &workflowservice.DeleteNexusOperationExecutionRequest{
			Namespace: env.Namespace().String(),
		})
		s.Error(err)
		s.ErrorContains(err, "operation_id is required")
	})
}

func (s *NexusStandaloneTestSuite) TestStandaloneNexusOperationPoll() {
	testSerializationContext := func(endpointName string) *nexuspb.PropagatedSerializationContext {
		return &nexuspb.PropagatedSerializationContext{
			Endpoint:  endpointName,
			Service:   "test-service",
			Operation: "test-operation",
		}
	}

	s.Run("WaitStageStarted", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
		endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()
		handlerLink := &commonpb.Link_WorkflowEvent{
			Namespace:  env.Namespace().String(),
			WorkflowId: "handler-workflow",
			RunId:      "handler-run-id",
			Reference: &commonpb.Link_WorkflowEvent_EventRef{
				EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventId:   7,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				},
			},
		}

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		type pollResult struct {
			resp *workflowservice.PollNexusOperationExecutionResponse
			err  error
		}
		pollResultCh := make(chan pollResult, 1)
		pollStartedCh := make(chan struct{}, 1)

		pollCtx, cancel := context.WithCancel(s.Context())
		defer cancel()
		s.Go(func(s *NexusStandaloneTestSuite) {
			s.Snd(pollStartedCh, struct{}{})
			resp, err := env.FrontendClient().PollNexusOperationExecution(pollCtx, &workflowservice.PollNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
				WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
			})
			s.Snd(pollResultCh, pollResult{resp: resp, err: err})
		})

		s.Rcv(pollStartedCh)

		// PollNexusOperationExecution should not resolve before the operation is started.
		select {
		case result := <-pollResultCh:
			s.NoError(result.err)
			s.FailNow("PollNexusOperationExecution returned before the operation started")
		default:
		}

		task, err := env.FrontendClient().PollNexusTaskQueue(s.Context(), &workflowservice.PollNexusTaskQueueRequest{
			Namespace: env.Namespace().String(),
			Identity:  "test-worker",
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: taskQueue,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
		})
		s.NoError(err)

		expectedLink := commonnexus.ConvertLinkNexusOperationToNexusLink(&commonpb.Link_NexusOperation{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		startRequest := task.GetRequest().GetStartOperation()
		s.Len(startRequest.GetLinks(), 1)
		s.Equal(expectedLink.URL.String(), startRequest.GetLinks()[0].GetUrl())
		s.Equal(expectedLink.Type, startRequest.GetLinks()[0].GetType())

		_, err = env.FrontendClient().RespondNexusTaskCompleted(s.Context(), &workflowservice.RespondNexusTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			Identity:  "test-worker",
			TaskToken: task.GetTaskToken(),
			Response: &nexuspb.Response{
				Variant: &nexuspb.Response_StartOperation{
					StartOperation: &nexuspb.StartOperationResponse{
						Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
							AsyncSuccess: &nexuspb.StartOperationResponse_Async{
								OperationToken: "test-operation-token",
								Links: commonnexus.ConvertLinksToProto([]nexus.Link{
									commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink),
								}),
							},
						},
					},
				},
			},
		})
		s.NoError(err)

		// Verify the poll result.
		result := s.Rcv(pollResultCh)
		s.NoError(result.err)
		protorequire.ProtoEqual(s.T(), &workflowservice.PollNexusOperationExecutionResponse{
			RunId:                               startResp.RunId,
			WaitStage:                           enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
			OperationToken:                      "test-operation-token",
			PropagatedNexusSerializationContext: testSerializationContext(endpointName),
		}, result.resp)

		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		s.NoError(err)
		protorequire.ProtoSliceEqual(s.T(), []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: handlerLink,
				},
			},
		}, descResp.GetInfo().GetLinks())
	})

	s.Run("WaitStageClosed", func(s *NexusStandaloneTestSuite) {
		for _, tc := range []struct {
			name      string
			withRunID bool
		}{
			{name: "WithEmptyRunID"},
			{name: "WithRunID", withRunID: true},
		} {
			s.Run(tc.name, func(s *NexusStandaloneTestSuite) {
				env := s.newTestEnv()
				endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

				startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
					OperationId: "test-op",
					Endpoint:    endpointName,
				})
				s.NoError(err)

				// Start pollling.
				type pollResult struct {
					resp *workflowservice.PollNexusOperationExecutionResponse
					err  error
				}
				pollResultCh := make(chan pollResult, 1)
				pollStartedCh := make(chan struct{}, 1)

				pollCtx, cancel := context.WithCancel(s.Context())
				defer cancel()
				s.Go(func(s *NexusStandaloneTestSuite) {
					runID := ""
					if tc.withRunID {
						runID = startResp.RunId
					}

					s.Snd(pollStartedCh, struct{}{})
					resp, err := env.FrontendClient().PollNexusOperationExecution(pollCtx, &workflowservice.PollNexusOperationExecutionRequest{
						Namespace:   env.Namespace().String(),
						OperationId: "test-op",
						RunId:       runID,
						WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
					})
					s.Snd(pollResultCh, pollResult{resp: resp, err: err})
				})

				s.Rcv(pollStartedCh)

				// PollNexusOperationExecution should not resolve before the operation is closed.
				select {
				case result := <-pollResultCh:
					s.NoError(result.err)
					s.FailNow("PollNexusOperationExecution returned before the state changed")
				default:
				}

				// Terminate the operation.
				terminateErrCh := make(chan error, 1)
				s.Go(func(s *NexusStandaloneTestSuite) {
					_, err := env.FrontendClient().TerminateNexusOperationExecution(pollCtx, &workflowservice.TerminateNexusOperationExecutionRequest{
						Namespace:   env.Namespace().String(),
						OperationId: "test-op",
						RunId:       startResp.RunId,
						Reason:      "test termination",
					})
					s.Snd(terminateErrCh, err)
				})

				s.NoError(s.Rcv(terminateErrCh))

				// Verify the poll result.
				result := s.Rcv(pollResultCh)
				s.NoError(result.err)
				pollResp := result.resp

				protorequire.ProtoEqual(s.T(), &workflowservice.PollNexusOperationExecutionResponse{
					RunId:                               startResp.RunId,
					WaitStage:                           enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
					OperationToken:                      pollResp.GetOperationToken(),
					PropagatedNexusSerializationContext: testSerializationContext(endpointName),
					Outcome: &workflowservice.PollNexusOperationExecutionResponse_Failure{
						Failure: pollResp.GetFailure(),
					},
				}, pollResp)
				s.NotNil(pollResp.GetFailure().GetTerminatedFailureInfo())
			})
		}
	})

	s.Run("UnspecifiedWaitStageDefaultsToClosed", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		// Terminate the operation.
		_, err = env.FrontendClient().TerminateNexusOperationExecution(s.Context(), &workflowservice.TerminateNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			Reason:      "test termination",
		})
		s.NoError(err)

		// Poll with UNSPECIFIED WaitStage — should behave the same as CLOSED.
		pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED,
		})
		s.NoError(err)
		protorequire.ProtoEqual(s.T(), &workflowservice.PollNexusOperationExecutionResponse{
			RunId:                               startResp.RunId,
			WaitStage:                           enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
			OperationToken:                      pollResp.GetOperationToken(),
			PropagatedNexusSerializationContext: testSerializationContext(endpointName),
			Outcome: &workflowservice.PollNexusOperationExecutionResponse_Failure{
				Failure: pollResp.GetFailure(),
			},
		}, pollResp)
		s.NotNil(pollResp.GetFailure().GetTerminatedFailureInfo())
	})

	s.Run("ReturnsLastAttemptFailure", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		taskQueue := testcore.RandomizedNexusEndpoint(s.T().Name())
		endpointName := env.createNexusEndpoint(s.Context(), s.T(), testcore.RandomizedNexusEndpoint(s.T().Name()), taskQueue).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId:            "test-op",
			Endpoint:               endpointName,
			ScheduleToCloseTimeout: durationpb.New(4 * time.Second),
		})
		s.NoError(err)

		pollerErrCh := make(chan error, 1)
		pollCtx, cancel := context.WithCancel(s.Context())
		defer cancel()
		s.Go(func(s *NexusStandaloneTestSuite) {
			task, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
				Namespace: env.Namespace().String(),
				Identity:  "test-worker",
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: taskQueue,
					Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
				},
			})
			if err != nil {
				s.Snd(pollerErrCh, err)
				return
			}
			_, err = env.FrontendClient().RespondNexusTaskFailed(pollCtx, &workflowservice.RespondNexusTaskFailedRequest{
				Namespace: env.Namespace().String(),
				Identity:  "test-worker",
				TaskToken: task.GetTaskToken(),
				Error: &nexuspb.HandlerError{
					ErrorType: string(nexus.HandlerErrorTypeInternal),
					Failure: &nexuspb.Failure{
						Message: "last attempt failure",
					},
				},
			})
			s.Snd(pollerErrCh, err)
		})

		s.EventuallyWithT(func(t *assert.CollectT) {
			pollResp, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
				Namespace:   env.Namespace().String(),
				OperationId: "test-op",
				RunId:       startResp.RunId,
				WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
			})
			require.NoError(t, err)
			require.Equal(t, enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED, pollResp.GetWaitStage())
			protorequire.ProtoEqual(t, &failurepb.Failure{
				Message: "operation timed out",
				FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
					TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{
						TimeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
					},
				},
			}, pollResp.GetFailure())
		}, 10*time.Second, 100*time.Millisecond)

		s.NoError(s.Rcv(pollerErrCh))
	})

	s.Run("NamespaceNotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   "non-existent-namespace",
			OperationId: "test-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		var namespaceNotFoundErr *serviceerror.NamespaceNotFound
		s.ErrorAs(err, &namespaceNotFoundErr)
		s.Contains(namespaceNotFoundErr.Error(), "non-existent-namespace")
	})

	s.Run("NotFound", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()
		endpointName := env.createRandomNexusEndpoint(s.Context(), s.T()).GetSpec().GetName()

		startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
			OperationId: "test-op",
			Endpoint:    endpointName,
		})
		s.NoError(err)

		_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "non-existent-op",
			RunId:       startResp.RunId,
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		var notFoundErr *serviceerror.NotFound
		s.ErrorAs(err, &notFoundErr)
		s.Equal("operation not found for ID: non-existent-op", notFoundErr.Error())
	})

	// Validates that request validation is wired up in the frontend.
	// Exhaustive validation cases are covered in unit tests.
	s.Run("Validation", func(s *NexusStandaloneTestSuite) {
		env := s.newTestEnv()

		_, err := env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "", // required field
			WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		s.Error(err)
		s.Contains(err.Error(), "operation_id is required")
	})
}

func (s *NexusStandaloneTestSuite) TestAsyncCompletionIgnoresExecutionTransitionInCallbackToken() {
	env := s.newTestEnv()
	handlerLink := &commonpb.Link_WorkflowEvent{
		Namespace:  env.Namespace().String(),
		WorkflowId: "handler-workflow",
		RunId:      "handler-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{
			EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventId:   7,
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			},
		},
	}
	handlerNexusLink := commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink)

	type callbackInfo struct {
		token string
		url   string
	}
	callbackCh := make(chan callbackInfo, 1)
	handler := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service string,
			operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			callbackCh <- callbackInfo{
				token: options.CallbackHeader.Get(commonnexus.CallbackTokenHeader),
				url:   options.CallbackURL,
			}
			nexus.AddHandlerLinks(ctx, handlerNexusLink)
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), handler)

	startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
		OperationId: "test-op",
		Endpoint:    endpointName,
	})
	s.NoError(err)
	callback := s.Rcv(callbackCh)
	callbackToken := callback.token
	callbackURL := callback.url

	// The handler hands out the callback token before its start response is recorded. Completing before
	// then takes the completion-before-start path, which drops the start response and its handler links.
	_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
		Namespace:   env.Namespace().String(),
		OperationId: "test-op",
		RunId:       startResp.RunId,
		WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
	})
	s.NoError(err)

	gen := &commonnexus.CallbackTokenGenerator{}
	decodedToken, err := commonnexus.DecodeCallbackToken(callbackToken)
	s.NoError(err)
	completionToken, err := gen.DecodeCompletion(decodedToken)
	s.NoError(err)

	// Deliberately corrupt the execution transition in the callback token. Completion should still
	// succeed: it resolves at RefConsistencyLevelComponentCreation, which ignores the execution
	// transition (staleness is checked against the component's creation transition instead) and
	// re-establishes identity by request ID. The operation is the root component, so the ref carries
	// no creation transition: the root is already identified by its execution key and archetype.
	ref := &persistencespb.ChasmComponentRef{}
	s.NoError(ref.Unmarshal(completionToken.GetComponentRef()))
	s.NotNil(ref.ExecutionVersionedTransition)
	s.Nil(ref.ComponentInitialVersionedTransition)
	ref.ExecutionVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: ref.ExecutionVersionedTransition.NamespaceFailoverVersion + 1000,
		TransitionCount:          ref.ExecutionVersionedTransition.TransitionCount + 1000,
	}
	completionToken.ComponentRef, err = ref.Marshal()
	s.NoError(err)

	callbackToken, err = gen.Tokenize(completionToken)
	s.NoError(err)

	c := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	err = c.CompleteOperation(s.Context(), callbackURL, nexusrpc.CompleteOperationOptions{
		Result: payload.EncodeString("result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	})
	s.NoError(err)

	s.EventuallyWithT(func(t *assert.CollectT) {
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:      env.Namespace().String(),
			OperationId:    "test-op",
			RunId:          startResp.RunId,
			IncludeOutcome: true,
		})
		require.NoError(t, err)
		require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, descResp.GetInfo().GetStatus())
		protorequire.ProtoEqual(t, payload.EncodeString("result"), descResp.GetResult())
		protorequire.ProtoSliceEqual(t, []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: handlerLink,
				},
			},
		}, descResp.GetInfo().GetLinks())
	}, 10*time.Second, 100*time.Millisecond)
}

// TestHandlerStartLinksAreSanitized verifies that links on a Nexus handler's start response are filtered
// where they enter the system: at most frontend.maxlinksPerRequest are kept, and the excess is dropped
// rather than failing the operation.
func (s *NexusStandaloneTestSuite) TestHandlerStartLinksAreSanitized() {
	env := s.newTestEnv()
	const maxLinks = 2
	env.OverrideDynamicConfig(dynamicconfig.FrontendMaxLinksPerRequest, maxLinks)
	handlerLinks := s.handlerLinks(env, maxLinks+1)

	handler := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service string,
			operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			nexus.AddHandlerLinks(ctx, handlerLinks...)
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), handler)

	startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
		OperationId: "test-op",
		Endpoint:    endpointName,
	})
	s.NoError(err)

	_, err = env.FrontendClient().PollNexusOperationExecution(s.Context(), &workflowservice.PollNexusOperationExecutionRequest{
		Namespace:   env.Namespace().String(),
		OperationId: "test-op",
		RunId:       startResp.RunId,
		WaitStage:   enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
	})
	s.NoError(err)

	descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
		Namespace:   env.Namespace().String(),
		OperationId: "test-op",
		RunId:       startResp.RunId,
	})
	s.NoError(err)
	s.Equal(enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, descResp.GetInfo().GetStatus())
	s.Len(descResp.GetInfo().GetLinks(), maxLinks)
}

// TestHandlerCompletionLinksAreSanitized is TestHandlerStartLinksAreSanitized for links on an async
// completion. Completion links are only recorded when the completion arrives before the start response,
// so the handler holds its start response until the completion has been delivered.
func (s *NexusStandaloneTestSuite) TestHandlerCompletionLinksAreSanitized() {
	env := s.newTestEnv()
	const maxLinks = 2
	env.OverrideDynamicConfig(dynamicconfig.FrontendMaxLinksPerRequest, maxLinks)
	handlerLinks := s.handlerLinks(env, maxLinks+1)

	type callbackInfo struct {
		token string
		url   string
	}
	callbackCh := make(chan callbackInfo, 1)
	completedCh := make(chan struct{})
	handler := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service string,
			operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			callbackCh <- callbackInfo{
				token: options.CallbackHeader.Get(commonnexus.CallbackTokenHeader),
				url:   options.CallbackURL,
			}
			<-completedCh
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-operation-token"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), handler)

	startResp, err := s.startNexusOperation(env, &workflowservice.StartNexusOperationExecutionRequest{
		OperationId: "test-op",
		Endpoint:    endpointName,
	})
	s.NoError(err)
	callback := s.Rcv(callbackCh)

	c := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	err = c.CompleteOperation(s.Context(), callback.url, nexusrpc.CompleteOperationOptions{
		Result:         payload.EncodeString("result"),
		Header:         nexus.Header{commonnexus.CallbackTokenHeader: callback.token},
		OperationToken: "test-operation-token",
		Links:          handlerLinks,
	})
	close(completedCh)
	s.NoError(err)

	s.EventuallyWithT(func(t *assert.CollectT) {
		descResp, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: "test-op",
			RunId:       startResp.RunId,
		})
		require.NoError(t, err)
		require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, descResp.GetInfo().GetStatus())
		require.Len(t, descResp.GetInfo().GetLinks(), maxLinks)
	}, 10*time.Second, 100*time.Millisecond)
}

// handlerLinks returns n distinct, valid workflow event links in Nexus form.
func (s *NexusStandaloneTestSuite) handlerLinks(env *NexusTestEnv, n int) []nexus.Link {
	links := make([]nexus.Link, n)
	for i := range links {
		links[i] = commonnexus.ConvertLinkWorkflowEventToNexusLink(&commonpb.Link_WorkflowEvent{
			Namespace:  env.Namespace().String(),
			WorkflowId: fmt.Sprintf("handler-workflow-%d", i),
			RunId:      "handler-run-id",
			Reference: &commonpb.Link_WorkflowEvent_EventRef{
				EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventId:   1,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				},
			},
		})
	}
	return links
}

func (s *NexusStandaloneTestSuite) startNexusOperation(
	env *NexusTestEnv,
	req *workflowservice.StartNexusOperationExecutionRequest,
) (*workflowservice.StartNexusOperationExecutionResponse, error) {
	req.Namespace = cmp.Or(req.Namespace, env.Namespace().String())
	req.Service = cmp.Or(req.Service, "test-service")
	req.Operation = cmp.Or(req.Operation, "test-operation")
	req.RequestId = cmp.Or(req.RequestId, env.Tv().RequestID())
	if req.ScheduleToCloseTimeout == nil {
		req.ScheduleToCloseTimeout = durationpb.New(10 * time.Minute)
	}

	return env.FrontendClient().StartNexusOperationExecution(s.Context(), req)
}

func (s *NexusStandaloneTestSuite) eventuallyDeleted(env *NexusTestEnv, t *testing.T, operationID, runID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := env.FrontendClient().DescribeNexusOperationExecution(s.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace:   env.Namespace().String(),
			OperationId: operationID,
			RunId:       runID,
		})
		_, ok := errors.AsType[*serviceerror.NotFound](err)
		return ok
	}, 10*time.Second, 100*time.Millisecond)
}
