package frontend

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/nexusworkflowref"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

const convTestRequestID = "request-id"

// hsmCompletionToken builds the HSM token used by these conversion tests.
func hsmCompletionToken() *tokenspb.NexusOperationCompletion {
	return &tokenspb.NexusOperationCompletion{
		NamespaceId: "namespace-id",
		WorkflowId:  "workflow-id",
		RunId:       "run-id",
		Ref: &persistencespb.StateMachineRef{
			Path: []*persistencespb.StateMachineKey{{
				Type: nexusoperations.OperationMachineType,
				Id:   "42",
			}},
		},
		RequestId: convTestRequestID,
	}
}

func chasmCompletionToken(t *testing.T) *tokenspb.NexusOperationCompletion {
	t.Helper()
	completion, err := nexusworkflowref.HSMRefToCHASMRef(hsmCompletionToken())
	require.NoError(t, err)
	return completion
}

func TestConvertCompletionToOtherFramework(t *testing.T) {
	t.Parallel()

	// HSM -> CHASM.
	toChasm, err := convertCompletionToOtherFramework(hsmCompletionToken())
	require.NoError(t, err)
	require.NotEmpty(t, toChasm.GetComponentRef())
	require.Nil(t, toChasm.GetRef())
	require.Equal(t, convTestRequestID, toChasm.GetRequestId())

	// CHASM -> HSM.
	toHSM, err := convertCompletionToOtherFramework(chasmCompletionToken(t))
	require.NoError(t, err)
	require.NotNil(t, toHSM.GetRef())
	require.Empty(t, toHSM.GetComponentRef())
	require.Equal(t, convTestRequestID, toHSM.GetRequestId())
}

func TestIsClosedWorkflowExecution(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name     string
		token    func(*testing.T) *tokenspb.NexusOperationCompletion
		response *historyservice.GetMutableStateResponse
		err      error
		want     bool
	}{
		{
			name:     "HSM terminal run",
			token:    func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			response: &historyservice.GetMutableStateResponse{WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED},
			want:     true,
		},
		{
			name:     "HSM continued as new run",
			token:    func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			response: &historyservice.GetMutableStateResponse{WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW},
			want:     true,
		},
		{
			name:     "HSM running run",
			token:    func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			response: &historyservice.GetMutableStateResponse{WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			want:     false,
		},
		{
			name:  "run not found",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			err:   serviceerror.NewNotFound("run deleted"),
			want:  false,
		},
		{
			name:  "mutable state lookup unavailable",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			err:   serviceerror.NewUnavailable("history unavailable"),
			want:  false,
		},
		{
			name:     "CHASM terminal run",
			token:    chasmCompletionToken,
			response: &historyservice.GetMutableStateResponse{WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED},
			want:     true,
		},
		{
			name:  "token without workflow ID",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return &tokenspb.NexusOperationCompletion{} },
			want:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			client := historyservicemock.NewMockHistoryServiceClient(ctrl)
			token := tc.token(t)
			if token.GetWorkflowId() != "" || len(token.GetComponentRef()) > 0 {
				client.EXPECT().GetMutableState(gomock.Any(), &historyservice.GetMutableStateRequest{
					NamespaceId: "namespace-id",
					Execution:   &commonpb.WorkflowExecution{WorkflowId: "workflow-id", RunId: "run-id"},
				}).Return(tc.response, tc.err)
			}

			got, lookupErr := isClosedWorkflowExecution(context.Background(), client, "namespace-id", token)
			require.Equal(t, tc.want, got)
			if tc.err != nil {
				require.ErrorIs(t, lookupErr, tc.err)
			} else {
				require.NoError(t, lookupErr)
			}
		})
	}
}

func TestCompleteOperation_FrameworkFallback(t *testing.T) {
	t.Parallel()

	notFound := serviceerror.NewNotFound("operation not found")
	internalErr := serviceerror.NewInternal("boom")
	primaryNotFound := serviceerror.NewNotFound("primary framework: operation not found")
	fallbackNotFound := serviceerror.NewNotFound("fallback framework: operation not found")

	testCases := []struct {
		name string
		// chasmDisabled suppresses the HSM -> CHASM fallback.
		chasmDisabled bool
		token         func(t *testing.T) *tokenspb.NexusOperationCompletion
		setupClient   func(t *testing.T, client *historyservicemock.MockHistoryServiceClient)
		// wantErr is the exact error completeOperation must return; nil expects success.
		wantErr error
	}{
		{
			name:  "HSM primary succeeds, no fallback",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).
					Return(&historyservice.CompleteNexusOperationResponse{}, nil)
			},
		},
		{
			name:  "HSM primary NotFound converts to CHASM and succeeds",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				gomock.InOrder(
					client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).
						Return(nil, notFound),
					client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).
						DoAndReturn(func(_ context.Context, req *historyservice.CompleteNexusOperationChasmRequest, _ ...grpc.CallOption) (*historyservice.CompleteNexusOperationChasmResponse, error) {
							require.NotEmpty(t, req.GetCompletion().GetComponentRef())
							require.Equal(t, convTestRequestID, req.GetCompletion().GetRequestId())
							return &historyservice.CompleteNexusOperationChasmResponse{}, nil
						}),
				)
			},
		},
		{
			name:  "CHASM primary NotFound converts to HSM and succeeds",
			token: chasmCompletionToken,
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				gomock.InOrder(
					client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).
						Return(nil, notFound),
					client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).
						DoAndReturn(func(_ context.Context, req *historyservice.CompleteNexusOperationRequest, _ ...grpc.CallOption) (*historyservice.CompleteNexusOperationResponse, error) {
							require.NotNil(t, req.GetCompletion().GetRef())
							return &historyservice.CompleteNexusOperationResponse{}, nil
						}),
				)
			},
		},
		{
			name:          "no HSM to CHASM fallback when chasm disabled for namespace",
			chasmDisabled: true,
			token:         func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, notFound)
			},
			wantErr: notFound,
		},
		{
			name: "no fallback when token has no request ID",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion {
				token := hsmCompletionToken()
				token.RequestId = ""
				return token
			},
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, notFound)
			},
			wantErr: notFound,
		},
		{
			name:  "no fallback on non-NotFound error",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, internalErr)
			},
			wantErr: internalErr,
		},
		{
			name:  "both frameworks NotFound returns the error from initial lookup (HSM Completion Token)",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				gomock.InOrder(
					client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, primaryNotFound),
					client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).Return(nil, fallbackNotFound),
				)
			},
			wantErr: primaryNotFound,
		},
		{
			name:  "both frameworks NotFound returns the error from initial lookup (CHASM Completion Token)",
			token: chasmCompletionToken,
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				gomock.InOrder(
					client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).Return(nil, primaryNotFound),
					client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, fallbackNotFound),
				)
			},
			wantErr: primaryNotFound,
		},
		{
			name:  "initial lookup NotFound with fallback non-NotFound returns error from fallback",
			token: func(*testing.T) *tokenspb.NexusOperationCompletion { return hsmCompletionToken() },
			setupClient: func(t *testing.T, client *historyservicemock.MockHistoryServiceClient) {
				gomock.InOrder(
					client.EXPECT().CompleteNexusOperation(gomock.Any(), gomock.Any()).Return(nil, primaryNotFound),
					client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).Return(nil, internalErr),
				)
			},
			wantErr: internalErr,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := historyservicemock.NewMockHistoryServiceClient(ctrl)
			tc.setupClient(t, client)

			h := &nexusCompletionHandler{HistoryClient: client}
			req := &nexusrpc.CompletionRequest{State: nexus.OperationStateSucceeded, OperationToken: "operation-token"}

			err := h.completeOperation(context.Background(), log.NewNoopLogger(), tc.token(t), &commonpb.Payload{}, req, nil, !tc.chasmDisabled)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestCompleteChasmOperation_CanceledBareFailure guards bare canceled failures
// on the CHASM async completion path.
func TestCompleteChasmOperation_CanceledBareFailure(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := historyservicemock.NewMockHistoryServiceClient(ctrl)
	var captured *historyservice.CompleteNexusOperationChasmRequest
	client.EXPECT().CompleteNexusOperationChasm(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *historyservice.CompleteNexusOperationChasmRequest, _ ...grpc.CallOption) (*historyservice.CompleteNexusOperationChasmResponse, error) {
			captured = req
			return &historyservice.CompleteNexusOperationChasmResponse{}, nil
		})

	h := &nexusCompletionHandler{HistoryClient: client}
	req := &nexusrpc.CompletionRequest{
		State: nexus.OperationStateCanceled,
		Error: &nexus.OperationError{
			State:           nexus.OperationStateCanceled,
			OriginalFailure: &nexus.Failure{Message: "operation canceled"},
		},
	}
	require.NoError(t, h.completeChasmOperation(context.Background(), log.NewNoopLogger(), chasmCompletionToken(t), nil, req, nil))
	require.NotNil(t, captured.GetFailure().GetCanceledFailureInfo(),
		"bare canceled failures must carry CanceledFailureInfo")
}

func TestNexusCompletionInterceptRequest_NotFoundAuthorizerError(t *testing.T) {
	testCases := []struct {
		name                   string
		authErr                error
		exposeAuthorizerErrors bool
		wantErrType            nexus.HandlerErrorType
		wantErrMsg             string
		wantOutcome            string
		wantErrorLog           bool
	}{
		{
			name:        "marked NotFound preserves message and tags unauthorized",
			authErr:     authorization.NewNotFoundError(`endpoint "foo" not found`),
			wantErrType: nexus.HandlerErrorTypeNotFound,
			wantErrMsg:  `endpoint "foo" not found`,
			wantOutcome: "unauthorized",
		},
		{
			name:                   "unmarked NotFound with exposeAuthorizerErrors tags internal_auth_error and hides details",
			authErr:                serviceerror.NewNotFound("internal namespace detail"),
			exposeAuthorizerErrors: true,
			wantErrType:            nexus.HandlerErrorTypeNotFound,
			wantErrMsg:             "not found",
			wantOutcome:            "internal_auth_error",
			wantErrorLog:           true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockLogger := log.NewMockLogger(ctrl)
			if tc.wantErrorLog {
				mockLogger.EXPECT().Error(gomock.Any(), gomock.Any()).MinTimes(1)
			}

			ns := namespace.NewLocalNamespaceForTest(
				&persistencespb.NamespaceInfo{Id: "ns-id", Name: "test-namespace", State: enumspb.NAMESPACE_STATE_REGISTERED},
				&persistencespb.NamespaceConfig{},
				"active-cluster",
			)
			authInterceptor := authorization.NewInterceptor(
				nil,
				funcAuthorizer(func(context.Context, *authorization.Claims, *authorization.CallTarget) (authorization.Result, error) {
					return authorization.Result{}, tc.authErr
				}),
				metrics.NoopMetricsHandler,
				mockLogger,
				mockNamespaceChecker(ns.Name()),
				nil,
				"",
				"",
				dynamicconfig.GetBoolPropertyFn(tc.exposeAuthorizerErrors),
				dynamicconfig.GetBoolPropertyFn(false),
				dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
				dynamicconfig.GetBoolPropertyFn(false),
			)

			rCtx := &requestContext{
				nexusCompletionHandler: &nexusCompletionHandler{
					AuthInterceptor: authInterceptor,
					Config: &Config{
						NexusEnforceJWTAudience: dynamicconfig.GetBoolPropertyFn(false),
					},
				},
				namespace: ns,
				logger:    mockLogger,
			}

			err := rCtx.interceptRequest(context.Background(), &nexusrpc.CompletionRequest{
				HTTPRequest: httptest.NewRequest(http.MethodPost, "/", nil),
			})
			var handlerError *nexus.HandlerError
			require.ErrorAs(t, err, &handlerError)
			require.Equal(t, tc.wantErrType, handlerError.Type)
			require.Equal(t, tc.wantErrMsg, handlerError.Message)
			require.Equal(t, metrics.OutcomeTag(tc.wantOutcome), rCtx.outcomeTag)
		})
	}
}
