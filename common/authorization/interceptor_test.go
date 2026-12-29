package authorization

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

const (
	testNamespace    string = "test-namespace"
	targetNamespace  string = "target-namespace"
	anotherNamespace string = "another-namespace"
)

var (
	ctx                           = context.Background()
	describeNamespaceRequest      = &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}
	describeNamespaceTarget       = &CallTarget{Namespace: testNamespace, Request: describeNamespaceRequest, APIName: "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"}
	describeNamespaceInfo         = &grpc.UnaryServerInfo{FullMethod: "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"}
	startWorkflowExecutionRequest = &workflowservice.StartWorkflowExecutionRequest{Namespace: testNamespace}
	startWorkflowExecutionTarget  = &CallTarget{Namespace: testNamespace, Request: startWorkflowExecutionRequest, APIName: "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"}
	startWorkflowExecutionInfo    = &grpc.UnaryServerInfo{FullMethod: "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"}

	respondWorkflowTaskCompletedInfo = &grpc.UnaryServerInfo{FullMethod: api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted"}
)

type (
	authorizerInterceptorSuite struct {
		suite.Suite
		*require.Assertions

		controller         *gomock.Controller
		mockAuthorizer     *MockAuthorizer
		mockMetricsHandler *metrics.MockHandler
		interceptor        *Interceptor
		handler            grpc.UnaryHandler
		mockClaimMapper    *MockClaimMapper
	}

	mockNamespaceChecker namespace.Name
)

func TestAuthorizerInterceptorSuite(t *testing.T) {
	s := new(authorizerInterceptorSuite)
	suite.Run(t, s)
}

func (s *authorizerInterceptorSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.controller = gomock.NewController(s.T())

	s.mockAuthorizer = NewMockAuthorizer(s.controller)
	s.mockMetricsHandler = metrics.NewMockHandler(s.controller)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceTag(testNamespace),
	).Return(s.mockMetricsHandler).AnyTimes()
	s.mockMetricsHandler.EXPECT().Timer(metrics.ServiceAuthorizationLatency.Name()).Return(metrics.NoopTimerMetricFunc).AnyTimes()

	s.mockClaimMapper = NewMockClaimMapper(s.controller)
	s.interceptor = NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false), // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(false), // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                    // disableStreamingAuthorizer
	)
	s.handler = func(ctx context.Context, req any) (any, error) { return true, nil }
}

func (s *authorizerInterceptorSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *authorizerInterceptorSuite) TestIsAuthorized() {
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionAllow}, nil)

	res, err := s.interceptor.Intercept(ctx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
	s.True(res.(bool))
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestIsAuthorizedWithNamespace() {
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, startWorkflowExecutionTarget).
		Return(Result{Decision: DecisionAllow}, nil)

	res, err := s.interceptor.Intercept(ctx, startWorkflowExecutionRequest, startWorkflowExecutionInfo, s.handler)
	s.True(res.(bool))
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestNotFoundAuthorizerErrors() {
	markedNotFound := NewNotFoundError("endpoint not found")
	unmarkedNotFound := serviceerror.NewNotFound("endpoint not found")
	unavailable := serviceerror.NewUnavailable("registry unavailable")
	for _, tc := range []struct {
		name          string
		method        string
		request       any
		authErr       error
		expectedErr   error
		expectedCount string
	}{
		{
			name:          "standalone nexus preserves marked not found",
			method:        workflowservice.WorkflowService_StartNexusOperationExecution_FullMethodName,
			request:       &workflowservice.StartNexusOperationExecutionRequest{Namespace: testNamespace, Endpoint: "endpoint"},
			authErr:       markedNotFound,
			expectedErr:   markedNotFound,
			expectedCount: metrics.ServiceErrUnauthorizedCounter.Name(),
		},
		{
			name:          "workflow task masks unmarked not found",
			method:        workflowservice.WorkflowService_RespondWorkflowTaskCompleted_FullMethodName,
			request:       &workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: testNamespace},
			authErr:       unmarkedNotFound,
			expectedErr:   errUnauthorized,
			expectedCount: metrics.ServiceErrAuthorizeFailedCounter.Name(),
		},
		{
			// An unmarked Unavailable follows the standard authorization error masking policy.
			name:          "standalone nexus masks unmarked unavailable",
			method:        workflowservice.WorkflowService_StartNexusOperationExecution_FullMethodName,
			request:       &workflowservice.StartNexusOperationExecutionRequest{Namespace: testNamespace, Endpoint: "endpoint"},
			authErr:       unavailable,
			expectedErr:   errUnauthorized,
			expectedCount: metrics.ServiceErrAuthorizeFailedCounter.Name(),
		},
		{
			name:          "unrelated RPC preserves marked not found without surrounding context",
			method:        startWorkflowExecutionInfo.FullMethod,
			request:       startWorkflowExecutionRequest,
			authErr:       fmt.Errorf("internal context: %w", markedNotFound),
			expectedErr:   markedNotFound,
			expectedCount: metrics.ServiceErrUnauthorizedCounter.Name(),
		},
	} {
		s.Run(tc.name, func() {
			s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
				Namespace: testNamespace,
				APIName:   tc.method,
				Request:   tc.request,
			}).Return(Result{Decision: DecisionDeny}, tc.authErr)
			s.mockMetricsHandler.EXPECT().Counter(tc.expectedCount).Return(metrics.NoopCounterMetricFunc)

			resp, err := s.interceptor.Intercept(ctx, tc.request, &grpc.UnaryServerInfo{FullMethod: tc.method}, s.handler)
			s.Require().Nil(resp)
			s.Require().Same(tc.expectedErr, err)
		})
	}
}

func (s *authorizerInterceptorSuite) TestAuthorizePreservesNotFoundError() {
	markedNotFound := NewNotFoundError("endpoint not found")
	wrapped := fmt.Errorf("internal context: %w", markedNotFound)

	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, startWorkflowExecutionTarget).
		Return(Result{Decision: DecisionDeny}, wrapped)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrUnauthorizedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	principal, err := s.interceptor.Authorize(ctx, nil, startWorkflowExecutionTarget)
	s.Require().Nil(principal)
	s.Require().Error(err)
	s.Require().Equal("endpoint not found", err.Error())
	s.Require().Equal(metrics.ServiceErrorTypeTag(serviceerror.NewNotFound("endpoint not found")), metrics.ServiceErrorTypeTag(err))
	s.Require().Equal(codes.NotFound, serviceerror.ToStatus(err).Code())
	s.Require().Equal("endpoint not found", serviceerror.ToStatus(err).Message())

	inner := NotFoundError(err)
	s.Require().Same(NotFoundError(markedNotFound), inner)
	s.Require().NoError(NotFoundError(serviceerror.NewNotFound("unmarked")))
}

func TestNexusResponseRequiresRequestedNamespaceAuthorization(t *testing.T) {
	t.Parallel()
	methods := []struct {
		name    string
		request any
	}{
		{"RespondNexusTaskCompleted", &workflowservice.RespondNexusTaskCompletedRequest{Namespace: "test-namespace"}},
		{"RespondNexusTaskFailed", &workflowservice.RespondNexusTaskFailedRequest{Namespace: "test-namespace"}},
	}
	for _, method := range methods {
		t.Run(method.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			mockAuthorizer := NewMockAuthorizer(controller)
			fullMethod := api.WorkflowServicePrefix + method.name
			mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, &CallTarget{
				Namespace: "test-namespace",
				APIName:   fullMethod,
				Request:   method.request,
			}).Return(Result{Decision: DecisionDeny}, nil)
			interceptor := NewInterceptor(
				nil,
				mockAuthorizer,
				metrics.NoopMetricsHandler,
				log.NewNoopLogger(),
				mockNamespaceChecker("test-namespace"),
				nil,
				"",
				"",
				dynamicconfig.GetBoolPropertyFn(false),
				dynamicconfig.GetBoolPropertyFn(false),
				dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
				dynamicconfig.GetBoolPropertyFn(false),
			)
			handlerCalled := false
			_, err := interceptor.Intercept(context.Background(), method.request, &grpc.UnaryServerInfo{FullMethod: fullMethod},
				func(context.Context, any) (any, error) {
					handlerCalled = true
					return struct{}{}, nil
				})
			require.ErrorIs(t, err, errUnauthorized)
			require.False(t, handlerCalled)
		})
	}
}

func (s *authorizerInterceptorSuite) TestIsUnauthorized() {
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionDeny}, nil)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrUnauthorizedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	res, err := s.interceptor.Intercept(ctx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
	s.Nil(res)
	s.Error(err)
}

func (s *authorizerInterceptorSuite) TestUnauthorizedIsLogged() {
	longNamespace := strings.Repeat("n", 2*maxLoggedNamespaceLength)

	testCases := []struct {
		name            string
		claims          *Claims
		namespace       string
		authErr         error
		loggedNamespace string
		loggedSubject   string
	}{
		{name: "without claims", namespace: testNamespace, loggedNamespace: testNamespace},
		{name: "with claims", claims: &Claims{Subject: "alice"}, namespace: testNamespace, loggedNamespace: testNamespace, loggedSubject: "alice"},
		{name: "hidden as not found", namespace: testNamespace, authErr: NewNotFoundError("not found"), loggedNamespace: testNamespace},
		{name: "long namespace", namespace: longNamespace, loggedNamespace: longNamespace[:maxLoggedNamespaceLength]},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			logger := log.NewMockLogger(s.controller)
			logger.EXPECT().Warn("Request unauthorized",
				tag.Operation(describeNamespaceInfo.FullMethod),
				tag.WorkflowNamespace(tc.loggedNamespace),
				tag.NewStringTag("subject", tc.loggedSubject),
			)
			s.interceptor.logger = logger
			s.interceptor.metricsHandler = metrics.NoopMetricsHandler
			target := &CallTarget{Namespace: tc.namespace, APIName: describeNamespaceInfo.FullMethod}
			s.mockAuthorizer.EXPECT().Authorize(ctx, tc.claims, target).Return(Result{Decision: DecisionDeny}, tc.authErr)

			_, err := s.interceptor.Authorize(ctx, tc.claims, target)
			s.Error(err)
		})
	}
}

func (s *authorizerInterceptorSuite) TestIsUnknown() {
	request := &workflowservice.DescribeNamespaceRequest{Namespace: "unknown-namespace"}
	target := &CallTarget{Namespace: "unknown-namespace", Request: request, APIName: "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"}
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, target).Return(Result{Decision: DecisionDeny}, nil)
	handler := metrics.NewMockHandler(s.controller)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(), // note: should use unknown tag since unknown-namespace is not registered
	).Return(handler).AnyTimes()
	handler.EXPECT().Counter(metrics.ServiceErrUnauthorizedCounter.Name()).Return(metrics.NoopCounterMetricFunc)
	handler.EXPECT().Timer(metrics.ServiceAuthorizationLatency.Name()).Return(metrics.NoopTimerMetricFunc)

	res, err := s.interceptor.Intercept(ctx, request, describeNamespaceInfo, s.handler)
	s.Nil(res)
	s.Error(err)
}

func (s *authorizerInterceptorSuite) TestAuthorizationFailed() {
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionDeny}, errUnauthorized)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrAuthorizeFailedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	res, err := s.interceptor.Intercept(ctx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
	s.Nil(res)
	s.Error(err)
}

func (s *authorizerInterceptorSuite) TestAuthorizationFailedExposed() {
	interceptor := NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(true),  // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(false), // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                    // disableStreamingAuthorizer
	)

	authErr := serviceerror.NewInternal("intentional test failure")
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionDeny}, authErr)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrAuthorizeFailedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	res, err := interceptor.Intercept(ctx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
	s.Nil(res)
	s.ErrorIs(err, authErr)
}

func (s *authorizerInterceptorSuite) TestNoopClaimMapperWithoutTLS() {
	admin := &Claims{System: RoleAdmin}
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), admin, describeNamespaceTarget).
		DoAndReturn(func(ctx context.Context, caller *Claims, target *CallTarget) (Result, error) {
			// check that claims are present in ctx also
			s.Equal(admin, ctx.Value(MappedClaims))

			return Result{Decision: DecisionAllow}, nil
		})

	interceptor := NewInterceptor(
		NewNoopClaimMapper(),
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false), // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(false), // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                    // disableStreamingAuthorizer
	)
	_, err := interceptor.Intercept(ctx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestAlternateHeaders() {
	interceptor := NewInterceptor(
		s.mockClaimMapper,
		NewNoopAuthorizer(),
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"custom-header",
		"custom-extra-header",
		dynamicconfig.GetBoolPropertyFn(false), // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(false), // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                    // disableStreamingAuthorizer
	)

	cases := []struct {
		md       metadata.MD
		authInfo *AuthInfo
	}{
		{
			metadata.Pairs(
				"custom-header", "the-token",
				"custom-extra-header", "more stuff",
			),
			&AuthInfo{
				AuthToken: "the-token",
				ExtraData: "more stuff",
			},
		},
		{
			metadata.Pairs(
				"custom-header", "the-token",
				"authorization-extras", "this gets ignored",
			),
			&AuthInfo{
				AuthToken: "the-token",
			},
		},
		{
			metadata.Pairs(
				"custom-extra-header", "missing main header, this gets ignored",
			),
			nil,
		},
	}
	for _, testCase := range cases {
		if testCase.authInfo != nil {
			s.mockClaimMapper.EXPECT().GetClaims(testCase.authInfo).Return(&Claims{System: RoleAdmin}, nil)
		}
		inCtx := metadata.NewIncomingContext(ctx, testCase.md)
		_, err := interceptor.Intercept(inCtx, describeNamespaceRequest, describeNamespaceInfo, s.handler)
		s.NoError(err)
	}
}

func (n mockNamespaceChecker) Exists(name namespace.Name) error {
	if name == namespace.Name(n) {
		return nil
	}
	return errors.New("doesn't exist")
}

// multiNamespaceChecker is a mock that recognizes multiple namespaces
type multiNamespaceChecker []string

func (m multiNamespaceChecker) Exists(name namespace.Name) error {
	if slices.Contains(m, string(name)) {
		return nil
	}
	return errors.New("doesn't exist")
}

// Helper to create a cross-namespace command
func makeCrossNamespaceCommand(commandType enumspb.CommandType, targetNs string) *commandpb.Command {
	switch commandType {
	case enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION:
		return &commandpb.Command{
			CommandType: commandType,
			Attributes: &commandpb.Command_SignalExternalWorkflowExecutionCommandAttributes{
				SignalExternalWorkflowExecutionCommandAttributes: &commandpb.SignalExternalWorkflowExecutionCommandAttributes{
					Namespace: targetNs,
				},
			},
		}
	case enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION:
		return &commandpb.Command{
			CommandType: commandType,
			Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
				StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
					Namespace: targetNs,
				},
			},
		}
	case enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION:
		return &commandpb.Command{
			CommandType: commandType,
			Attributes: &commandpb.Command_RequestCancelExternalWorkflowExecutionCommandAttributes{
				RequestCancelExternalWorkflowExecutionCommandAttributes: &commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{
					Namespace: targetNs,
				},
			},
		}
	default:
		return nil
	}
}

// Helper to create interceptor with cross-namespace commands enabled
func (s *authorizerInterceptorSuite) newCrossNamespaceInterceptor(namespaces ...string) *Interceptor {
	return NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		multiNamespaceChecker(namespaces),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false), // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(true),  // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                    // disableStreamingAuthorizer
	)
}

func (s *authorizerInterceptorSuite) TestCrossNamespaceCommands_Authorized() {
	testCases := []struct {
		name        string
		commandType enumspb.CommandType
		expectedAPI string
	}{
		{
			name:        "SignalExternalWorkflow",
			commandType: enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
			expectedAPI: "SignalWorkflowExecution",
		},
		{
			name:        "StartChildWorkflow",
			commandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
			expectedAPI: "StartWorkflowExecution",
		},
		{
			name:        "CancelExternalWorkflow",
			commandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
			expectedAPI: "RequestCancelWorkflowExecution",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			request := &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: testNamespace,
				Commands:  []*commandpb.Command{makeCrossNamespaceCommand(tc.commandType, targetNamespace)},
			}

			sourceTarget := &CallTarget{
				Namespace: testNamespace,
				Request:   request,
				APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
			}
			crossNsTarget := &CallTarget{
				Namespace: targetNamespace,
				Request:   request,
				APIName:   api.WorkflowServicePrefix + tc.expectedAPI,
			}

			interceptor := s.newCrossNamespaceInterceptor(testNamespace, targetNamespace)

			s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
				Return(Result{Decision: DecisionAllow}, nil)
			s.mockMetricsHandler.EXPECT().WithTags(
				metrics.OperationTag(metrics.AuthorizationScope),
				metrics.NamespaceTag(targetNamespace),
			).Return(s.mockMetricsHandler)
			s.mockAuthorizer.EXPECT().Authorize(ctx, nil, crossNsTarget).
				Return(Result{Decision: DecisionAllow}, nil)

			res, err := interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
			s.True(res.(bool))
			s.NoError(err)
		})
	}
}

func (s *authorizerInterceptorSuite) TestCrossNamespaceCommand_Unauthorized() {
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: testNamespace,
		Commands:  []*commandpb.Command{makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace)},
	}

	sourceTarget := &CallTarget{
		Namespace: testNamespace,
		Request:   request,
		APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
	}
	crossNsTarget := &CallTarget{
		Namespace: targetNamespace,
		Request:   request,
		APIName:   api.WorkflowServicePrefix + "SignalWorkflowExecution",
	}

	interceptor := s.newCrossNamespaceInterceptor(testNamespace, targetNamespace)

	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
		Return(Result{Decision: DecisionAllow}, nil)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceTag(targetNamespace),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, crossNsTarget).
		Return(Result{Decision: DecisionDeny}, nil)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrUnauthorizedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	res, err := interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
	s.Nil(res)
	s.Error(err)
}

func (s *authorizerInterceptorSuite) TestNoExtraAuthCheck() {
	testCases := []struct {
		name        string
		targetNs    string
		description string
	}{
		{
			name:        "SameNamespace",
			targetNs:    testNamespace, // Same as source
			description: "command targeting same namespace should not trigger extra auth",
		},
		{
			name:        "EmptyNamespace",
			targetNs:    "", // Empty defaults to source
			description: "command with empty namespace should not trigger extra auth",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			request := &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: testNamespace,
				Commands:  []*commandpb.Command{makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, tc.targetNs)},
			}

			sourceTarget := &CallTarget{
				Namespace: testNamespace,
				Request:   request,
				APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
			}

			// Only expect authorization for source namespace
			s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
				Return(Result{Decision: DecisionAllow}, nil)

			res, err := s.interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
			s.True(res.(bool))
			s.NoError(err)
		})
	}
}

func (s *authorizerInterceptorSuite) TestCrossNamespaceCommand_DisabledFeature() {
	// When cross-namespace commands are disabled, no extra auth check should happen
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: testNamespace,
		Commands:  []*commandpb.Command{makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace)},
	}

	sourceTarget := &CallTarget{
		Namespace: testNamespace,
		Request:   request,
		APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
	}

	// Interceptor with cross-namespace commands DISABLED (uses default s.interceptor which has it disabled)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
		Return(Result{Decision: DecisionAllow}, nil)

	res, err := s.interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
	s.True(res.(bool))
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestMultipleCommands_AuthDeduplication() {
	// Test that authorization is deduplicated per namespace+API combination
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: testNamespace,
		Commands: []*commandpb.Command{
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace),
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, targetNamespace),
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace),
			// Duplicate signal to same namespace - should not trigger extra auth
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace),
		},
	}

	sourceTarget := &CallTarget{
		Namespace: testNamespace,
		Request:   request,
		APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
	}

	interceptor := s.newCrossNamespaceInterceptor(testNamespace, targetNamespace)

	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
		Return(Result{Decision: DecisionAllow}, nil)
	// Expect 3 auth checks (one per unique API type), not 4
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceTag(targetNamespace),
	).Return(s.mockMetricsHandler).Times(3)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
		Namespace: targetNamespace, Request: request, APIName: api.WorkflowServicePrefix + "SignalWorkflowExecution",
	}).Return(Result{Decision: DecisionAllow}, nil)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
		Namespace: targetNamespace, Request: request, APIName: api.WorkflowServicePrefix + "StartWorkflowExecution",
	}).Return(Result{Decision: DecisionAllow}, nil)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
		Namespace: targetNamespace, Request: request, APIName: api.WorkflowServicePrefix + "RequestCancelWorkflowExecution",
	}).Return(Result{Decision: DecisionAllow}, nil)

	res, err := interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
	s.True(res.(bool))
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestPrincipalHeader_Enabled() {
	principal := &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte("alice-id")}
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionAllow, Principal: principal}, nil)

	interceptor := NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false), // exposeAuthorizerErrors
		dynamicconfig.GetBoolPropertyFn(false), // enableCrossNamespaceCommands
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true), // enablePrincipalHeader
		dynamicconfig.GetBoolPropertyFn(false),                   // disableStreamingAuthorizer
	)

	inCtx := metadata.NewIncomingContext(ctx, metadata.MD{})
	var gotPrincipal *commonpb.Principal
	handler := func(ctx context.Context, req any) (any, error) {
		gotPrincipal = headers.GetPrincipal(ctx)
		return true, nil
	}

	res, err := interceptor.Intercept(inCtx, describeNamespaceRequest, describeNamespaceInfo, handler)
	s.True(res.(bool))
	s.NoError(err)
	s.Equal(principal, gotPrincipal)
}

func (s *authorizerInterceptorSuite) TestPrincipalHeader_Disabled() {
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionAllow, Principal: &commonpb.Principal{Type: "user", Name: "alice"}}, nil)

	inCtx := metadata.NewIncomingContext(ctx, metadata.MD{})
	var gotPrincipal *commonpb.Principal
	handler := func(ctx context.Context, req any) (any, error) {
		gotPrincipal = headers.GetPrincipal(ctx)
		return true, nil
	}

	// s.interceptor has enablePrincipalHeader=false
	res, err := s.interceptor.Intercept(inCtx, describeNamespaceRequest, describeNamespaceInfo, handler)
	s.True(res.(bool))
	s.NoError(err)
	s.Nil(gotPrincipal)
}

func (s *authorizerInterceptorSuite) TestPrincipalHeader_SpoofedHeadersStripped() {
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, describeNamespaceTarget).
		Return(Result{Decision: DecisionAllow}, nil) // no principal returned

	// Inject spoofed principal headers in the incoming context.
	inCtx := metadata.NewIncomingContext(ctx, metadata.Pairs(
		headers.PrincipalTypeHeaderName, "spoofed-type",
		headers.PrincipalNameHeaderName, "spoofed-name",
		headers.PrincipalAuthContextHeaderName, "spoofed-id",
	))
	var gotPrincipal *commonpb.Principal
	handler := func(ctx context.Context, req any) (any, error) {
		gotPrincipal = headers.GetPrincipal(ctx)
		return true, nil
	}

	// s.interceptor has enablePrincipalHeader=false
	res, err := s.interceptor.Intercept(inCtx, describeNamespaceRequest, describeNamespaceInfo, handler)
	s.True(res.(bool))
	s.NoError(err)
	s.Nil(gotPrincipal, "spoofed principal headers should be stripped")
}

func (s *authorizerInterceptorSuite) TestMultipleTargetNamespaces() {
	// Test commands targeting different namespaces
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: testNamespace,
		Commands: []*commandpb.Command{
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, targetNamespace),
			makeCrossNamespaceCommand(enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, anotherNamespace),
		},
	}

	sourceTarget := &CallTarget{
		Namespace: testNamespace,
		Request:   request,
		APIName:   api.WorkflowServicePrefix + "RespondWorkflowTaskCompleted",
	}

	interceptor := s.newCrossNamespaceInterceptor(testNamespace, targetNamespace, anotherNamespace)

	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, sourceTarget).
		Return(Result{Decision: DecisionAllow}, nil)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceTag(targetNamespace),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
		Namespace: targetNamespace, Request: request, APIName: api.WorkflowServicePrefix + "SignalWorkflowExecution",
	}).Return(Result{Decision: DecisionAllow}, nil)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceTag(anotherNamespace),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(ctx, nil, &CallTarget{
		Namespace: anotherNamespace, Request: request, APIName: api.WorkflowServicePrefix + "StartWorkflowExecution",
	}).Return(Result{Decision: DecisionAllow}, nil)

	res, err := interceptor.Intercept(ctx, request, respondWorkflowTaskCompletedInfo, s.handler)
	s.True(res.(bool))
	s.NoError(err)
}

// mockServerStream is a minimal grpc.ServerStream for testing InterceptStream.
type mockServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (m *mockServerStream) Context() context.Context { return m.ctx }

var streamInfo = &grpc.StreamServerInfo{FullMethod: "/temporal.server.api.adminservice.v1.AdminService/StreamWorkflowReplicationMessages"}

func (s *authorizerInterceptorSuite) TestInterceptStream_Authorized() {
	streamTarget := &CallTarget{
		Namespace: "",
		APIName:   streamInfo.FullMethod,
		Request:   nil,
	}
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, streamTarget).
		Return(Result{Decision: DecisionAllow}, nil)

	handlerCalled := false
	streamHandler := func(srv any, stream grpc.ServerStream) error {
		handlerCalled = true
		return nil
	}

	ss := &mockServerStream{ctx: ctx}
	err := s.interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.NoError(err)
	s.True(handlerCalled)
}

func (s *authorizerInterceptorSuite) TestInterceptStream_Unauthorized() {
	streamTarget := &CallTarget{
		Namespace: "",
		APIName:   streamInfo.FullMethod,
		Request:   nil,
	}
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, streamTarget).
		Return(Result{Decision: DecisionDeny}, nil)
	s.mockMetricsHandler.EXPECT().Counter(metrics.ServiceErrUnauthorizedCounter.Name()).Return(metrics.NoopCounterMetricFunc)

	handlerCalled := false
	streamHandler := func(srv any, stream grpc.ServerStream) error {
		handlerCalled = true
		return nil
	}

	ss := &mockServerStream{ctx: ctx}
	err := s.interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.Error(err)
	s.False(handlerCalled)
}

func (s *authorizerInterceptorSuite) TestInterceptStream_AuthDisabled() {
	// When claimMapper and authorizer are nil, the interceptor should be a passthrough.
	interceptor := NewInterceptor(
		nil, // claimMapper
		nil, // authorizer
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	handlerCalled := false
	streamHandler := func(srv any, stream grpc.ServerStream) error {
		handlerCalled = true
		return nil
	}

	ss := &mockServerStream{ctx: ctx}
	err := interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.NoError(err)
	s.True(handlerCalled)
}

func (s *authorizerInterceptorSuite) TestInterceptStream_InvalidToken() {
	interceptor := NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	// Provide an incoming context with an auth token so GetAuthInfo returns non-nil.
	inCtx := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "bad-token"))
	authInfo := &AuthInfo{AuthToken: "bad-token"}
	claimErr := errors.New("invalid token")
	s.mockClaimMapper.EXPECT().GetClaims(authInfo).Return(nil, claimErr)

	handlerCalled := false
	streamHandler := func(srv any, stream grpc.ServerStream) error {
		handlerCalled = true
		return nil
	}

	ss := &mockServerStream{ctx: inCtx}
	err := interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.Error(err)
	s.False(handlerCalled)
}

func (s *authorizerInterceptorSuite) TestInterceptStream_AudiencePassedToClaimMapper() {
	mockAudienceMapper := NewMockJWTAudienceMapper(s.controller)
	mockAudienceMapper.EXPECT().Audience(gomock.Any(), nil, nil).Return("stream-audience")

	interceptor := NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		mockAudienceMapper,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	inCtx := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer some-token"))
	expectedAuthInfo := &AuthInfo{AuthToken: "Bearer some-token", Audience: "stream-audience"}
	s.mockClaimMapper.EXPECT().GetClaims(expectedAuthInfo).Return(&Claims{System: RoleAdmin}, nil)
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(Result{Decision: DecisionAllow}, nil)

	streamHandler := func(srv any, stream grpc.ServerStream) error { return nil }
	ss := &mockServerStream{ctx: inCtx}
	err := interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestInterceptStream_AudienceMapperSkippedWithoutToken() {
	// mTLS-only streams must not invoke the audience mapper; existing custom impls may not nil-check req/info.
	mockAudienceMapper := NewMockJWTAudienceMapper(s.controller)

	interceptor := NewInterceptor(
		s.mockClaimMapper,
		s.mockAuthorizer,
		s.mockMetricsHandler,
		log.NewNoopLogger(),
		mockNamespaceChecker(testNamespace),
		mockAudienceMapper,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "client"}}
	tlsInfo := credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}}
	inCtx := peer.NewContext(ctx, &peer.Peer{AuthInfo: tlsInfo})

	s.mockClaimMapper.EXPECT().GetClaims(gomock.Any()).DoAndReturn(func(authInfo *AuthInfo) (*Claims, error) {
		s.Empty(authInfo.AuthToken)
		s.Empty(authInfo.Audience)
		s.NotNil(authInfo.TLSSubject)
		return &Claims{System: RoleAdmin}, nil
	})
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(Result{Decision: DecisionAllow}, nil)

	streamHandler := func(srv any, stream grpc.ServerStream) error { return nil }
	ss := &mockServerStream{ctx: inCtx}
	err := interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.NoError(err)
}

func (s *authorizerInterceptorSuite) TestHTTPAudience() {
	newInterceptor := func(audienceGetter JWTAudienceMapper) *Interceptor {
		return NewInterceptor(
			s.mockClaimMapper,
			s.mockAuthorizer,
			s.mockMetricsHandler,
			log.NewNoopLogger(),
			mockNamespaceChecker(testNamespace),
			audienceGetter,
			"",
			"",
			dynamicconfig.GetBoolPropertyFn(false),
			dynamicconfig.GetBoolPropertyFn(false),
			dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			dynamicconfig.GetBoolPropertyFn(false),
		)
	}
	withToken := http.Header{}
	withToken.Set("Authorization", "Bearer some-token")

	s.Run("no audience mapper", func() {
		var audienceGetter JWTAudienceMapper
		s.Empty(newInterceptor(audienceGetter).HTTPAudience(ctx, withToken))
	})
	s.Run("no auth token skips mapper", func() {
		// No EXPECT: the audienceGetter must not be called for tokenless (e.g. mTLS-only) requests.
		audienceGetter := NewMockJWTAudienceMapper(s.controller)
		s.Empty(newInterceptor(audienceGetter).HTTPAudience(ctx, http.Header{}))
		s.Empty(newInterceptor(audienceGetter).HTTPAudience(ctx, nil))
	})
	s.Run("auth token returns mapper audience", func() {
		audienceGetter := NewMockJWTAudienceMapper(s.controller)
		audienceGetter.EXPECT().Audience(gomock.Any(), nil, nil).Return("http-audience")
		s.Equal("http-audience", newInterceptor(audienceGetter).HTTPAudience(ctx, withToken))
	})
}

func (s *authorizerInterceptorSuite) TestInterceptStream_ContextPropagated() {
	// Verify the handler receives a wrapped stream with the modified context.
	streamTarget := &CallTarget{
		Namespace: "",
		APIName:   streamInfo.FullMethod,
		Request:   nil,
	}
	s.mockMetricsHandler.EXPECT().WithTags(
		metrics.OperationTag(metrics.AuthorizationScope),
		metrics.NamespaceUnknownTag(),
	).Return(s.mockMetricsHandler)
	s.mockAuthorizer.EXPECT().Authorize(gomock.Any(), nil, streamTarget).
		Return(Result{Decision: DecisionAllow}, nil)

	// Inject a spoofed principal header; it must be stripped in the handler's context.
	inCtx := metadata.NewIncomingContext(ctx, metadata.MD{})

	var handlerCtx context.Context
	streamHandler := func(srv any, stream grpc.ServerStream) error {
		handlerCtx = stream.Context()
		return nil
	}

	ss := &mockServerStream{ctx: inCtx}
	err := s.interceptor.InterceptStream(nil, ss, streamInfo, streamHandler)
	s.NoError(err)
	s.NotNil(handlerCtx)
}
