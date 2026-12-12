package grpcfaults_test

import (
	"context"
	"io"
	"net"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type interceptorSuite struct {
	parallelsuite.Suite[*interceptorSuite]
}

func TestInterceptorSuite(t *testing.T) {
	parallelsuite.Run(t, &interceptorSuite{})
}

func (s *interceptorSuite) TestHandlerScope() {
	const method = "/test.Service/Start"
	for _, tc := range []struct {
		name       string
		registry   *failpoint.Registry
		configured bool
	}{
		{name: "nil registry"},
		{name: "unconfigured registry", registry: failpoint.NewRegistry()},
		{name: "configured registry", registry: failpoint.NewRegistry(), configured: true},
	} {
		s.Run(tc.name, func(s *interceptorSuite) {
			var requestScope failpoint.Scope
			if tc.configured {
				fp := failpoint.New(grpcfaults.Call.After())
				fp.Return(nil)
				tc.registry.Set(fp, failpoint.AnyScope)
				requestScope = failpoint.Scope{failpointscope.NamespaceID.Is("target-id"), failpointscope.RPCMethod.Is(method)}
			}
			resolve := func(name namespace.Name) namespace.ID {
				s.True(tc.configured, "namespace lookup with an inactive registry")
				s.Equal(namespace.Name("target"), name)
				return "target-id"
			}
			ctx := s.Context()
			request := &workflowservice.StartWorkflowExecutionRequest{Namespace: "target"}
			unary := grpcfaults.UnaryServerInterceptor(tc.registry, resolve)
			unaryHandler := func(ctx context.Context, _ any) (any, error) {
				if !tc.configured {
					s.Same(s.Context(), ctx)
				}
				s.Equal(requestScope, failpoint.ScopeFrom(ctx))
				return nil, nil
			}
			if unary == nil {
				_, err := unaryHandler(ctx, request)
				s.NoError(err)
			} else {
				_, err := unary(ctx, request, &grpc.UnaryServerInfo{FullMethod: method}, unaryHandler)
				s.NoError(err)
			}

			stream := grpcfaults.StreamServerInterceptor(tc.registry, resolve)
			serverStream := &requestStream{ctx: ctx}
			streamHandler := func(_ any, stream grpc.ServerStream) error {
				// Before the first message the stream carries no scope.
				s.Empty(failpoint.ScopeFrom(stream.Context()))
				if !tc.configured {
					s.Same(serverStream, stream)
				}
				var message workflowservice.StartWorkflowExecutionRequest
				s.NoError(stream.RecvMsg(&message))
				s.Equal(requestScope, failpoint.ScopeFrom(stream.Context()))
				s.ErrorIs(stream.RecvMsg(&message), io.EOF)
				s.Equal(requestScope, failpoint.ScopeFrom(stream.Context()))
				return nil
			}
			if stream == nil {
				s.NoError(streamHandler(nil, serverStream))
			} else {
				s.NoError(stream(nil, serverStream, &grpc.StreamServerInfo{FullMethod: method}, streamHandler))
			}
		})
	}
}

type requestStream struct {
	grpc.ServerStream
	ctx      context.Context
	received bool
}

func (s *requestStream) Context() context.Context { return s.ctx }

func (s *requestStream) RecvMsg(message any) error {
	if s.received {
		return io.EOF
	}
	s.received = true
	message.(*workflowservice.StartWorkflowExecutionRequest).Namespace = "target"
	return nil
}

func (s *interceptorSuite) TestNamespaceLookupFaultByNameAndID() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key:                   "grpc.before",
		Scope:                 failpointscope.NamespaceID.Matches("target-id"),
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{Errors: []error{faultinjection.ErrRuleUnavailable}}},
	}}}))

	for _, tc := range []struct {
		name, method string
		request      any
		wantLookup   bool
	}{
		{
			name:       "DescribeNamespace by name",
			method:     workflowservice.WorkflowService_DescribeNamespace_FullMethodName,
			request:    &workflowservice.DescribeNamespaceRequest{Namespace: "target"},
			wantLookup: true,
		},
		{
			name:    "DescribeNamespace by ID",
			method:  workflowservice.WorkflowService_DescribeNamespace_FullMethodName,
			request: &workflowservice.DescribeNamespaceRequest{Id: "target-id"},
		},
		{
			name:       "GetNamespace by name",
			method:     adminservice.AdminService_GetNamespace_FullMethodName,
			request:    &adminservice.GetNamespaceRequest{Attributes: &adminservice.GetNamespaceRequest_Namespace{Namespace: "target"}},
			wantLookup: true,
		},
		{
			name:    "GetNamespace by ID",
			method:  adminservice.AdminService_GetNamespace_FullMethodName,
			request: &adminservice.GetNamespaceRequest{Attributes: &adminservice.GetNamespaceRequest_Id{Id: "target-id"}},
		},
	} {
		s.Run(tc.name, func(s *interceptorSuite) {
			intercept := grpcfaults.UnaryServerInterceptor(registry, func(name namespace.Name) namespace.ID {
				s.True(tc.wantLookup, "unexpected namespace lookup")
				s.Equal(namespace.Name("target"), name)
				return "target-id"
			})
			_, err := intercept(s.Context(), tc.request, &grpc.UnaryServerInfo{FullMethod: tc.method},
				func(context.Context, any) (any, error) { return nil, nil })
			s.ErrorIs(err, faultinjection.ErrRuleUnavailable)
		})
	}
}

func (s *interceptorSuite) TestRuleScopedByNamespaceIDAndMethod() {
	for _, key := range []failpoint.FaultKey{grpcfaults.Call.Before(), grpcfaults.Call.After()} {
		s.Run(key.Name(), func(s *interceptorSuite) {
			registry := failpoint.NewRegistry()
			spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key:                   key.Name(),
				ActivationProbability: new(1.0),
				Scope:                 map[string]string{failpointscope.NamespaceIDName: "target-id", failpointscope.RPCMethodName: "/test.Service/Start"},
				FireProbability:       new(1.0),
				Errors:                map[string]*float64{"persistence.Unavailable": new(1.0)},
			}}}
			rules, err := spec.Resolve(failpointscope.RuleDimensions, 0)
			s.NoError(err)
			s.NoError(registry.SetRules(rules))

			start := &workflowservice.StartWorkflowExecutionRequest{Namespace: "target"}
			startWithID := struct {
				*workflowservice.StartWorkflowExecutionRequest
				*matchingservice.AddWorkflowTaskRequest
			}{start, &matchingservice.AddWorkflowTaskRequest{NamespaceId: "target-id"}}
			for _, tc := range []struct {
				name, method string
				req          any
				noResolver   bool
				lookupName   namespace.Name
				want         error
			}{
				{name: "matching namespace name resolves to ID", method: "/test.Service/Start", req: start, lookupName: "target", want: faultinjection.ErrRuleUnavailable},
				{name: "another namespace", method: "/test.Service/Start", req: &matchingservice.AddWorkflowTaskRequest{NamespaceId: "other-id"}},
				{name: "another method", method: "/test.Service/Stop", req: startWithID},
				{name: "namespace ID bypasses resolver", method: "/test.Service/Start", req: startWithID, want: faultinjection.ErrRuleUnavailable},
				{
					name: "namespace name without resolver", method: "/test.Service/Start", noResolver: true,
					req: &workflowservice.StartWorkflowExecutionRequest{Namespace: "target-id"},
				},
			} {
				s.Run(tc.name, func(s *interceptorSuite) {
					var resolveNamespaceID func(namespace.Name) namespace.ID
					if !tc.noResolver {
						resolveNamespaceID = func(name namespace.Name) namespace.ID {
							s.NotEmpty(tc.lookupName, "unexpected namespace lookup")
							s.Equal(tc.lookupName, name)
							return namespace.ID(name + "-id")
						}
					}
					intercept := grpcfaults.UnaryServerInterceptor(registry, resolveNamespaceID)
					resp, err := intercept(s.Context(), tc.req, &grpc.UnaryServerInfo{FullMethod: tc.method},
						func(context.Context, any) (any, error) { return "response", nil })
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Equal("response", resp)
					}
				})
			}
		})
	}
}

const healthWatch = "/grpc.health.v1.Health/Watch"

// watch starts a server whose stream interceptor reads registry, and returns the client side of a
// Watch stream, which is a server stream.
func (s *interceptorSuite) watch(registry *failpoint.Registry) healthpb.Health_WatchClient {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.ChainStreamInterceptor(grpcfaults.StreamServerInterceptor(registry, nil)))
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	go func() { _ = server.Serve(listener) }()
	s.T().Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///grpcfaults",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	s.NoError(err)
	s.T().Cleanup(func() { s.NoError(conn.Close()) })
	stream, err := healthpb.NewHealthClient(conn).Watch(context.Background(), &healthpb.HealthCheckRequest{})
	s.NoError(err)
	return stream
}

func (s *interceptorSuite) registryWithRule(key, method string) *failpoint.Registry {
	spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key:                   key,
		ActivationProbability: new(1.0),
		Scope:                 map[string]string{failpointscope.RPCMethodName: method},
		FireProbability:       new(1.0),
		Errors:                map[string]*float64{"persistence.Unavailable": new(1.0)},
	}}}
	rules, err := spec.Resolve(failpointscope.RuleDimensions, 0)
	s.NoError(err)
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(rules))
	return registry
}

func (s *interceptorSuite) TestRuleFailsASendOfTheScopedMethod() {
	stream := s.watch(s.registryWithRule(grpcfaults.StreamSend.Before().Name(), healthWatch))
	_, err := stream.Recv()
	// The health service ends a Watch with Canceled when a send fails.
	s.Equal(codes.Canceled, status.Code(err))
}

func (s *interceptorSuite) TestRuleOfAnotherMethodLeavesTheStreamAlone() {
	stream := s.watch(s.registryWithRule(grpcfaults.StreamSend.Before().Name(), "/grpc.health.v1.Health/Check"))
	response, err := stream.Recv()
	s.NoError(err)
	s.Equal(healthpb.HealthCheckResponse_SERVING, response.GetStatus())
}
