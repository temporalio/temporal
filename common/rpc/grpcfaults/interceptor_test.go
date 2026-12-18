package grpcfaults_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/namespace"
	_ "go.temporal.io/server/common/persistence/faultinjection" // register the persistence rule errors
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/failpointtest"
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

func (s *interceptorSuite) TestControlServiceBypassesUnaryFaults() {
	registry := failpointtest.NewRegistry(s.T())
	injectedErr := errors.New("injected unary fault")
	for _, key := range []failpoint.FaultKey{grpcfaults.UnaryCall.Before(), grpcfaults.UnaryCall.After()} {
		fp := failpoint.New(key)
		fp.Return(injectedErr)
		registry.Set(fp, failpoint.AnyScope)
	}

	ctx := s.Context()
	intercept := grpcfaults.UnaryServerInterceptor(registry, nil)
	info := &grpc.UnaryServerInfo{FullMethod: failpointservicev1.FailpointService_DisableAllFailpoints_FullMethodName}
	resp, err := intercept(ctx, &failpointservicev1.DisableAllFailpointsRequest{}, info,
		func(handlerCtx context.Context, _ any) (any, error) {
			s.Same(ctx, handlerCtx)
			return "response", nil
		})
	s.NoError(err)
	s.Equal("response", resp)
}

func (s *interceptorSuite) TestHandlerScope() {
	const method = "/test.Service/Start"
	for _, tc := range []struct {
		name        string
		hasRegistry bool
		configured  bool
	}{
		{name: "nil registry"},
		{name: "unconfigured registry", hasRegistry: true},
		{name: "configured registry", hasRegistry: true, configured: true},
	} {
		s.Run(tc.name, func(s *interceptorSuite) {
			var registry *failpoint.Registry
			if tc.hasRegistry {
				registry = failpointtest.NewRegistry(s.T())
			}
			var requestScope failpoint.Scope
			if tc.configured {
				fp := failpoint.New(grpcfaults.UnaryCall.After())
				fp.Return(nil)
				registry.Set(fp, failpoint.AnyScope)
				requestScope = failpoint.Scope{failpointscope.Endpoint.Is(method), failpointscope.NamespaceID.Is("target-id")}
			}
			resolver := func(s *interceptorSuite) func(namespace.Name) namespace.ID {
				return func(name namespace.Name) namespace.ID {
					s.True(tc.configured, "namespace lookup with an inactive registry")
					s.Equal(namespace.Name("target"), name)
					return "target-id"
				}
			}

			s.Run("unary", func(s *interceptorSuite) {
				ctx := s.Context()
				request := &workflowservice.StartWorkflowExecutionRequest{Namespace: "target"}
				unary := grpcfaults.UnaryServerInterceptor(registry, resolver(s))
				handler := func(ctx context.Context, _ any) (any, error) {
					if !tc.configured {
						s.Same(s.Context(), ctx)
					}
					s.Equal(requestScope, failpoint.ScopeFrom(ctx))
					return nil, nil
				}
				if unary == nil {
					_, err := handler(ctx, request)
					s.NoError(err)
				} else {
					_, err := unary(ctx, request, &grpc.UnaryServerInfo{FullMethod: method}, handler)
					s.NoError(err)
				}
			})

			s.Run("stream", func(s *interceptorSuite) {
				stream := grpcfaults.StreamServerInterceptor(registry, resolver(s))
				serverStream := &requestStream{ctx: s.Context()}
				handler := func(_ any, stream grpc.ServerStream) error {
					// Before the first message the stream carries no scope.
					s.Empty(failpoint.ScopeFrom(stream.Context()))
					if registry == nil {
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
					s.NoError(handler(nil, serverStream))
				} else {
					s.NoError(stream(nil, serverStream, &grpc.StreamServerInfo{FullMethod: method}, handler))
				}
			})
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

func (s *interceptorSuite) TestRuleScopedByNamespaceIDAndMethod() {
	injectedErr, err := failpoint.ResolveError("persistence.unavailable")
	s.NoError(err)
	key := grpcfaults.UnaryCall.Before()
	registry := failpointtest.NewRegistry(s.T())
	spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key:                   key.Name(),
		ActivationProbability: new(1.0),
		Scope:                 map[string]string{failpointscope.NamespaceIDName: "target-id", failpointscope.EndpointName: "/test.Service/Start"},
		FireProbability:       new(1.0),
		Errors:                map[string]*float64{"persistence.unavailable": new(1.0)},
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
		{name: "matching namespace name resolves to ID", method: "/test.Service/Start", req: start, lookupName: "target", want: injectedErr},
		{name: "another namespace", method: "/test.Service/Start", req: &matchingservice.AddWorkflowTaskRequest{NamespaceId: "other-id"}},
		{name: "another method", method: "/test.Service/Stop", req: startWithID},
		{name: "namespace ID bypasses resolver", method: "/test.Service/Start", req: startWithID, want: injectedErr},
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

func (s *interceptorSuite) registryWithRule(t testing.TB, key, method string) *failpoint.Registry {
	spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key:                   key,
		ActivationProbability: new(1.0),
		Scope:                 map[string]string{failpointscope.EndpointName: method},
		FireProbability:       new(1.0),
		Errors:                map[string]*float64{"persistence.unavailable": new(1.0)},
	}}}
	rules, err := spec.Resolve(failpointscope.RuleDimensions, 0)
	s.NoError(err)
	registry := failpointtest.NewRegistry(t)
	s.NoError(registry.SetRules(rules))
	return registry
}

func (s *interceptorSuite) TestRuleFailsASendOfTheScopedMethod() {
	stream := s.watch(s.registryWithRule(s.T(), grpcfaults.StreamSend.Before().Name(), healthWatch))
	_, err := stream.Recv()
	// The health service ends a Watch with Canceled when a send fails.
	s.Equal(codes.Canceled, status.Code(err))
}

func (s *interceptorSuite) TestRuleOfAnotherMethodLeavesTheStreamAlone() {
	stream := s.watch(s.registryWithRule(s.T(), grpcfaults.StreamSend.Before().Name(), "/grpc.health.v1.Health/Check"))
	response, err := stream.Recv()
	s.NoError(err)
	s.Equal(healthpb.HealthCheckResponse_SERVING, response.GetStatus())
}
