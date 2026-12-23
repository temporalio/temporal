package failpointservice

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestRemoteRegistration(t *testing.T) {
	t.Parallel()

	for _, service := range controlServiceNames {
		t.Run(string(service), func(t *testing.T) {
			t.Parallel()
			registry, client, _ := startService(t, service, denyListAuthorizer{})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			_, err := client.List(ctx)
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			key := grpcfaults.UnaryCall.Before()
			require.NoError(t, client.ApplyRules(ctx, failpointcontrol.RuleSetSpec{
				Rules: []failpoint.RuleSpec{
					{
						Key:                   key.Name(),
						ActivationProbability: new(1.0),
						FireProbability:       new(1.0),
						Errors:                map[string]*float64{"remote.error": new(1.0)},
					},
				},
			}))
			require.ErrorIs(t, key.Fail(ctx, registry), testError)
			require.NoError(t, client.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}))
			require.NoError(t, key.Fail(ctx, registry))
		})
	}
}

type denyListAuthorizer struct{}

func (denyListAuthorizer) Authorize(ctx context.Context, claims *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
	if target.APIName == failpointservicev1.FailpointService_ListFailpoints_FullMethodName {
		return authorization.Result{Decision: authorization.DecisionDeny}, nil
	}
	return authorization.NewDefaultAuthorizer().Authorize(ctx, claims, target)
}

// The protocol of the service is tested in testx. These tests are about what the server adds: the scope
// dimensions of the server, the authorization of each listener, and the rules that dynamic config owns.
func (s *controllerSuite) TestScopesAreTheDimensionsOfTheServer() {
	registry, client, _ := startService(s.T(), primitives.InternalFrontendService, authorization.NewDefaultAuthorizer())
	ctx := s.Context()

	scope := failpointcontrol.WithScope(map[string]string{"namespaceID": "n1", "shardID": "7"})
	s.NoError(client.Return(ctx, testFault.Name(), errors.New("scoped"), scope))
	s.EqualError(testFault.Fail(ctx, registry, failpointscope.NamespaceID.Is("n1"), failpointscope.ShardID.Is("7")), "scoped")
	s.NoError(testFault.Fail(ctx, registry, failpointscope.NamespaceID.Is("n2"), failpointscope.ShardID.Is("7")))

	err := client.Return(ctx, testFault.Name(), errors.New("x"), failpointcontrol.WithScope(map[string]string{"cluster": "a"}))
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.ErrorContains(err, "known dimensions: endpoint, namespaceID, shardID")
}

func (s *controllerSuite) TestDynamicConfigOwnsNonemptyRules() {
	registry := failpoint.NewRegistry()
	client := dynamicconfig.NewMemoryClient()
	remove := client.OverrideSetting(dynamicconfig.TestingFailpointRules, map[string]any{
		"rules": []any{map[string]any{"key": testSwitch.Name(), "activationProbability": 1, "fireProbability": 1}},
	})
	var controlService *Service
	app := fxtest.New(s.T(),
		fx.Supply(registry),
		fx.Provide(func() dynamicconfig.Client { return client }, func() log.Logger { return log.NewNoopLogger() }),
		failpointrules.Module,
		ProcessModule,
		fx.Populate(&controlService),
	)
	app.RequireStart()
	defer app.RequireStop()
	remote, _ := startListener(s.T(), newRegistrationTestServer(s.T(), primitives.HistoryService, registry, controlService, authorization.NewDefaultAuthorizer()))
	ctx := s.Context()

	err := remote.ApplyRules(ctx, failpointcontrol.RuleSetSpec{})
	s.Equal(codes.FailedPrecondition, status.Code(err))
	s.True(testSwitch.Trip(s.Context(), registry))

	remove()
	s.AwaitTrue(func() bool { return !registry.Configured() })
	s.NoError(remote.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{
		{Key: testSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0)},
	}}))
	s.True(testSwitch.Trip(s.Context(), registry))
}

func (s *controllerSuite) TestSharedListenersAndShutdown() {
	registry := failpoint.NewRegistry()
	var controlService *Service
	app := fxtest.New(s.T(),
		fx.Supply(registry),
		fx.Provide(func(registry *failpoint.Registry) *failpoint.RuleController {
			return failpoint.NewRuleController(registry, failpointscope.RuleDimensions)
		}),
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.StopHook(func() error {
				if registry.Configured() {
					return errors.New("failpoint control did not close before service drain")
				}
				return nil
			}))
		}),
		ProcessModule,
		fx.Populate(&controlService),
	)
	app.RequireStart()
	authorizer := authorization.NewDefaultAuthorizer()
	history, _ := startListener(s.T(), newRegistrationTestServer(s.T(), primitives.HistoryService, registry, controlService, authorizer))
	matching, _ := startListener(s.T(), newRegistrationTestServer(s.T(), primitives.MatchingService, registry, controlService, authorizer))

	ctx := s.Context()
	key := testFault.Name()
	s.NoError(history.Block(ctx, key))
	done := make(chan error, 1)
	go func() { done <- testFault.Fail(ctx, registry) }()
	s.NoError(matching.WaitBlocked(ctx, key))
	s.NoError(matching.Remove(ctx, key))
	s.NoError(s.Rcv(done))

	s.NoError(history.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{
		{Key: testSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0)},
	}}))
	s.NoError(matching.Block(ctx, key))
	go func() { done <- testFault.Fail(ctx, registry) }()
	s.NoError(history.WaitBlocked(ctx, key))
	app.RequireStop()
	s.NoError(s.Rcv(done))
	s.Equal(codes.Unavailable, status.Code(history.Block(ctx, key)))
	s.Equal(codes.Unavailable, status.Code(history.ApplyRules(ctx, failpointcontrol.RuleSetSpec{})))
}

func startService(
	t *testing.T,
	service primitives.ServiceName,
	authorizer authorization.Authorizer,
	interceptors ...grpc.UnaryServerInterceptor,
) (*failpoint.Registry, *failpointclient.Client, []grpc.DialOption) {
	t.Helper()
	registry := failpoint.NewRegistry()
	server := newRegistrationTestServer(t, service, registry, nil, authorizer, interceptors...)
	require.Contains(t, server.GetServiceInfo(), failpointservicev1.FailpointService_ServiceDesc.ServiceName)

	client, dialOptions := startListener(t, server)
	return registry, client, dialOptions
}

func startListener(t *testing.T, server *grpc.Server) (*failpointclient.Client, []grpc.DialOption) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-served)
	})
	dialOptions := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	}
	client, err := failpointclient.New("passthrough:///failpoints", dialOptions...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client, dialOptions
}
