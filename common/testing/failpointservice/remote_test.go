//go:build test_dep

package failpointservice

import (
	"context"
	"errors"
	"math"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointclient"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"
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
			require.NoError(t, client.ApplyRules(ctx, failpointclient.RuleSet{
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
			require.NoError(t, client.ApplyRules(ctx, failpointclient.RuleSet{}))
			require.NoError(t, key.Fail(ctx, registry))
		})
	}
}

type denyListAuthorizer struct{}

func (denyListAuthorizer) Authorize(ctx context.Context, claims *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
	if target.APIName == failpointservice.FailpointService_ListFailpoints_FullMethodName {
		return authorization.Result{Decision: authorization.DecisionDeny}, nil
	}
	return authorization.NewDefaultAuthorizer().Authorize(ctx, claims, target)
}

func TestRemoteRegistrationsAndRules(t *testing.T) {
	t.Parallel()

	registry, client, dialOptions := startService(t, primitives.InternalFrontendService, authorization.NewDefaultAuthorizer())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	key := testFault.Name()
	scope := map[string]string{"namespaceID": "n1", "shardID": "7"}
	scoped := failpointclient.WithScope(scope)
	localScope := []failpoint.ScopeValue{failpointscope.NamespaceID.Is("n1"), failpointscope.ShardID.Is("7")}
	rules := failpointclient.RuleSet{Seed: new(uint64(math.MaxUint64)), Rules: []failpoint.RuleSpec{
		{Key: key, Scope: scope, ActivationProbability: new(1.0), FireProbability: new(1.0), Errors: map[string]*float64{"remote.error": new(1.0)}},
	}}
	require.Equal(t, codes.InvalidArgument, status.Code(client.Block(ctx, testSwitch.Name())))
	require.Equal(t, codes.NotFound, status.Code(client.Block(ctx, "remote.unknown")))
	conn, err := grpc.NewClient("passthrough:///failpoints", dialOptions...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	raw := failpointservice.NewFailpointServiceClient(conn)
	for _, tc := range []struct {
		name                    string
		errorName, errorMessage *wrapperspb.StringValue
	}{
		{name: "neither"},
		{name: "both", errorName: wrapperspb.String("remote.error"), errorMessage: wrapperspb.String("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := raw.InjectReturn(ctx, &failpointservice.InjectReturnRequest{
				Target: &failpointservice.Target{Key: key}, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS,
				ErrorName: tc.errorName, ErrorMessage: tc.errorMessage,
			})
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}

	require.NoError(t, client.ApplyRules(ctx, rules))
	_, err = raw.ApplyRules(ctx, &failpointservice.ApplyRulesRequest{RulesJson: `{"unknownField":true}`})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.ErrorIs(t, testFault.Fail(ctx, registry, localScope...), testError)
	require.NoError(t, testFault.Fail(ctx, registry))

	require.NoError(t, client.Return(ctx, key, errors.New("free text"), scoped, failpointclient.Once()))
	list, err := client.List(ctx)
	require.NoError(t, err)
	i := slices.IndexFunc(list, func(info *failpointservice.FailpointInfo) bool { return info.GetKey() == key })
	require.GreaterOrEqual(t, i, 0)
	protorequire.ProtoEqual(t, &failpointservice.FailpointInfo{
		Key: key, Description: "A remote fault.", Kind: enumsspb.FAILPOINT_KEY_KIND_FAULT, KeyClass: enumsspb.FAILPOINT_KEY_CLASS_EXACT_ONLY,
		Registrations: []*failpointservice.Registration{{Scope: scope, Enabled: true, Action: enumsspb.FAILPOINT_ACTION_RETURN, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ONCE}},
	}, list[i])
	require.EqualError(t, testFault.Fail(ctx, registry, localScope...), "free text")
	// A spent one-shot registration no longer shadows the rules.
	require.ErrorIs(t, testFault.Fail(ctx, registry, localScope...), testError)
	list, err = client.List(ctx)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, &failpointservice.Registration{Scope: scope}, list[i].GetRegistrations()[0])

	local := failpoint.New(testFault)
	localErr := errors.New("in-process registration")
	local.Return(localErr)
	registry.Set(local, failpoint.AnyScope)
	require.NoError(t, client.Return(ctx, key, failpointclient.ErrorName("remote.error"), scoped))
	for range 2 {
		require.ErrorIs(t, testFault.Fail(ctx, registry, localScope...), testError)
	}
	require.NoError(t, client.DisableAll(ctx))
	require.ErrorIs(t, testFault.Fail(ctx, registry, localScope...), localErr)
	registry.Delete(testFault, failpoint.AnyScope)
	require.ErrorIs(t, testFault.Fail(ctx, registry, localScope...), testError)

	require.NoError(t, client.EnableSwitch(ctx, testSwitch.Name(), failpointclient.Once()))
	require.True(t, testSwitch.Trip(registry))
	require.False(t, testSwitch.Trip(registry))
	require.NoError(t, client.EnableSwitch(ctx, testSwitch.Name()))
	replacement := failpoint.New(testSwitch).On()
	registry.Set(replacement, failpoint.AnyScope)
	require.NoError(t, client.Disable(ctx, testSwitch.Name()))
	require.True(t, testSwitch.Trip(registry))
	require.NoError(t, client.EnableSwitch(ctx, testSwitch.Name()))
	require.NoError(t, client.ApplyRules(ctx, failpointclient.RuleSet{Rules: []failpoint.RuleSpec{
		{Key: grpcfaults.UnaryCall.Before().Name(), ActivationProbability: new(1.0), FireProbability: new(1.0), Errors: map[string]*float64{"remote.error": new(1.0)}},
	}}))
	require.NoError(t, testFault.Fail(ctx, registry, localScope...))
	require.True(t, testSwitch.Trip(registry))
	require.NoError(t, client.ApplyRules(ctx, failpointclient.RuleSet{}))
	require.NoError(t, grpcfaults.UnaryCall.Before().Fail(ctx, registry))
	require.True(t, testSwitch.Trip(registry))
	require.NoError(t, client.Disable(ctx, testSwitch.Name()))
	require.False(t, testSwitch.Trip(registry))
}

func TestRemoteHoldsAndPanic(t *testing.T) {
	t.Parallel()

	enteredWait := make(chan struct{})
	var signalWait sync.Once
	registry, client, _ := startService(t, primitives.InternalFrontendService, authorization.NewDefaultAuthorizer(), func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == failpointservice.FailpointService_AwaitBlock_FullMethodName {
			signalWait.Do(func() { close(enteredWait) })
		}
		return handler(ctx, req)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	key := testFault.Name()

	require.NoError(t, client.Block(ctx, key, failpointclient.Once()))
	waitCtx, cancelWait := context.WithCancel(ctx)
	waitErr := make(chan error, 1)
	go func() { waitErr <- client.WaitForBlock(waitCtx, key) }()
	await.Rcv(t, enteredWait)
	cancelWait()
	require.Equal(t, codes.Canceled, status.Code(await.Rcv(t, waitErr)))

	execution := make(chan error, 1)
	go func() { execution <- testFault.Fail(ctx, registry) }()
	require.NoError(t, client.WaitForBlock(ctx, key))
	require.NoError(t, testFault.Fail(ctx, registry))
	require.NoError(t, client.Disable(ctx, key))
	require.NoError(t, await.Rcv(t, execution))
	require.Equal(t, codes.FailedPrecondition, status.Code(client.WaitForBlock(ctx, key)))

	fired := make(chan struct{}, 1)
	removeHandler := registry.OnEvent(func(_ context.Context, event failpoint.Event) {
		if fire, ok := event.(failpoint.Fire); ok && fire.KeyName == key && fire.Action == failpoint.ActionPause {
			select {
			case fired <- struct{}{}:
			default:
			}
		}
	})
	defer removeHandler()
	require.NoError(t, client.Pause(ctx, key, time.Hour))
	go func() { execution <- testFault.Fail(ctx, registry) }()
	await.Rcv(t, fired)
	select {
	case err := <-execution:
		t.Fatalf("paused execution returned before release: %v", err)
	default:
	}
	require.NoError(t, client.Panic(ctx, key, "remote panic", failpointclient.Once()))
	require.NoError(t, await.Rcv(t, execution))
	require.PanicsWithError(t, "remote panic", func() { _ = testFault.Fail(ctx, registry) })
	require.NoError(t, testFault.Fail(ctx, registry))
}

func startService(
	t *testing.T,
	service primitives.ServiceName,
	authorizer authorization.Authorizer,
	interceptors ...grpc.UnaryServerInterceptor,
) (*failpoint.Registry, *failpointclient.Client, []grpc.DialOption) {
	t.Helper()
	registry := failpoint.NewRegistry()
	server := newRegistrationTestServer(t, service, registry, authorizer, interceptors...)
	require.Contains(t, server.GetServiceInfo(), failpointservice.FailpointService_ServiceDesc.ServiceName)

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
	return registry, client, dialOptions
}
