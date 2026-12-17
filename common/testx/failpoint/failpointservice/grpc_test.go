package failpointservice_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointservice"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteSwitch = failpoint.NewSwitch("remotetest.switch", "A switch of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
)

type grpcSuite struct {
	parallelsuite.Suite[*grpcSuite]
}

func TestGRPCSuite(t *testing.T) {
	parallelsuite.Run(t, &grpcSuite{})
}

// start serves a registry on a loopback listener and returns a client of it.
func start(t *testing.T, opts ...failpointservice.Option) (*failpoint.Registry, *failpointclient.Client, func()) {
	t.Helper()
	registry := failpoint.NewRegistry()
	server := grpc.NewServer()
	closeService := failpointservice.Register(server, registry, opts...)
	t.Cleanup(closeService)
	return registry, connect(t, server), closeService
}

func connect(t *testing.T, server *grpc.Server) *failpointclient.Client {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := failpointclient.New(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func (s *grpcSuite) TestRegister() {
	registry, client, closeService := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	injected := errors.New("injected over gRPC")
	s.NoError(client.Return(ctx, remoteFault.Name(), injected, failpointclient.Once()))
	s.ErrorContains(remoteFault.Fail(ctx, registry), injected.Error())
	s.NoError(remoteFault.Fail(ctx, registry), "the injection fires once")

	// Closing the service removes what the client left behind.
	s.NoError(client.Return(ctx, remoteFault.Name(), injected))
	closeService()
	s.NoError(remoteFault.Fail(ctx, registry))
}

func (s *grpcSuite) TestRegisterWithoutRegistry() {
	server := grpc.NewServer()
	failpointservice.Register(server, nil)()
	s.Empty(server.GetServiceInfo())
}

func (s *grpcSuite) TestScopesAndListing() {
	registry, client, _ := start(s.T(), failpointservice.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	scope := failpointclient.WithScope(map[string]string{"tenant": "acme"})
	s.NoError(client.Return(ctx, remoteFault.Name(), errors.New("for acme"), scope))
	s.ErrorContains(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "for acme")
	s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("other")))

	err := client.Return(ctx, remoteFault.Name(), errors.New("x"), failpointclient.WithScope(map[string]string{"unknown": "a"}))
	s.Equal(codes.InvalidArgument, status.Code(err))

	infos, err := client.List(ctx)
	s.NoError(err)
	var listed []string
	for _, info := range infos {
		listed = append(listed, info.Key)
		if info.Key == remoteFault.Name() {
			s.Len(info.Registrations, 1)
			s.Equal(map[string]string{"tenant": "acme"}, info.Registrations[0].Scope)
		}
	}
	s.Contains(listed, remoteFault.Name())
	s.Contains(listed, remoteSwitch.Name())

	s.NoError(client.Disable(ctx, remoteFault.Name(), scope))
	s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")))
	s.NoError(client.EnableSwitch(ctx, remoteSwitch.Name()))
	s.True(remoteSwitch.Trip(s.Context(), registry))
	s.NoError(client.DisableAll(ctx))
	s.False(remoteSwitch.Trip(s.Context(), registry))
}

func (s *grpcSuite) TestHoldsAndPanic() {
	registry, client, _ := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 20*time.Second)
	defer cancel()

	s.NoError(client.Block(ctx, remoteFault.Name()))
	held := make(chan error, 1)
	go func() { held <- remoteFault.Fail(ctx, registry) }()
	s.NoError(client.WaitForBlock(ctx, remoteFault.Name()))
	select {
	case <-held:
		s.FailNow("the execution was not held")
	default:
	}
	s.NoError(client.Disable(ctx, remoteFault.Name()))
	s.NoError(s.Rcv(held))

	s.NoError(client.Panic(ctx, remoteFault.Name(), "boom"))
	s.PanicsWithError("boom", func() { _ = remoteFault.Fail(ctx, registry) })
}

func (s *grpcSuite) TestRules() {
	registry, client, _ := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	s.NoError(client.ApplyRules(ctx, failpointclient.RuleSet{
		Rules: []failpoint.RuleSpec{{
			Key: remoteSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0),
		}},
	}))
	s.True(remoteSwitch.Trip(s.Context(), registry))
	s.NoError(client.ApplyRules(ctx, failpointclient.RuleSet{}))
	s.False(remoteSwitch.Trip(s.Context(), registry))
}

func (s *grpcSuite) TestCleanupIsReachableThroughTheFaultInterceptor() {
	registry := failpoint.NewRegistry()
	server := grpc.NewServer(grpc.UnaryInterceptor(failpointgrpc.UnaryServerInterceptor(registry, nil)))
	failpointservice.Register(server, registry)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	s.NoError(err)
	go func() { _ = server.Serve(listener) }()
	s.T().Cleanup(server.Stop)
	client, err := failpointclient.New(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	s.NoError(err)
	s.T().Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	// A fault on every unary call would fail the calls of the control service too, and the test could not clear it.
	s.NoError(client.Return(ctx, failpointgrpc.UnaryCall.Before().Name(), errors.New("every call fails")))
	_, err = client.List(ctx)
	s.NoError(err)
	s.NoError(client.DisableAll(ctx))
	s.False(registry.Configured())
}

func (s *grpcSuite) TestDoesNotReplaceARegistrationOfTheProcess() {
	registry, client, _ := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	local := failpoint.New(remoteFault)
	waitBlocked := local.Block().WaitBlocked
	registry.Set(local, failpoint.AnyScope)
	held := make(chan error, 1)
	go func() { held <- remoteFault.Fail(ctx, registry) }()
	s.NoError(waitBlocked(ctx))

	err := client.Return(ctx, remoteFault.Name(), errors.New("remote"))
	s.Equal(codes.FailedPrecondition, status.Code(err))
	s.Same(local, registry.Get(remoteFault, failpoint.AnyScope), "the local registration is still there")
	s.Empty(held, "the local block was released")

	// Once the process drops its registration, a remote one can take the place, and replaces its own.
	local.Disable()
	s.NoError(s.Rcv(held))
	registry.Delete(remoteFault, failpoint.AnyScope)
	s.NoError(client.Return(ctx, remoteFault.Name(), errors.New("first")))
	s.NoError(client.Return(ctx, remoteFault.Name(), errors.New("second")))
	s.ErrorContains(remoteFault.Fail(ctx, registry), "second")
}

func (s *grpcSuite) TestControlImplementations() {
	for _, impl := range []struct {
		name string
		make func(*testing.T, *failpointcontrol.Controller) failpointcontrol.Control
	}{
		{"in process", func(_ *testing.T, controller *failpointcontrol.Controller) failpointcontrol.Control {
			return controller
		}},
		{"gRPC", func(t *testing.T, controller *failpointcontrol.Controller) failpointcontrol.Control {
			server := grpc.NewServer()
			failpointservicev1.RegisterFailpointServiceServer(server, failpointservice.NewFromController(controller))
			return connect(t, server)
		}},
	} {
		s.Run(impl.name, func(s *grpcSuite) {
			for _, tc := range []struct {
				name string
				test func(*grpcSuite, failpointcontrol.Control, *failpoint.Registry)
			}{
				{"scoped one-shot and list", func(s *grpcSuite, control failpointcontrol.Control, registry *failpoint.Registry) {
					ctx := s.Context()
					scope := failpointcontrol.WithScope(map[string]string{"tenant": "acme"})
					s.NoError(control.Return(ctx, remoteFault.Name(), errors.New("injected"), scope, failpointcontrol.Once()))
					s.NoError(control.EnableSwitch(ctx, remoteSwitch.Name()))
					keys, err := control.List(ctx)
					s.NoError(err)
					s.Contains(keys, failpointcontrol.KeyState{
						Key: remoteFault.Name(), Kind: failpoint.KeyKindFault, Description: "A fault key of the remote tests.",
						Registrations: []failpointcontrol.RegistrationState{{
							Scope: map[string]string{"tenant": "acme"}, Enabled: true, Action: failpointcontrol.ActionReturn,
							Recurrence: failpointcontrol.RecurrenceOnce, RemainingFires: 1,
						}},
					})
					s.Contains(keys, failpointcontrol.KeyState{
						Key: remoteSwitch.Name(), Kind: failpoint.KeyKindSwitch, Description: "A switch of the remote tests.",
						Registrations: []failpointcontrol.RegistrationState{{
							Enabled: true, Action: failpointcontrol.ActionOn, Recurrence: failpointcontrol.RecurrenceAlways,
						}},
					})
					s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("other")))
					s.EqualError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "injected")
					s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")))
					s.True(remoteSwitch.Trip(ctx, registry))
					s.NoError(control.DisableAll(ctx))
					s.False(remoteSwitch.Trip(ctx, registry))
				}},
				{"block and release", func(s *grpcSuite, control failpointcontrol.Control, registry *failpoint.Registry) {
					ctx := s.Context()
					s.NoError(control.Block(ctx, remoteFault.Name()))
					held := make(chan error, 1)
					go func() { held <- remoteFault.Fail(ctx, registry) }()
					s.NoError(control.WaitForBlock(ctx, remoteFault.Name()))
					s.Empty(held)
					s.NoError(control.Disable(ctx, remoteFault.Name()))
					s.NoError(s.Rcv(held))
				}},
				{"pause and panic", func(s *grpcSuite, control failpointcontrol.Control, registry *failpoint.Registry) {
					ctx := s.Context()
					s.NoError(control.Pause(ctx, remoteFault.Name(), time.Hour))
					handle := registry.Get(remoteFault, failpoint.AnyScope)
					s.NotNil(handle)
					held := make(chan error, 1)
					go func() { held <- remoteFault.Fail(ctx, registry) }()
					s.AwaitTrue(func() bool { return handle.TotalFires() == 1 })
					s.Empty(held)
					s.NoError(control.Panic(ctx, remoteFault.Name(), "boom"))
					s.NoError(s.Rcv(held))
					s.PanicsWithError("boom", func() { _ = remoteFault.Fail(ctx, registry) })
				}},
				{"rules", func(s *grpcSuite, control failpointcontrol.Control, registry *failpoint.Registry) {
					ctx := s.Context()
					s.NoError(control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
						Key: remoteSwitch.Name(), Scope: map[string]string{"tenant": "acme"},
						ActivationProbability: new(1.0), FireProbability: new(1.0),
					}}}))
					s.True(remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
					s.False(remoteSwitch.Trip(ctx, registry))
					s.NoError(control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}))
					s.False(remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
				}},
			} {
				s.Run(tc.name, func(s *grpcSuite) {
					registry := failpoint.NewRegistry()
					controller := failpointcontrol.NewController(registry, failpointcontrol.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
					s.T().Cleanup(controller.Close)
					tc.test(s, impl.make(s.T(), controller), registry)
				})
			}
		})
	}
}
