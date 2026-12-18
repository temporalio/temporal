package failpointclient_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointservice"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteSwitch = failpoint.NewSwitch("remotetest.switch", "A switch of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
)

type controlSuite struct {
	parallelsuite.Suite[*controlSuite]
}

func TestControlImplementations(t *testing.T) {
	parallelsuite.Run(t, &controlSuite{})
}

func (s *controlSuite) TestImplementations() {
	s.Run("in-process", func(s *controlSuite) {
		s.runCases(func(_ *controlSuite, service *failpointservice.Service) failpointcontrol.Control {
			return service.Control()
		})
	})
	s.Run("grpc", func(s *controlSuite) {
		s.runCases((*controlSuite).newGRPCControl)
	})
}

func (s *controlSuite) runCases(makeControl func(*controlSuite, *failpointservice.Service) failpointcontrol.Control) {
	s.Run("scoped one-shot and list", func(s *controlSuite) {
		control, registry := s.newControl(makeControl)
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
	})
	s.Run("block and release", func(s *controlSuite) {
		control, registry := s.newControl(makeControl)
		ctx := s.Context()
		s.NoError(control.Block(ctx, remoteFault.Name()))
		held := make(chan error, 1)
		go func() { held <- remoteFault.Fail(ctx, registry) }()
		s.NoError(control.WaitForBlock(ctx, remoteFault.Name()))
		s.Empty(held)
		s.NoError(control.Disable(ctx, remoteFault.Name()))
		s.NoError(s.Rcv(held))
	})
	s.Run("pause and panic", func(s *controlSuite) {
		control, registry := s.newControl(makeControl)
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
	})
	s.Run("rules", func(s *controlSuite) {
		control, registry := s.newControl(makeControl)
		ctx := s.Context()
		s.NoError(control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
			Key: remoteSwitch.Name(), Scope: map[string]string{"tenant": "acme"},
			ActivationProbability: new(1.0), FireProbability: new(1.0),
		}}}))
		s.True(remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
		s.False(remoteSwitch.Trip(ctx, registry))
		s.NoError(control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}))
		s.False(remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
	})
}

func (s *controlSuite) newControl(makeControl func(*controlSuite, *failpointservice.Service) failpointcontrol.Control) (failpointcontrol.Control, *failpoint.Registry) {
	registry := failpoint.NewRegistry()
	service := failpointservice.New(registry, failpointservice.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
	s.T().Cleanup(service.Close)
	return makeControl(s, service), registry
}

func (s *controlSuite) newGRPCControl(service *failpointservice.Service) failpointcontrol.Control {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	service.RegisterOn(server)
	go func() { _ = server.Serve(listener) }()
	s.T().Cleanup(server.Stop)
	client, err := failpointclient.New("passthrough:///failpoints",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	s.NoError(err)
	s.T().Cleanup(func() { _ = client.Close() })
	return client
}
