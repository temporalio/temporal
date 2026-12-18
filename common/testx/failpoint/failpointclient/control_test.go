package failpointclient_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointservice"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteSwitch = failpoint.NewSwitch("remotetest.switch", "A switch of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
	remoteError  = failpoint.DeclareError("remotetest.error", errors.New("a declared error"))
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
				Enabled: true, Action: failpointcontrol.ActionSwitchOn, Recurrence: failpointcontrol.RecurrenceAlways,
			}},
		})
		s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("other")))
		s.EqualError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "injected")
		s.NoError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")))
		s.True(remoteSwitch.Trip(ctx, registry))
		s.NoError(control.RemoveAll(ctx))
		s.False(remoteSwitch.Trip(ctx, registry))
	})
	s.Run("block and release", func(s *controlSuite) {
		control, registry := s.newControl(makeControl)
		ctx := s.Context()
		s.NoError(control.Block(ctx, remoteFault.Name()))
		held := make(chan error, 1)
		go func() { held <- remoteFault.Fail(ctx, registry) }()
		s.NoError(control.WaitBlocked(ctx, remoteFault.Name()))
		s.Empty(held)
		s.NoError(control.Remove(ctx, remoteFault.Name()))
		s.NoError(s.Rcv(held))
	})
	for _, tc := range []struct {
		name     string
		injected error
		want     error
	}{
		{name: "unblock one with no error"},
		{name: "unblock one with a declared error", injected: failpointcontrol.ErrorName("remotetest.error"), want: remoteError},
	} {
		s.Run(tc.name, func(s *controlSuite) {
			control, registry := s.newControl(makeControl)
			ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
			defer cancel()
			key := remoteFault.Name()
			scope := failpointcontrol.WithScope(map[string]string{"tenant": "acme"})
			opts := []failpointcontrol.Option{scope, failpointcontrol.WithRequestID("release")}
			s.NoError(control.Block(ctx, key, scope))
			s.ErrorIs(control.UnblockOne(ctx, key, tc.injected, opts...), failpointcontrol.ErrNotBlocked)

			fired := make(chan struct{}, 2)
			s.T().Cleanup(registry.OnEvent(func(_ context.Context, event failpoint.Event) {
				if _, ok := event.(failpoint.Fire); ok {
					fired <- struct{}{}
				}
			}))
			hold := func() <-chan error {
				result := make(chan error, 1)
				go func() { result <- remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")) }()
				s.Rcv(fired)
				return result
			}
			first, second := hold(), hold()
			canceled, stop := context.WithCancel(ctx)
			stop()
			s.ErrorIs(control.UnblockOne(canceled, key, tc.injected, opts...), context.Canceled)
			s.ErrorIs(control.UnblockOne(ctx, key, nil), failpointcontrol.ErrNotBlocked)
			s.NoError(control.UnblockOne(ctx, key, tc.injected, opts...))
			s.ErrorIs(s.Rcv(first), tc.want)
			s.NoError(control.UnblockOne(ctx, key, tc.injected, opts...))
			s.ErrorIs(control.UnblockOne(ctx, key, errors.New("different"), opts...), failpointcontrol.ErrConflict)
			s.NoError(control.WaitBlocked(ctx, key, scope))
			s.NoError(control.Remove(ctx, key, scope))
			s.NoError(s.Rcv(second))
		})
	}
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
	registry := failpointtest.NewRegistry(s.T())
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

func (s *controlSuite) TestControlErrors() {
	for _, tc := range []struct {
		name string
		want error
		call func(*controlSuite, failpointcontrol.Control, *failpoint.Registry, *failpoint.RuleController, *failpointservice.Service) error
	}{
		{"unknown key", failpointcontrol.ErrNotFound, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			return c.Block(s.Context(), "unknown")
		}},
		{"invalid argument", failpointcontrol.ErrInvalidArgument, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			return c.Pause(s.Context(), remoteFault.Name(), 0)
		}},
		{"invalid rules", failpointcontrol.ErrInvalidArgument, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			return c.ApplyRules(s.Context(), failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{Key: remoteSwitch.Name()}}})
		}},
		{"process owned", failpointcontrol.ErrProcessOwned, func(s *controlSuite, c failpointcontrol.Control, registry *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			local := failpoint.New(remoteFault)
			local.Return(errors.New("local"))
			registry.Set(local, failpoint.AnyScope)
			return c.Block(s.Context(), remoteFault.Name())
		}},
		{"registration limit", failpointcontrol.ErrLimit, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			for i := range 256 {
				s.NoError(c.EnableSwitch(s.Context(), remoteSwitch.Name(), failpointcontrol.WithScope(map[string]string{"tenant": fmt.Sprint(i)})))
			}
			return c.EnableSwitch(s.Context(), remoteSwitch.Name())
		}},
		{"conflicting retry", failpointcontrol.ErrConflict, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			id := failpointcontrol.WithRequestID("retry")
			s.NoError(c.Block(s.Context(), remoteFault.Name(), id))
			return c.Panic(s.Context(), remoteFault.Name(), "different", id)
		}},
		{"not blocked", failpointcontrol.ErrNotBlocked, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			return c.WaitBlocked(s.Context(), remoteFault.Name())
		}},
		{"rules owned", failpointcontrol.ErrRulesOwned, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, rules *failpoint.RuleController, _ *failpointservice.Service) error {
			_, err := rules.ApplyConfig(failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key: remoteSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0),
			}}})
			s.NoError(err)
			return c.ApplyRules(s.Context(), failpointcontrol.RuleSetSpec{})
		}},
		{"controller closed", failpointcontrol.ErrClosed, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, service *failpointservice.Service) error {
			service.Close()
			return c.Block(s.Context(), remoteFault.Name())
		}},
		{"rules closed", failpointcontrol.ErrRulesClosed, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, service *failpointservice.Service) error {
			service.Close()
			return c.ApplyRules(s.Context(), failpointcontrol.RuleSetSpec{})
		}},
		{"context canceled", context.Canceled, func(s *controlSuite, c failpointcontrol.Control, _ *failpoint.Registry, _ *failpoint.RuleController, _ *failpointservice.Service) error {
			ctx, cancel := context.WithCancel(s.Context())
			cancel()
			return c.RemoveAll(ctx)
		}},
	} {
		s.Run(tc.name, func(s *controlSuite) {
			for _, name := range []string{"in-process", "grpc"} {
				s.Run(name, func(s *controlSuite) {
					registry := failpointtest.NewRegistry(s.T())
					dimensions := map[string]failpoint.Dimension{"tenant": remoteTenant}
					rules := failpoint.NewRuleController(registry, dimensions)
					service := failpointservice.New(registry, failpointservice.WithDimensions(dimensions), failpointservice.WithRuleController(rules))
					s.T().Cleanup(service.Close)
					c := service.Control()
					if name == "grpc" {
						c = s.newGRPCControl(service)
					}
					s.ErrorIs(tc.call(s, c, registry, rules, service), tc.want)
				})
			}
		})
	}
}
