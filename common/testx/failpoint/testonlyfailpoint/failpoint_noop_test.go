//go:build !test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
	"go.temporal.io/testx/parallelsuite"
)

var (
	faultKey  = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey  = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	switchKey = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")

	configuredFault  = failpoint.NewFaultKey("testonly.configured.fault", "Inject a configured error.")
	configuredValue  = failpoint.NewValueKey[int]("testonly.configured.value", "Inject a configured value.")
	configuredSwitch = failpoint.NewSwitch("testonly.configured.switch", "Enable a configured branch.")
)

// configured is a registry with a configured fault, value and switch, which a build without test_dep must ignore.
type configured struct {
	registry *testonlyfailpoint.Registry
	fault    *testonlyfailpoint.FaultFailpoint
	value    *testonlyfailpoint.Failpoint[int]
	sw       *testonlyfailpoint.SwitchFailpoint
}

func newConfigured(t testing.TB) configured {
	t.Helper()
	c := configured{
		registry: failpointtest.NewRegistry(t),
		fault:    failpoint.New(configuredFault),
		value:    failpoint.New(configuredValue),
		sw:       failpoint.New(configuredSwitch).On(),
	}
	c.fault.Return(errors.New("configured fault"))
	c.value.Return(42)
	c.registry.Set(c.fault, testonlyfailpoint.AnyScope)
	c.registry.Set(c.value, testonlyfailpoint.AnyScope)
	c.registry.Set(c.sw, testonlyfailpoint.AnyScope)
	return c
}

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

//nolint:failpointlint // Take a catalog snapshot before invoking the constructors.
func (s *failpointSuite) TestDeclarationsDisabled() {
	before := failpoint.Keys()
	fault := testonlyfailpoint.NewFaultKey("testonly.disabled.fault", "Inject an error.")
	value := testonlyfailpoint.NewValueKey[int]("testonly.disabled.value", "Inject a value.")
	sw := testonlyfailpoint.NewSwitch("testonly.disabled.switch", "Enable a branch.")
	disabledErr := errors.New("disabled error")
	declared := testonlyfailpoint.DeclareError("testonly.disabled.error", disabledErr)

	s.Equal(before, failpoint.Keys())
	s.Zero(fault)
	s.Zero(value)
	s.Zero(sw)
	s.Same(disabledErr, declared)
	_, err := failpoint.ResolveError("testonly.disabled.error")
	s.Error(err)
}

func (s *failpointSuite) TestGuardedFailpointsDisabled() {
	for _, mode := range []struct {
		name     string
		registry func(configured) *testonlyfailpoint.Registry
		ctx      func(context.Context, configured) context.Context
	}{
		{
			name:     "explicit registry",
			registry: func(c configured) *testonlyfailpoint.Registry { return c.registry },
			ctx:      func(ctx context.Context, _ configured) context.Context { return ctx },
		},
		{
			name:     "registry from the context",
			registry: func(configured) *testonlyfailpoint.Registry { return testonlyfailpoint.FromCtx },
			ctx: func(ctx context.Context, c configured) context.Context {
				return failpoint.WithRegistry(ctx, c.registry)
			},
		},
	} {
		s.Run(mode.name, func(s *failpointSuite) {
			s.Run("fault key", func(s *failpointSuite) {
				c := newConfigured(s.T())
				ctx, registry := mode.ctx(s.Context(), c), mode.registry(c)
				s.NoError(faultKey.Fail(ctx, registry))
				s.NoError(faultKey.FailWith(ctx, registry, "argument"))
				err, injected := faultKey.Execute(ctx, registry)
				s.NoError(err)
				s.False(injected)
				err, injected = faultKey.ExecuteWith(ctx, registry, "argument")
				s.NoError(err)
				s.False(injected)
				s.Zero(c.fault.TotalFires())
			})

			s.Run("value key", func(s *failpointSuite) {
				c := newConfigured(s.T())
				got, injected := valueKey.Execute(mode.ctx(s.Context(), c), mode.registry(c))
				s.Zero(got)
				s.False(injected)
				s.Zero(c.value.TotalFires())
			})

			s.Run("switch", func(s *failpointSuite) {
				c := newConfigured(s.T())
				s.False(switchKey.Trip(mode.ctx(s.Context(), c), mode.registry(c)))
				s.Zero(c.sw.TotalFires())
			})
		})
	}

	s.Run("WithRegistry attaches nothing", func(s *failpointSuite) {
		c := newConfigured(s.T())
		ctx := s.Context()
		guarded := testonlyfailpoint.WithRegistry(ctx, c.registry)
		s.Same(ctx, guarded)
		s.Empty(testonlyfailpoint.Registries(guarded))
	})
}

func (s *failpointSuite) TestValueHookRequiresTestDep() {
	s.Panics(func() {
		testonlyfailpoint.NewValueHook(valueKey, 42, testonlyfailpoint.GlobalMatcher)
	})
}
