//go:build !test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	faultKey  = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey  = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	switchKey = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
)

// configured is a registry with a configured fault, value and switch, which a build without test_dep must ignore.
type configured struct {
	registry *testonlyfailpoint.Registry
	fault    *testonlyfailpoint.FaultFailpoint
	value    *testonlyfailpoint.Failpoint[int]
	sw       *testonlyfailpoint.SwitchFailpoint
}

func newConfigured(t *testing.T) configured {
	t.Helper()
	c := configured{
		registry: testonlyfailpoint.NewRegistry(),
		fault:    testonlyfailpoint.New(faultKey),
		value:    testonlyfailpoint.New(valueKey),
		sw:       testonlyfailpoint.New(switchKey).On(),
	}
	c.fault.Return(errors.New("configured fault"))
	c.value.Return(42)
	t.Cleanup(c.registry.Set(c.fault, testonlyfailpoint.AnyScope))
	t.Cleanup(c.registry.Set(c.value, testonlyfailpoint.AnyScope))
	t.Cleanup(c.registry.Set(c.sw, testonlyfailpoint.AnyScope))
	return c
}

func TestGuardedFailpointsDisabled(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	t.Run("the catalog still has the keys", func(t *testing.T) {
		t.Parallel()
		info, found := testonlyfailpoint.LookupKey(faultKey.Name())
		require.True(t, found)
		require.Equal(t, testonlyfailpoint.KeyClassExactOnly, info.Class)
	})

	for _, mode := range []struct {
		name     string
		registry func(configured) *testonlyfailpoint.Registry
		ctx      func(*testing.T, configured) context.Context
	}{
		{
			name:     "explicit registry",
			registry: func(c configured) *testonlyfailpoint.Registry { return c.registry },
			ctx:      func(t *testing.T, _ configured) context.Context { return t.Context() },
		},
		{
			name:     "registry from the context",
			registry: func(configured) *testonlyfailpoint.Registry { return testonlyfailpoint.FromCtx },
			ctx: func(t *testing.T, c configured) context.Context {
				return failpoint.WithRegistry(t.Context(), c.registry)
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()

			t.Run("fault key", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				ctx, registry := mode.ctx(t, c), mode.registry(c)
				require.NoError(t, faultKey.Fail(ctx, registry))
				require.NoError(t, faultKey.FailWith(ctx, registry, "argument"))
				err, injected := faultKey.Execute(ctx, registry)
				require.NoError(t, err)
				require.False(t, injected)
				err, injected = faultKey.ExecuteWith(ctx, registry, "argument")
				require.NoError(t, err)
				require.False(t, injected)
				require.Zero(t, c.fault.TotalFires())
			})

			t.Run("value key", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				got, injected := valueKey.Execute(mode.ctx(t, c), mode.registry(c))
				require.Zero(t, got)
				require.False(t, injected)
				require.Zero(t, c.value.TotalFires())
			})

			t.Run("switch", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				require.False(t, switchKey.Trip(mode.ctx(t, c), mode.registry(c)))
				require.Zero(t, c.sw.TotalFires())
			})
		})
	}

	t.Run("WithRegistry attaches nothing", func(t *testing.T) {
		t.Parallel()
		c := newConfigured(t)
		ctx := t.Context()
		guarded := testonlyfailpoint.WithRegistry(ctx, c.registry)
		require.Same(t, ctx, guarded)
		require.Empty(t, testonlyfailpoint.Registries(guarded))
	})
}
