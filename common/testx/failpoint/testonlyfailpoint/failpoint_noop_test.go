//go:build !test_dep

package testonlyfailpoint_test

import (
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

func TestGuardedFailpointsDisabled(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	fault := testonlyfailpoint.New(faultKey)
	fault.Return(errors.New("configured fault"))
	t.Cleanup(registry.Set(fault, testonlyfailpoint.AnyScope))
	value := testonlyfailpoint.New(valueKey)
	value.Return(42)
	t.Cleanup(registry.Set(value, testonlyfailpoint.AnyScope))
	switchFP := testonlyfailpoint.New(switchKey).On()
	t.Cleanup(registry.Set(switchFP, testonlyfailpoint.AnyScope))

	info, found := testonlyfailpoint.LookupKey(faultKey.Name())
	require.True(t, found)
	require.Equal(t, testonlyfailpoint.KeyClassExactOnly, info.Class)

	ctx := t.Context()
	require.NoError(t, faultKey.Fail(ctx, registry))
	require.NoError(t, faultKey.FailWith(ctx, registry, "argument"))
	err, injected := faultKey.Execute(ctx, registry)
	require.NoError(t, err)
	require.False(t, injected)
	err, injected = faultKey.ExecuteWith(ctx, registry, "argument")
	require.NoError(t, err)
	require.False(t, injected)
	got, injected := valueKey.Execute(ctx, registry)
	require.Zero(t, got)
	require.False(t, injected)
	require.False(t, switchKey.Trip(ctx, registry))

	guardedCtx := testonlyfailpoint.WithRegistry(ctx, registry)
	require.Same(t, ctx, guardedCtx)
	require.Empty(t, testonlyfailpoint.Registries(guardedCtx))

	ctx = failpoint.WithRegistry(ctx, registry)
	require.NoError(t, faultKey.Fail(ctx, testonlyfailpoint.FromCtx))
	require.NoError(t, faultKey.FailWith(ctx, testonlyfailpoint.FromCtx, "argument"))
	err, injected = faultKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.NoError(t, err)
	require.False(t, injected)
	err, injected = faultKey.ExecuteWith(ctx, testonlyfailpoint.FromCtx, "argument")
	require.NoError(t, err)
	require.False(t, injected)
	got, injected = valueKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.Zero(t, got)
	require.False(t, injected)
	require.False(t, switchKey.Trip(ctx, testonlyfailpoint.FromCtx))
	require.Zero(t, fault.TotalFires())
	require.Zero(t, value.TotalFires())
	require.Zero(t, switchFP.TotalFires())
}
