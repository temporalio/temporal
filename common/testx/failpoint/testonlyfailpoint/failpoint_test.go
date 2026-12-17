//go:build test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	faultKey  = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey  = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	switchKey = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
	tenant    = testonlyfailpoint.NewDimension("tenant")
)

func TestGuardedFaultKey(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	fp := failpoint.New(faultKey)
	t.Cleanup(registry.Set(fp, tenant.Matches("selected")))
	require.Same(t, fp, registry.Get(faultKey, tenant.Matches("selected")))

	ctx := testonlyfailpoint.WithScope(t.Context(), tenant.Is("selected"))
	injectedErr := errors.New("injected fault")
	fp.Return(injectedErr, testonlyfailpoint.Once)
	require.NoError(t, faultKey.Fail(ctx, registry, tenant.Is("other")))
	require.ErrorIs(t, faultKey.Fail(ctx, registry), injectedErr)
	err, injected := faultKey.Execute(ctx, registry)
	require.NoError(t, err)
	require.False(t, injected)

	fp.CallWith(func(_ context.Context, err error) error { return err })
	require.ErrorIs(t, faultKey.FailWith(ctx, registry, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, registry, injectedErr)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)
	err, injected = faultKey.ExecuteWith(ctx, registry, nil)
	require.NoError(t, err)
	require.True(t, injected)
}

func TestGuardedFaultGate(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry := testonlyfailpoint.NewRegistry()
	fp := testonlyfailpoint.New(faultKey)
	t.Cleanup(registry.Set(fp, testonlyfailpoint.AnyScope))
	gate := fp.Block(testonlyfailpoint.Once)

	type outcome struct {
		err      error
		injected bool
	}
	result := make(chan outcome, 1)
	go func() {
		err, injected := faultKey.Execute(ctx, registry)
		result <- outcome{err, injected}
	}()
	require.NoError(t, gate.WaitBlocked(ctx))
	injectedErr := errors.New("gate release")
	gate.UnblockOne(injectedErr)
	require.Equal(t, outcome{injectedErr, true}, await.Rcv(t, result))
	require.ErrorIs(t, gate.WaitBlocked(ctx), testonlyfailpoint.ErrNotBlocked)
}

func TestGuardedValueKeyAndSwitch(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	value := failpoint.New(valueKey)
	value.Return(42)
	t.Cleanup(registry.Set(value, testonlyfailpoint.AnyScope))
	switchFP := failpoint.New(switchKey).On()
	t.Cleanup(registry.Set(switchFP, tenant.Matches("selected")))

	got, injected := valueKey.Execute(t.Context(), registry)
	require.True(t, injected)
	require.Equal(t, 42, got)
	require.False(t, switchKey.Trip(t.Context(), registry, tenant.Is("other")))
	require.True(t, switchKey.Trip(t.Context(), registry, tenant.Is("selected")))
}

func TestGuardedFailpointsFromCtx(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	ctx := testonlyfailpoint.WithRegistry(t.Context(), registry)
	registries := testonlyfailpoint.Registries(ctx)
	require.Len(t, registries, 1)
	require.Same(t, registry, registries[0])
	require.Same(t, failpoint.FromCtx, testonlyfailpoint.FromCtx)

	injectedErr := errors.New("injected fault")
	fault := testonlyfailpoint.New(faultKey)
	fault.Return(injectedErr)
	t.Cleanup(registry.Set(fault, testonlyfailpoint.AnyScope))
	value := testonlyfailpoint.New(valueKey)
	value.Return(42)
	t.Cleanup(registry.Set(value, testonlyfailpoint.AnyScope))
	switchFP := testonlyfailpoint.New(switchKey).On()
	t.Cleanup(registry.Set(switchFP, testonlyfailpoint.AnyScope))

	require.ErrorIs(t, faultKey.Fail(ctx, testonlyfailpoint.FromCtx), injectedErr)
	err, injected := faultKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)

	fault.CallWith(func(_ context.Context, err error) error { return err })
	require.ErrorIs(t, faultKey.FailWith(ctx, testonlyfailpoint.FromCtx, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, testonlyfailpoint.FromCtx, injectedErr)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)

	got, injected := valueKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.Equal(t, 42, got)
	require.True(t, injected)
	require.True(t, switchKey.Trip(ctx, testonlyfailpoint.FromCtx))
}
