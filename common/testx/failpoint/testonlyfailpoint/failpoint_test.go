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
	require.False(t, switchKey.Trip(registry, tenant.Is("other")))
	require.True(t, switchKey.Trip(registry, tenant.Is("selected")))
}

func TestContextRegistries(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	empty := testonlyfailpoint.NewRegistry()
	first := testonlyfailpoint.NewRegistry()
	last := testonlyfailpoint.NewRegistry()
	parent := testonlyfailpoint.WithRegistry(t.Context(), empty)
	sibling := testonlyfailpoint.WithRegistry(parent, last)
	ctx := testonlyfailpoint.WithRegistry(parent, first)
	ctx = testonlyfailpoint.WithRegistry(ctx, last)
	require.Same(t, ctx, testonlyfailpoint.WithRegistry(ctx, nil))
	require.Len(t, testonlyfailpoint.Registries(parent), 1)
	registries := testonlyfailpoint.Registries(ctx)
	require.Len(t, registries, 3)
	require.Same(t, empty, registries[0])
	require.Same(t, first, registries[1])
	require.Same(t, last, registries[2])
	registries[0] = nil
	testonlyfailpoint.Registries(parent)[0] = nil
	require.Equal(t, []*testonlyfailpoint.Registry{empty}, testonlyfailpoint.Registries(parent))
	require.Equal(t, []*testonlyfailpoint.Registry{empty, last}, testonlyfailpoint.Registries(sibling))
	require.Equal(t, []*testonlyfailpoint.Registry{empty, first, last}, testonlyfailpoint.Registries(ctx))

	firstFault := testonlyfailpoint.New(faultKey)
	firstFault.Return(nil, testonlyfailpoint.Once)
	t.Cleanup(first.Set(firstFault, tenant.Matches("selected")))
	lastFault := testonlyfailpoint.New(faultKey)
	injectedErr := errors.New("fallback fault")
	lastFault.Return(injectedErr)
	t.Cleanup(last.Set(lastFault, testonlyfailpoint.AnyScope))

	require.ErrorIs(t, faultKey.FailCtx(ctx, tenant.Is("other")), injectedErr)
	err, injected := faultKey.ExecuteCtx(ctx, tenant.Is("selected"))
	require.NoError(t, err)
	require.True(t, injected)
	require.ErrorIs(t, faultKey.FailCtx(ctx, tenant.Is("selected")), injectedErr)

	firstValue := testonlyfailpoint.New(valueKey)
	firstValue.Return(0, testonlyfailpoint.Once)
	t.Cleanup(first.Set(firstValue, testonlyfailpoint.AnyScope))
	lastValue := testonlyfailpoint.New(valueKey)
	lastValue.Return(7)
	t.Cleanup(last.Set(lastValue, testonlyfailpoint.AnyScope))
	got, injected := valueKey.ExecuteCtx(ctx)
	require.True(t, injected)
	require.Zero(t, got)
	require.Zero(t, lastValue.TotalFires())
	got, injected = valueKey.ExecuteCtx(ctx)
	require.True(t, injected)
	require.Equal(t, 7, got)

	switchFP := testonlyfailpoint.New(switchKey).On(testonlyfailpoint.Once)
	t.Cleanup(first.Set(switchFP, testonlyfailpoint.AnyScope))
	fallback := testonlyfailpoint.New(switchKey).On(testonlyfailpoint.Once)
	t.Cleanup(last.Set(fallback, testonlyfailpoint.AnyScope))
	require.True(t, switchKey.TripCtx(ctx))
	require.Zero(t, fallback.TotalFires())
	require.True(t, switchKey.TripCtx(ctx))
	require.False(t, switchKey.TripCtx(ctx))
}

func TestContextRegistryCanceledHold(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	first := testonlyfailpoint.NewRegistry()
	hold := testonlyfailpoint.New(faultKey)
	hold.Block(testonlyfailpoint.Once)
	t.Cleanup(first.Set(hold, testonlyfailpoint.AnyScope))
	last := testonlyfailpoint.NewRegistry()
	fallback := testonlyfailpoint.New(faultKey)
	fallback.Return(errors.New("fallback fault"), testonlyfailpoint.Once)
	t.Cleanup(last.Set(fallback, testonlyfailpoint.AnyScope))

	ctx := testonlyfailpoint.WithRegistry(t.Context(), first)
	ctx = testonlyfailpoint.WithRegistry(ctx, last)
	ctx, cancel := context.WithCancel(ctx)
	cancel()

	err, injected := faultKey.ExecuteCtx(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, injected)
	require.Zero(t, fallback.TotalFires())
}
