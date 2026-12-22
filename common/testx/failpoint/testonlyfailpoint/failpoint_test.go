//go:build test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
	"go.temporal.io/testx/parallelsuite"
)

var (
	faultKey    = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey    = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	callKey     = testonlyfailpoint.NewValueKey[func()]("testonly.call", "Inject a test callback.")
	switchKey   = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
	tenant      = testonlyfailpoint.NewDimension("tenant")
	originalErr = errors.New("declared test error")
	catalogErr  = testonlyfailpoint.DeclareError("testonly.error", originalErr)
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

func (s *failpointSuite) TestCall() {
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(callKey)
	registry.Set(fp, tenant.Matches("selected"))
	ctx := s.Context()
	calls := 0
	testonlyfailpoint.Call(ctx, callKey, registry, tenant.Is("selected"))
	s.Zero(calls)

	fp.Return(func() { calls++ }, testonlyfailpoint.Once)
	testonlyfailpoint.Call(ctx, callKey, registry, tenant.Is("other"))
	s.Zero(calls)

	testonlyfailpoint.Call(ctx, callKey, registry, tenant.Is("selected"))
	testonlyfailpoint.Call(ctx, callKey, registry, tenant.Is("selected"))
	s.Equal(1, calls)

	fp.Return(nil)
	testonlyfailpoint.Call(ctx, callKey, registry, tenant.Is("selected"))
	s.EqualValues(2, fp.TotalFires())
}

func (s *failpointSuite) TestDeclarationsEnabled() {
	keys := failpoint.Keys()
	for _, name := range []string{
		"testonly.fault", "testonly.switch",
	} {
		info, found := failpoint.LookupKey(name)
		s.True(found, "missing key %q", name)
		s.Contains(keys, info)
	}
	err, lookupErr := failpoint.ResolveError("testonly.error")
	s.NoError(lookupErr)
	s.Same(originalErr, catalogErr)
	s.Same(catalogErr, err)

	s.PanicsWithValue(`failpoint: duplicate key "testonly.switch"`, func() {
		//nolint:failpointlint // Verify that a duplicate declaration panics.
		testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
	})
	s.PanicsWithValue(`failpoint: duplicate key "testonly.value"`, func() {
		//nolint:failpointlint // Value keys reserve their names without appearing in Keys.
		testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	})
	s.PanicsWithValue(`failpoint: duplicate error "testonly.error"`, func() {
		//nolint:failpointlint // Verify that a duplicate declaration panics.
		testonlyfailpoint.DeclareError("testonly.error", catalogErr)
	})
	s.Panics(func() {
		//nolint:failpointlint // Verify that an uppercase key name panics.
		testonlyfailpoint.NewSwitch("testonly.Invalid", "Enable a test branch.")
	})
}

func (s *failpointSuite) TestGuardedFaultKey() {
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(faultKey)
	registry.Set(fp, tenant.Matches("selected"))
	s.Same(fp, registry.Get(faultKey, tenant.Matches("selected")))

	ctx := testonlyfailpoint.WithScope(s.Context(), tenant.Is("selected"))
	injectedErr := errors.New("injected fault")
	fp.Return(injectedErr, testonlyfailpoint.Once)
	s.NoError(faultKey.Fail(ctx, registry, tenant.Is("other")))
	s.ErrorIs(faultKey.Fail(ctx, registry), injectedErr)
	err, injected := faultKey.Execute(ctx, registry)
	s.NoError(err)
	s.False(injected)

	fp.CallWith(func(_ context.Context, err error) error { return err })
	s.ErrorIs(faultKey.FailWith(ctx, registry, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, registry, injectedErr)
	s.ErrorIs(err, injectedErr)
	s.True(injected)
	err, injected = faultKey.ExecuteWith(ctx, registry, nil)
	s.NoError(err)
	s.True(injected)
}

func (s *failpointSuite) TestGuardedFaultGate() {
	ctx, cancel := context.WithTimeout(s.Context(), 5*time.Second)
	defer cancel()
	registry := failpointtest.NewRegistry(s.T())
	fp := testonlyfailpoint.New(faultKey)
	registry.Set(fp, testonlyfailpoint.AnyScope)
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
	s.NoError(gate.WaitBlocked(ctx))
	injectedErr := errors.New("gate release")
	gate.UnblockOne(injectedErr)
	s.Equal(outcome{injectedErr, true}, s.Rcv(result))
	s.ErrorIs(gate.WaitBlocked(ctx), testonlyfailpoint.ErrNotBlocked)
}

func (s *failpointSuite) TestGuardedValueKeyAndSwitch() {
	registry := failpointtest.NewRegistry(s.T())
	value := failpoint.New(valueKey)
	value.Return(42)
	registry.Set(value, testonlyfailpoint.AnyScope)
	switchFP := failpoint.New(switchKey).On()
	registry.Set(switchFP, tenant.Matches("selected"))

	got, injected := valueKey.Execute(s.Context(), registry)
	s.True(injected)
	s.Equal(42, got)
	s.False(switchKey.Trip(s.Context(), registry, tenant.Is("other")))
	s.True(switchKey.Trip(s.Context(), registry, tenant.Is("selected")))
}

func (s *failpointSuite) TestZeroKeysDoNothing() {
	registry := failpointtest.NewRegistry(s.T())
	ctx := s.Context()

	var fault testonlyfailpoint.FaultKey
	s.NoError(fault.Fail(ctx, registry))
	s.NoError(fault.FailWith(ctx, registry, "argument"))
	err, injected := fault.Execute(ctx, registry)
	s.NoError(err)
	s.False(injected)
	err, injected = fault.ExecuteWith(ctx, registry, "argument")
	s.NoError(err)
	s.False(injected)

	var value testonlyfailpoint.ValueKey[int]
	got, injected := value.Execute(ctx, registry)
	s.Zero(got)
	s.False(injected)

	var sw testonlyfailpoint.Switch
	s.False(sw.Trip(ctx, registry))

	var callback testonlyfailpoint.ValueKey[func()]
	testonlyfailpoint.Call(ctx, callback, registry)
}

func (s *failpointSuite) TestGuardedFailpointsFromCtx() {
	registry := failpointtest.NewRegistry(s.T())
	ctx := testonlyfailpoint.WithRegistry(s.Context(), registry)
	registries := testonlyfailpoint.Registries(ctx)
	s.Len(registries, 1)
	s.Same(registry, registries[0])
	s.Same(failpoint.FromCtx, testonlyfailpoint.FromCtx)

	injectedErr := errors.New("injected fault")
	fault := testonlyfailpoint.New(faultKey)
	fault.Return(injectedErr)
	registry.Set(fault, testonlyfailpoint.AnyScope)
	value := testonlyfailpoint.New(valueKey)
	value.Return(42)
	registry.Set(value, testonlyfailpoint.AnyScope)
	switchFP := testonlyfailpoint.New(switchKey).On()
	registry.Set(switchFP, testonlyfailpoint.AnyScope)

	s.ErrorIs(faultKey.Fail(ctx, testonlyfailpoint.FromCtx), injectedErr)
	err, injected := faultKey.Execute(ctx, testonlyfailpoint.FromCtx)
	s.ErrorIs(err, injectedErr)
	s.True(injected)

	fault.CallWith(func(_ context.Context, err error) error { return err })
	s.ErrorIs(faultKey.FailWith(ctx, testonlyfailpoint.FromCtx, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, testonlyfailpoint.FromCtx, injectedErr)
	s.ErrorIs(err, injectedErr)
	s.True(injected)

	got, injected := valueKey.Execute(ctx, testonlyfailpoint.FromCtx)
	s.Equal(42, got)
	s.True(injected)
	s.True(switchKey.Trip(ctx, testonlyfailpoint.FromCtx))
}

func (s *failpointSuite) TestValueHookUsesTypedScopeAndCleansUp() {
	registry := testonlyfailpoint.NewRegistry()
	type tenantID string
	scope := tenantID("selected")
	hook := testonlyfailpoint.NewValueHook(valueKey, 42, tenant.Matches[tenantID])
	s.Equal(tenantID(""), hook.ScopeOf())
	s.Panics(func() { hook.Apply(registry, string(scope)) })
	remove := hook.Apply(registry, scope)
	s.T().Cleanup(remove)

	value, found := valueKey.Execute(s.Context(), registry, tenant.Is(scope))
	s.Equal([2]any{42, true}, [2]any{value, found})
	remove()
	_, found = valueKey.Execute(s.Context(), registry, tenant.Is(scope))
	s.False(found)
}
