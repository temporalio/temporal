//go:build test_dep

package testhooks_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

func TestModuleProvidesTheHooksOfTheRegistry(t *testing.T) {
	registry := failpoint.NewRegistry()
	var provided testhooks.TestHooks
	app := fx.New(fx.NopLogger, fx.Supply(registry), testhooks.Module, fx.Populate(&provided))
	require.NoError(t, app.Err())

	scope := namespace.ID("test-namespace")
	called := false
	t.Cleanup(testhooks.Set(
		testhooks.NewTestHooksOn(registry),
		testhooks.UpdateWithStartInBetweenLockAndStart,
		func() { called = true },
		scope,
	))

	testhooks.Call(provided, testhooks.UpdateWithStartInBetweenLockAndStart, scope)
	require.True(t, called)
}

func TestModuleWithoutARegistryProvidesHooksOfItsOwn(t *testing.T) {
	var provided testhooks.TestHooks
	app := fx.New(fx.NopLogger, testhooks.Module, fx.Populate(&provided))
	require.NoError(t, app.Err())
	require.NotNil(t, provided)
}
