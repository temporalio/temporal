//go:build !test_dep

package testhooks_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
	"go.uber.org/fx"
)

func TestModuleProvidesEmptyHooksWithoutARegistry(t *testing.T) {
	key := testonlyfailpoint.NewKey[func(), namespace.ID]()
	var provided testhooks.TestHooks
	app := fx.New(fx.NopLogger, testhooks.Module, fx.Populate(&provided))
	require.NoError(t, app.Err())

	_, ok := testhooks.Get(provided, key, namespace.ID("test-namespace"))
	require.False(t, ok)
}
