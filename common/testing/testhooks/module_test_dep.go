//go:build test_dep

package testhooks

import (
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module provides the test hooks of the failpoint registry. A graph without a registry gets hooks
// of a registry of its own.
var Module = fx.Options(
	fx.Provide(func(params struct {
		fx.In
		Registry *failpoint.Registry `optional:"true"`
	}) TestHooks {
		registry := params.Registry
		if registry == nil {
			registry = failpoint.NewRegistry()
		}
		return NewTestHooksOn(registry)
	}),
)
