//go:build test_dep

package testhooks

import "go.uber.org/fx"

// Module provides the test hooks of the failpoint registry.
var Module = fx.Options(
	fx.Provide(NewTestHooksOn),
)
