//go:build !test_dep

package testhooks

import "go.uber.org/fx"

// Module provides empty test hooks: without the test_dep build tag there is nothing to hook.
var Module = fx.Options(
	fx.Provide(NewTestHooks),
)
