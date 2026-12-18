package testhooks

import "go.uber.org/fx"

// TestHooks is the empty Fx dependency used by go.temporal.io/auto-scaled-workers.
// TODO: remove once go.temporal.io/auto-scaled-workers stops importing it
type TestHooks struct{}

// Module provides empty test hooks.
var Module = fx.Provide(func() TestHooks { return TestHooks{} })
