// Package testhooks is a stub for the legacy test-only calls failpointlint recognizes.
package testhooks

import "go.temporal.io/testx/failpoint"

const Enabled = false

type Key[T any, S any] struct{}

func Get[T any, S any](*failpoint.Registry, Key[T, S], S) (T, bool) {
	var zero T
	return zero, false
}

func CallLegacy[S any](*failpoint.Registry, Key[func(), S], S) {}
