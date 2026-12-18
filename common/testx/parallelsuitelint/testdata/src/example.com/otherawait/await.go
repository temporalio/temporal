// Package otherawait looks like await but defines its own T, so its calls are not await calls.
package otherawait

import (
	"testing"

	"go.temporal.io/testx/await"
)

type T await.T

func RequireTrue(tb testing.TB, ready func() bool, opts ...await.Option) {
	await.RequireTrue(tb, ready, opts...)
}
