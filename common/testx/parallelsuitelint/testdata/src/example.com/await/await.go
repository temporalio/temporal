// Package await forwards to await and aliases its T, as a wrapper package would.
package await

import (
	"context"
	"testing"

	"go.temporal.io/testx/await"
)

type T = await.T
type Option = await.Option

func Require(ctx context.Context, tb testing.TB, attempt func(*T), opts ...Option) {
	await.Require(ctx, tb, attempt, opts...)
}

func Rcv[V any](tb testing.TB, ch <-chan V) V {
	return await.Rcv(tb, ch)
}

func Snd[V any](tb testing.TB, ch chan<- V, value V) {
	await.Snd(tb, ch, value)
}

func RequireTrue(testing.TB, func() bool, Option) {}
