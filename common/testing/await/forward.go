// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/await.
package await

import (
	"context"
	"testing"
	"time"

	"go.temporal.io/testx/await"
)

type (
	T      = await.T
	Option = await.Option
)

// PollBackoff starts polling at initial and backs off from there.
func PollBackoff(initial time.Duration) Option {
	return await.PollBackoff(initial)
}

// PollFixed polls at exactly the given interval.
func PollFixed(interval time.Duration) Option {
	return await.PollFixed(interval)
}

// Options combines options into one that applies them in order.
func Options(opts ...Option) Option {
	return await.Options(opts...)
}

// Timeout sets how long to keep polling.
func Timeout(d time.Duration) Option {
	return await.Timeout(d)
}

func Rcv[T any](tb testing.TB, ch <-chan T) T {
	tb.Helper()
	return await.Rcv(tb, ch)
}

func Snd[T any](tb testing.TB, ch chan<- T, value T) {
	tb.Helper()
	await.Snd(tb, ch, value)
}

func Require(ctx context.Context, tb testing.TB, condition func(*T), opts ...Option) {
	tb.Helper()
	await.Require(ctx, tb, condition, opts...)
}

func Requiref(ctx context.Context, tb testing.TB, condition func(*T), timeout, pollInterval time.Duration, msg string, args ...any) {
	tb.Helper()
	await.Requiref(ctx, tb, condition, timeout, pollInterval, msg, args...)
}

func RequireTrue(tb testing.TB, condition func() bool, opts ...Option) {
	tb.Helper()
	await.RequireTrue(tb, condition, opts...)
}

func RequireTruef(tb testing.TB, condition func() bool, timeout, pollInterval time.Duration, msg string, args ...any) {
	tb.Helper()
	await.RequireTruef(tb, condition, timeout, pollInterval, msg, args...)
}
