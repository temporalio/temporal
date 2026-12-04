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

// PositionalPoll converts a positional poll interval into an option: a positive
// interval is fixed, as it was before backoff, and zero selects the default.
func PositionalPoll(interval time.Duration) Option {
	if interval > 0 {
		return await.PollFixed(interval)
	}
	return await.PollBackoff(interval)
}

func Rcv[T any](tb testing.TB, ch <-chan T) T {
	tb.Helper()
	return await.Rcv(tb, ch)
}

func Snd[T any](tb testing.TB, ch chan<- T, value T) {
	tb.Helper()
	await.Snd(tb, ch, value)
}

func Require(ctx context.Context, tb testing.TB, condition func(*T), timeout, pollInterval time.Duration) {
	tb.Helper()
	await.Require(ctx, tb, condition, timeout, PositionalPoll(pollInterval))
}

func Requiref(ctx context.Context, tb testing.TB, condition func(*T), timeout, pollInterval time.Duration, msg string, args ...any) {
	tb.Helper()
	await.Requiref(ctx, tb, condition, timeout, pollInterval, msg, args...)
}

func RequireTrue(tb testing.TB, condition func() bool, timeout, pollInterval time.Duration) {
	tb.Helper()
	await.RequireTrue(tb, condition, timeout, PositionalPoll(pollInterval))
}

func RequireTruef(tb testing.TB, condition func() bool, timeout, pollInterval time.Duration, msg string, args ...any) {
	tb.Helper()
	await.RequireTruef(tb, condition, timeout, pollInterval, msg, args...)
}
