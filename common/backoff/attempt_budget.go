package backoff

import (
	"context"
	"errors"
	"sync/atomic"
)

// ErrAttemptBudgetExhausted indicates that no more operation attempts may
// start within the shared budget. It is not a transient operation failure.
var ErrAttemptBudgetExhausted = errors.New("shared attempt budget exhausted")

// AttemptBudget limits the total number of admitted attempts across concurrent
// operations, including their initial calls. It is process-local and must not
// be copied after first use. A zero budget denies all attempts.
type AttemptBudget struct {
	remaining atomic.Uint64
}

func NewAttemptBudget(limit uint64) *AttemptBudget {
	b := &AttemptBudget{}
	b.remaining.Store(limit)
	return b
}

func (b *AttemptBudget) Remaining() uint64 {
	if b == nil {
		return 0
	}
	return b.remaining.Load()
}

// TryAcquire reserves one attempt atomically. Reservations are not refunded:
// a failed or canceled remote request may already have consumed resources.
func (b *AttemptBudget) TryAcquire() bool {
	if b == nil {
		return false
	}
	for {
		n := b.remaining.Load()
		if n == 0 {
			return false
		}
		if b.remaining.CompareAndSwap(n, n-1) {
			return true
		}
	}
}

// ThrottleRetryContextWithAttemptBudget applies the existing resource-aware
// backoff while admitting each operation through a shared attempt budget.
// This is for process-local orchestration, not a durable Workflow budget.
func ThrottleRetryContextWithAttemptBudget[T any](
	ctx context.Context,
	fn func(context.Context) (T, error),
	policy RetryPolicy,
	isRetryable IsRetryable,
	budget *AttemptBudget,
) (T, error) {
	return ThrottleRetryContextWithReturn(ctx, func(ctx context.Context) (T, error) {
		var zero T
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if !budget.TryAcquire() {
			return zero, ErrAttemptBudgetExhausted
		}
		return fn(ctx)
	}, policy, func(err error) bool {
		if errors.Is(err, ErrAttemptBudgetExhausted) || budget.Remaining() == 0 {
			return false
		}
		return isRetryable == nil || isRetryable(err)
	})
}
