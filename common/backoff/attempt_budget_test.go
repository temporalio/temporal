package backoff

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAttemptBudgetConcurrentAdmission(t *testing.T) {
	b := NewAttemptBudget(17)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.TryAcquire() {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int64(17), admitted.Load())
	require.Zero(t, b.Remaining())
	require.False(t, b.TryAcquire())
}

func TestAttemptBudgetRetryAndCancellation(t *testing.T) {
	b := NewAttemptBudget(2)
	transient := errors.New("transient")
	calls := 0
	policy := NewExponentialRetryPolicy(time.Millisecond).WithMaximumAttempts(10)
	_, err := ThrottleRetryContextWithAttemptBudget(context.Background(),
		func(context.Context) (string, error) {
			calls++
			return "", transient
		}, policy, nil, b)
	// Preserve the last operation error when its last allowed attempt fails.
	require.ErrorIs(t, err, transient)
	require.Equal(t, 2, calls)
	require.Zero(t, b.Remaining())
	_, err = ThrottleRetryContextWithAttemptBudget(context.Background(),
		func(context.Context) (string, error) {
			t.Fatal("exhausted budget must not invoke operation")
			return "", nil
		}, policy, nil, b)
	require.ErrorIs(t, err, ErrAttemptBudgetExhausted)

	b = NewAttemptBudget(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = ThrottleRetryContextWithAttemptBudget(ctx,
		func(context.Context) (string, error) {
			t.Fatal("canceled context must not invoke operation")
			return "", nil
		}, policy, nil, b)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, uint64(1), b.Remaining())
	result, err := ThrottleRetryContextWithAttemptBudget(context.Background(),
		func(context.Context) (string, error) { return "ok", nil },
		policy, nil, b)
	require.NoError(t, err)
	require.Equal(t, "ok", result)
}
