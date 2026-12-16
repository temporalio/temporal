package contextutil

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const testTolerance = 5 * time.Second

func TestWithDeadlineBuffer(t *testing.T) {
	const timeout = 10 * time.Minute
	const buffer = 1 * time.Minute
	start := time.Now()

	t.Run("parent is cancelled", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		cancel()

		child, _ := WithDeadlineBuffer(parent, timeout, buffer)
		require.Equal(t, parent, child)
	})

	t.Run("parent has no deadline", func(t *testing.T) {
		parent := context.Background()

		t.Run("timeout specified", func(t *testing.T) {
			child, _ := WithDeadlineBuffer(parent, timeout, 0)
			dl, _ := child.Deadline()
			require.WithinDuration(t, start.Add(timeout), dl, testTolerance)
		})
	})

	t.Run("parent has deadline", func(t *testing.T) {
		parent, parentCancel := context.WithTimeout(context.Background(), timeout)
		defer parentCancel()
		parentDeadline, _ := parent.Deadline()

		t.Run("enough buffer left", func(t *testing.T) {
			child, _ := WithDeadlineBuffer(parent, math.MaxInt, buffer)
			dl, _ := child.Deadline()
			require.WithinDuration(t, parentDeadline.Add(-buffer), dl, testTolerance)
		})

		t.Run("no buffer left", func(t *testing.T) {
			child, _ := WithDeadlineBuffer(parent, math.MaxInt, math.MaxInt)
			require.Equal(t, child.Err(), context.DeadlineExceeded)
		})

		t.Run("enough buffer left but less than max timeout", func(t *testing.T) {
			child, _ := WithDeadlineBuffer(parent, timeout/2, buffer)
			dl, _ := child.Deadline()
			require.WithinDuration(t, parentDeadline.Add(-timeout/2), dl, testTolerance)
		})
	})
}

func TestWithLatestDeadline(t *testing.T) {
	type contextKey struct{}
	now := time.Now()
	early := now.Add(time.Minute)
	late := now.Add(time.Hour)
	newCtx := func(t *testing.T, name string, deadline time.Time) context.Context {
		ctx := context.WithValue(t.Context(), contextKey{}, name)
		if deadline.IsZero() {
			return ctx
		}
		ctx, cancel := context.WithDeadline(ctx, deadline)
		t.Cleanup(cancel)
		return ctx
	}
	canceled := func(t *testing.T, name string, deadline time.Time) context.Context {
		ctx, cancel := context.WithCancel(newCtx(t, name, deadline))
		cancel()
		return ctx
	}

	tests := []struct {
		name         string
		ctxs         func(t *testing.T) []context.Context
		wantValue    string
		wantDeadline time.Time
	}{
		{
			name: "latest deadline",
			ctxs: func(t *testing.T) []context.Context {
				return []context.Context{newCtx(t, "early", early), newCtx(t, "late", late), newCtx(t, "early2", early)}
			},
			wantValue:    "late",
			wantDeadline: late,
		},
		{
			name: "canceled context with latest deadline",
			ctxs: func(t *testing.T) []context.Context {
				return []context.Context{newCtx(t, "early", early), canceled(t, "late", late)}
			},
			wantValue:    "late",
			wantDeadline: late,
		},
		{
			name: "all canceled",
			ctxs: func(t *testing.T) []context.Context {
				return []context.Context{canceled(t, "early", early), canceled(t, "late", late)}
			},
			wantValue:    "late",
			wantDeadline: late,
		},
		{
			name: "context without deadline",
			ctxs: func(t *testing.T) []context.Context {
				return []context.Context{newCtx(t, "late", late), canceled(t, "none", time.Time{}), newCtx(t, "none2", time.Time{})}
			},
			wantValue:    "none",
			wantDeadline: time.Time{}, // no deadline
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := WithLatestDeadline(slices.Values(tt.ctxs(t)))
			require.NoError(t, ctx.Err())
			require.Equal(t, tt.wantValue, ctx.Value(contextKey{}))
			deadline, ok := ctx.Deadline()
			require.Equal(t, !tt.wantDeadline.IsZero(), ok)
			require.Equal(t, tt.wantDeadline, deadline)

			cancel()
			require.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}
}
