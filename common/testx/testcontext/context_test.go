package testcontext

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWithTimeout(t *testing.T) {
	t.Parallel()

	t.Run("default", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t)
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(maxTimeout), deadline)
			require.Equal(t, 90*time.Second, DefaultTimeout())
		})
	})

	t.Run("custom", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t, WithTimeout(time.Second))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(time.Second), deadline)
		})
	})

	t.Run("custom above the default lifetime", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t, WithTimeout(5*time.Minute))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(5*time.Minute), deadline)
		})
	})

	t.Run("capped by go test timeout", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			tb := newRecordingTB()
			tb.goTestDeadline = start.Add(time.Minute)
			tb.run(func() {
				ctx := For(tb, WithTimeout(5*time.Minute))
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, tb.goTestDeadline, deadline)
				<-ctx.Done()
				require.Equal(t, &TimeoutError{Timeout: time.Minute, LimitedBy: limitGoTestTimeout}, context.Cause(ctx))
			})
			require.Equal(t, "test exceeded timeout of 1m0s (limited by go test timeout)", tb.error())
		})
	})

	t.Run("conflicting timeout fails", func(t *testing.T) {
		t.Parallel()

		tb := newRecordingTB()
		tb.run(func() {
			Configure(tb, WithTimeout(time.Minute))
			For(tb, WithTimeout(time.Second))
		})
		require.Equal(t, "testcontext: test context already exists with timeout 1m0s; cannot change it to 1s", tb.fatal())
	})

	t.Run("done closes at the reported deadline", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			tb := newRecordingTB()
			tb.run(func() {
				ctx := For(tb)
				deadline, ok := ctx.Deadline()
				require.True(t, ok)

				<-ctx.Done()
				require.Equal(t, deadline, time.Now())
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
				require.Equal(t, &TimeoutError{Timeout: maxTimeout, LimitedBy: limitTestTimeout}, context.Cause(ctx))
				require.ErrorIs(t, context.Cause(ctx), context.DeadlineExceeded)
			})
		})
	})

	t.Run("captured context and children outlive the default timeout", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx := For(t)
			child, cancel := context.WithTimeout(ctx, time.Hour)
			defer cancel()

			// A child cannot outlive its parent: its deadline is the test
			// context's.
			want, _ := ctx.Deadline()
			got, ok := child.Deadline()
			require.True(t, ok)
			require.Equal(t, want, got)

			select {
			case <-child.Done():
				t.Fatalf("child ended before the test context deadline: %v", context.Cause(child))
			case <-time.After(DefaultTimeout() + 10*time.Second):
			}
			require.NoError(t, ctx.Err())
			require.Same(t, ctx, For(t), "the test context must never be replaced")
		})
	})

	t.Run("children see the test context's cause", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			tb := newRecordingTB()
			t.Cleanup(tb.runCleanups)
			ctx := For(tb, WithTimeout(time.Second))
			cancelChild, cancel := context.WithCancel(ctx)
			defer cancel()
			timeoutChild, cancelTimeout := context.WithTimeout(ctx, time.Hour)
			defer cancelTimeout()

			<-cancelChild.Done()
			<-timeoutChild.Done()
			cause := context.Cause(ctx)
			require.Equal(t, &TimeoutError{Timeout: time.Second, LimitedBy: limitExplicitTimeout}, cause)
			for _, child := range []context.Context{cancelChild, timeoutChild} {
				require.ErrorIs(t, child.Err(), context.DeadlineExceeded)
				require.Same(t, cause, context.Cause(child))
			}
		})
	})

	t.Run("shorter child keeps its own deadline", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx := For(t)
			child, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			<-child.Done()
			require.NoError(t, ctx.Err())
			require.Equal(t, context.DeadlineExceeded, context.Cause(child), "the child's own deadline is not a test timeout")
		})
	})

	t.Run("concurrent calls share one context", func(t *testing.T) {
		t.Parallel()

		ctx := For(t)
		var wg sync.WaitGroup
		got := make([]context.Context, 8)
		for i := range got {
			wg.Go(func() {
				got[i] = For(t)
			})
		}
		wg.Wait()

		for _, c := range got {
			require.Same(t, ctx, c)
		}
	})
}

func TestName(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		context  func(*testing.T) context.Context
		wantName string
	}{
		{
			name:     "foreign",
			context:  func(t *testing.T) context.Context { return t.Context() },
			wantName: "",
		},
		{
			name:     "test",
			context:  func(t *testing.T) context.Context { return For(t) },
			wantName: t.Name() + "/test",
		},
		{
			name:     "derived",
			context:  func(t *testing.T) context.Context { return context.WithoutCancel(For(t)) },
			wantName: t.Name() + "/derived",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := tc.context(t)
			require.Equal(t, tc.wantName, Name(ctx))
		})
	}

	t.Run("parent context in child test", func(t *testing.T) {
		t.Parallel()
		ctx := For(t)
		name := t.Name()
		t.Run("child", func(t *testing.T) {
			t.Parallel()
			require.Equal(t, name, Name(ctx))
			require.Equal(t, t.Name(), Name(For(t)))
		})
	})
}

func TestContextDecorators(t *testing.T) {
	t.Parallel()

	t.Run("applied once across calls", func(t *testing.T) {
		t.Parallel()

		type key struct{}

		var calls atomic.Int32
		decorator := func(ctx context.Context) context.Context {
			calls.Add(1)
			return context.WithValue(ctx, key{}, "decorated")
		}

		AttachDecorator(t, key{}, decorator)
		ctx := For(t)
		require.Equal(t, "decorated", ctx.Value(key{}))

		// The same key stays a no-op after For.
		AttachDecorator(t, key{}, decorator)
		require.Same(t, ctx, For(t))
		require.Equal(t, int32(1), calls.Load(), "decorator should only be applied once")
	})

	t.Run("applied once for same key", func(t *testing.T) {
		t.Parallel()

		type key struct{}

		var calls atomic.Int32
		decorator := func(ctx context.Context) context.Context {
			calls.Add(1)
			return context.WithValue(ctx, key{}, "decorated")
		}

		AttachDecorator(t, key{}, decorator)
		AttachDecorator(t, key{}, decorator)
		ctx := For(t)

		require.Equal(t, "decorated", ctx.Value(key{}))
		require.Equal(t, int32(1), calls.Load(), "decorator should only be applied once")
	})

	t.Run("multiple decorators", func(t *testing.T) {
		t.Parallel()

		type key1 struct{}
		type key2 struct{}

		AttachDecorator(t, key1{}, func(ctx context.Context) context.Context {
			return context.WithValue(ctx, key1{}, "one")
		})
		AttachDecorator(t, key2{}, func(ctx context.Context) context.Context {
			return context.WithValue(ctx, key2{}, "two")
		})
		ctx := For(t)

		require.Equal(t, "one", ctx.Value(key1{}))
		require.Equal(t, "two", ctx.Value(key2{}))
	})

	t.Run("after Configure", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			type key struct{}

			start := time.Now()
			Configure(t, WithTimeout(time.Minute))
			AttachDecorator(t, key{}, func(ctx context.Context) context.Context {
				return context.WithValue(ctx, key{}, "decorated")
			})
			ctx := For(t)

			require.Equal(t, "decorated", ctx.Value(key{}))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(time.Minute), deadline)
		})
	})

	t.Run("new key after For reaches existing contexts", func(t *testing.T) {
		t.Parallel()

		type key struct{}

		before := For(t)
		derived, cancel := context.WithCancel(before)
		defer cancel()
		AttachDecorator(t, key{}, func(ctx context.Context) context.Context {
			return context.WithValue(ctx, key{}, "decorated")
		})

		after := For(t)
		require.Same(t, before, after)
		require.Equal(t, "decorated", before.Value(key{}))
		require.Equal(t, "decorated", after.Value(key{}))
		require.Equal(t, "decorated", derived.Value(key{}))
		require.Equal(t, t.Name(), Name(derived))
	})

	for _, tc := range []struct {
		name   string
		change func(context.Context) (context.Context, context.CancelFunc)
	}{
		{name: "changes cancellation", change: context.WithCancel},
		{name: "changes deadline", change: func(ctx context.Context) (context.Context, context.CancelFunc) {
			deadline, _ := ctx.Deadline()
			return context.WithDeadline(ctx, deadline.Add(-time.Second))
		}},
		{name: "changes deadline without changing Done", change: func(ctx context.Context) (context.Context, context.CancelFunc) {
			deadline, _ := ctx.Deadline()
			return deadlineOverride{Context: ctx, deadline: deadline.Add(-time.Second)}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			type key struct{}
			tb := newRecordingTB()
			t.Cleanup(tb.runCleanups)
			ctx := For(tb)
			done := make(chan struct{})
			go func() {
				defer close(done)
				AttachDecorator(tb, key{}, func(parent context.Context) context.Context {
					changed, cancel := tc.change(parent)
					if cancel != nil {
						t.Cleanup(cancel)
					}
					return context.WithValue(changed, key{}, "invalid")
				})
			}()
			<-done

			require.Equal(t, "testcontext: context decorator for key {} must only add values; it changed the context's cancellation or deadline (use Configure with WithTimeout for the deadline)", tb.fatal())
			require.Nil(t, ctx.Value(key{}))
			AttachDecorator(tb, key{}, func(parent context.Context) context.Context {
				return context.WithValue(parent, key{}, "valid")
			})
			require.Equal(t, "valid", ctx.Value(key{}))
		})
	}
}

type deadlineOverride struct {
	context.Context
	deadline time.Time
}

func (c deadlineOverride) Deadline() (time.Time, bool) { return c.deadline, true }

func TestCleanupCancelsContext(t *testing.T) {
	t.Parallel()

	var ctx context.Context
	t.Run("subtest", func(t *testing.T) {
		ctx = For(t)
		require.NoError(t, ctx.Err())
	})
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Equal(t, context.Canceled, context.Cause(ctx), "the test ended before its deadline")
}

func TestCleanup(t *testing.T) {
	t.Parallel()

	t.Run("reports timeout", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			tb := newRecordingTB()
			tb.run(func() {
				ctx := For(tb, WithTimeout(time.Millisecond))
				<-ctx.Done() // let the deadline pass
			})

			require.Equal(t, "test exceeded timeout of 1ms (limited by explicit test timeout)", tb.error())
		})
	})

	t.Run("silent when the test ends in time", func(t *testing.T) {
		t.Parallel()

		tb := newRecordingTB()
		tb.run(func() {
			For(tb)
		})

		require.Empty(t, tb.error())
	})
}

func TestEnvTimeout(t *testing.T) {
	t.Run("below the default lifetime", func(t *testing.T) {
		t.Setenv("TEMPORAL_TEST_TIMEOUT", "10s")

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t)
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			// TEMPORAL_TEST_TIMEOUT only raises the lifetime; it does not pin
			// an exact deadline the way WithTimeout does.
			require.Equal(t, start.Add(maxTimeout), deadline)
			require.Equal(t, 10*time.Second, DefaultTimeout())
		})
	})

	t.Run("above the default lifetime", func(t *testing.T) {
		t.Setenv("TEMPORAL_TEST_TIMEOUT", "5m")

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t)
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(5*time.Minute), deadline)
		})
	})

	t.Run("custom overrides env", func(t *testing.T) {
		t.Setenv("TEMPORAL_TEST_TIMEOUT", "10s")

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx := For(t, WithTimeout(time.Second))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(time.Second), deadline)
		})
	})
}

// recordingTB records failures instead of failing a real test.
//
// NOTE: unless goTestDeadline is set, its Deadline reports none, so it stands
// in for a testing.TB without a `go test -timeout` deadline.
type recordingTB struct {
	testing.TB

	ctx       context.Context
	cancelCtx context.CancelFunc
	// goTestDeadline is returned by Deadline, which only exists when it is set.
	goTestDeadline time.Time

	mu       sync.Mutex
	cleanups []func()
	fatals   []string
	errors   []string
}

func newRecordingTB() *recordingTB {
	// Like testing.T, hand out a dedicated context that is canceled once the
	// "test" is over - not context.Background().
	ctx, cancel := context.WithCancel(context.Background())
	return &recordingTB{ctx: ctx, cancelCtx: cancel}
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Name() string {
	return "recordingTB"
}

func (r *recordingTB) Deadline() (time.Time, bool) {
	return r.goTestDeadline, !r.goTestDeadline.IsZero()
}

func (r *recordingTB) Context() context.Context {
	return r.ctx
}

func (r *recordingTB) Cleanup(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanups = append(r.cleanups, fn)
}

func (r *recordingTB) Fatal(args ...any) {
	r.recordFatal(fmt.Sprint(args...))
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.recordFatal(fmt.Sprintf(format, args...))
}

func (r *recordingTB) Error(args ...any) {
	r.recordError(fmt.Sprint(args...))
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.recordError(fmt.Sprintf(format, args...))
}

func (r *recordingTB) recordFatal(msg string) {
	r.mu.Lock()
	r.fatals = append(r.fatals, msg)
	r.mu.Unlock()
	runtime.Goexit()
}

func (r *recordingTB) recordError(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, msg)
}

func (r *recordingTB) run(fn func()) {
	done := make(chan struct{})
	go func() {
		defer func() {
			r.runCleanups()
			close(done)
		}()
		fn()
	}()
	<-done
}

func (r *recordingTB) runCleanups() {
	r.mu.Lock()
	cleanups := r.cleanups
	r.cleanups = nil
	r.mu.Unlock()

	for _, cleanup := range cleanups {
		cleanup()
	}
	r.cancelCtx()
}

func (r *recordingTB) fatal() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.fatals) == 0 {
		return ""
	}
	return r.fatals[len(r.fatals)-1]
}

func (r *recordingTB) error() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.errors) == 0 {
		return ""
	}
	return r.errors[len(r.errors)-1]
}
