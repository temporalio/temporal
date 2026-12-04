package await_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testcontext"
)

type requireSuite struct {
	parallelsuite.Suite[*requireSuite]
}

func TestRequire(t *testing.T) {
	parallelsuite.Run(t, &requireSuite{})
}

func (s *requireSuite) TestMessagefOnTimeout() {
	workflowID := bytes.NewBufferString("wf-123")
	message := await.Messagef("workflow %s not ready", workflowID)
	workflowID.Reset()

	for name, opts := range map[string][]await.Option{
		"fixed":   {message, await.Timeout(7 * time.Millisecond), await.PollFixed(2 * time.Millisecond)},
		"backoff": {await.PollBackoff(2 * time.Millisecond), await.Messagef("overridden"), await.Timeout(7 * time.Millisecond), message},
	} {
		s.Run(name, func(s *requireSuite) {
			s.Synctest(func(s *requireSuite) {
				tb := newRecordingTB()
				tb.run(func() {
					await.Require(s.Context(), tb, func(t *await.T) {
						t.Error("not ready")
					}, opts...)
				})
				s.Contains(tb.fatals(), "workflow wf-123 not ready (not satisfied after 7ms)")
				s.NotContains(tb.fatals(), "overridden")
			})
		})
	}
}

func TestRequire_ImmediateSuccess(t *testing.T) {
	t.Parallel()

	attempts := 0

	await.Require(t.Context(), t, func(t *await.T) {
		attempts++
	}, await.Timeout(time.Second))

	require.Equal(t, 1, attempts, "condition should be called exactly once")
}

func TestRequire_RetriesUntilAttemptPasses(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		fail  func(*await.T, int32)
		stops bool
	}{
		{
			name: "Errorf",
			fail: func(t *await.T, attempt int32) {
				t.Errorf("not ready: %d", attempt)
			},
		},
		{
			name:  "FailNow",
			stops: true,
			fail: func(t *await.T, _ int32) {
				t.FailNow()
			},
		},
		{
			name:  "Fatal",
			stops: true,
			fail: func(t *await.T, _ int32) {
				t.Fatal("not ready")
			},
		},
		{
			name:  "Fatalf",
			stops: true,
			fail: func(t *await.T, attempt int32) {
				t.Fatalf("not ready: %d", attempt)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var attempts atomic.Int32
			var continuedAfterFailure atomic.Bool
			await.Require(t.Context(), t, func(t *await.T) {
				attempt := attempts.Add(1)
				if attempt < 3 {
					tc.fail(t, attempt)
					continuedAfterFailure.Store(true)
				}
			}, await.Timeout(time.Second))

			require.Equal(t, int32(3), attempts.Load())
			require.Equal(t, !tc.stops, continuedAfterFailure.Load())
		})
	}
}

func TestRequire_PropagatesParentContextValues(t *testing.T) {
	t.Parallel()

	type contextKey struct{}
	ctx := context.WithValue(t.Context(), contextKey{}, "value")

	var got any
	await.Require(ctx, t, func(t *await.T) {
		got = t.Context().Value(contextKey{})
	}, await.Timeout(time.Second))

	require.Equal(t, "value", got)
}

func TestRequire_SetsTimeoutContextDeadline(t *testing.T) {
	t.Parallel()

	longCtx := testcontext.For(t)
	longDeadline, ok := longCtx.Deadline()
	require.True(t, ok)

	shortTimeout := 1 * time.Second

	var shortCtx context.Context
	await.Require(longCtx, t, func(t *await.T) {
		shortCtx = t.Context()
	}, await.Timeout(shortTimeout))

	require.NotNil(t, shortCtx)
	require.NotSame(t, longCtx, shortCtx)

	shortDeadline, ok := shortCtx.Deadline()
	require.True(t, ok)
	require.True(t, shortDeadline.Before(longDeadline))
	require.LessOrEqual(t, time.Until(shortDeadline), shortTimeout)
	require.Greater(t, time.Until(shortDeadline), shortTimeout-200*time.Millisecond)
}

func TestRequire_PollIntervalStartsAfterAttemptFinishes(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	var attemptStarts []time.Time
	var attemptEnds []time.Time
	attemptDuration := 60 * time.Millisecond
	pollInterval := 100 * time.Millisecond

	await.Require(t.Context(), t, func(t *await.T) {
		attemptStarts = append(attemptStarts, time.Now())
		defer func() { attemptEnds = append(attemptEnds, time.Now()) }()

		time.Sleep(attemptDuration) //nolint:forbidigo // simulate attempt work to distinguish poll-after-start vs poll-after-end

		if attempts.Add(1) < 3 {
			t.Error("not ready")
		}
	}, await.Timeout(time.Second), await.PollBackoff(pollInterval))

	require.Equal(t, int32(3), attempts.Load())
	require.Len(t, attemptStarts, 3)
	require.Len(t, attemptEnds, 3)
	for i := 1; i < len(attemptStarts); i++ {
		gap := attemptStarts[i].Sub(attemptEnds[i-1])
		require.GreaterOrEqual(t, gap, pollInterval,
			"poll interval should run after attempt finishes (gap=%v < %v)", gap, pollInterval)
	}
}

func TestRequire_FailureScenarios(t *testing.T) {
	t.Run("reports timeout", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				t.Error("not ready")
			}, await.Timeout(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
	})

	t.Run("cancels attempt context on timeout", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				<-t.Context().Done()
				if t.Context().Err() != context.DeadlineExceeded {
					t.Errorf("context error = %v", t.Context().Err())
				}
			}, await.Timeout(2*time.Second), await.PollBackoff(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
	})

	t.Run("retries after attempt timeout until await timeout", func(t *testing.T) {
		attemptTimeout := 50 * time.Millisecond
		pollInterval := 100 * time.Millisecond
		t.Setenv("AWAIT_ATTEMPT_TIMEOUT", attemptTimeout.String())

		ctx := testcontext.For(t)
		var attempts atomic.Int32
		var firstAttemptRemaining time.Duration

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				if attempts.Add(1) == 1 {
					deadline, _ := t.Context().Deadline()
					firstAttemptRemaining = time.Until(deadline)
				}
				<-t.Context().Done()
			}, await.Timeout(attemptTimeout+2*pollInterval), await.PollBackoff(pollInterval))
		})

		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
		require.Positive(t, firstAttemptRemaining)
		require.LessOrEqual(t, firstAttemptRemaining, attemptTimeout)
		require.Greater(t, attempts.Load(), int32(1))
	})

	t.Run("does not poll again after attempt consumes timeout", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		var attempts atomic.Int32

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				attempts.Add(1)
				<-t.Context().Done() // block until timeout
			}, await.Timeout(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
		require.Equal(t, int32(1), attempts.Load())
	})

	t.Run("caps attempt context with parent deadline", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(testcontext.For(t), time.Second)
		defer cancel()

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				deadline, ok := t.Context().Deadline()
				if !ok {
					t.Error("missing deadline")
				}
				if time.Until(deadline) > time.Second {
					t.Errorf("deadline = %v", deadline)
				}
				<-t.Context().Done()
				if t.Context().Err() != context.DeadlineExceeded {
					t.Errorf("context error = %v", t.Context().Err())
				}
			}, await.Timeout(2*time.Second), await.PollBackoff(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
	})

	t.Run("parent context cancellation stops polling", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(testcontext.For(t))
		defer cancel()
		var attempts atomic.Int32

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				attempts.Add(1)
				t.Error("not ready")
				cancel()
			}, await.Timeout(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "context canceled before condition was satisfied")

		require.Equal(t, int32(1), attempts.Load(), "expected cancellation to stop polling")
	})

	t.Run("reports all attempt errors on timeout", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		var attempts atomic.Int32
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				if attempts.Add(1) == 1 {
					t.Error("first attempt error")
					return
				}
				<-t.Context().Done()
				t.Error("last attempt error")
			}, await.Timeout(time.Second))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")
		require.Equal(t, "attempt errors:\n\n  --- attempt 1 ---\n    first attempt error\n\n  --- attempt 2 ---\n    last attempt error", tb.errors())
		require.Equal(t, int32(2), attempts.Load())
	})

	t.Run("truncates middle attempts when many fail", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		var attempts atomic.Int32
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				n := attempts.Add(1)
				t.Errorf("attempt %d failed", n)
			}, await.Timeout(400*time.Millisecond), await.PollFixed(50*time.Millisecond))
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "not satisfied after")

		n := attempts.Load()
		require.Greater(t, n, int32(4), "need >4 attempts to exercise truncation")

		errs := tb.errors()
		require.Contains(t, errs, "attempt errors:\n\n  --- attempt 1 ---\n    attempt 1 failed\n")
		require.Contains(t, errs, fmt.Sprintf("... %d attempts omitted ...", n-4))
		// Last three attempts present in order.
		for i := n - 2; i <= n; i++ {
			require.Contains(t, errs, fmt.Sprintf("--- attempt %d ---\n    attempt %d failed", i, i))
		}
	})

	t.Run("Requiref includes message on timeout", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		tb := newRecordingTB()
		tb.run(func() {
			await.Requiref(ctx, tb, func(t *await.T) {
				t.Error("not ready")
			}, time.Second, 100*time.Millisecond, "workflow %s not ready", "wf-123")
		})
		require.True(t, tb.Failed())
		require.Contains(t, tb.fatals(), "workflow wf-123 not ready")
	})

	t.Run("panic propagates", func(t *testing.T) {
		t.Parallel()

		require.PanicsWithValue(t, "unexpected nil pointer", func() {
			await.Require(t.Context(), t, func(_ *await.T) {
				panic("unexpected nil pointer")
			}, await.Timeout(time.Second))
		})
	})

	t.Run("reports real TB misuse", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name   string
			misuse func(*recordingTB)
		}{
			{"Fatal stops real TB", func(tb *recordingTB) { tb.Fatal("wrong t used") }},
			{"Errorf marks real TB failed", func(tb *recordingTB) { tb.Errorf("assert-style misuse") }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				ctx := testcontext.For(t)
				tb := newRecordingTB()
				tb.run(func() {
					await.Require(ctx, tb, func(_ *await.T) {
						tc.misuse(tb)
					}, await.Timeout(time.Second))
				})
				require.True(t, tb.Failed())
				require.Contains(t, tb.fatals(), "use the *await.T")
			})
		}
	})

	t.Run("does not poll after prior failure", func(t *testing.T) {
		t.Parallel()

		ctx := testcontext.For(t)
		conditionCalled := false
		tb := newRecordingTB()
		tb.run(func() {
			tb.Errorf("previous failure")
			await.Require(ctx, tb, func(_ *await.T) {
				conditionCalled = true
			}, await.Timeout(time.Second))
		})
		require.True(t, tb.Failed())
		require.Empty(t, tb.fatals())
		require.False(t, conditionCalled, "condition should not run when test already failed")
	})
}

func TestRequire_RetriesAfterSoftCancellation(t *testing.T) {
	// not using T.Parallel() so it can use t.Setenv to override the deadlock timeouts
	t.Setenv("AWAIT_SOFT_DEADLOCK_TIMEOUT", "1ms")

	synctest.Test(t, func(t *testing.T) {
		tb := newRecordingTB()
		attempts := 0

		tb.run(func() {
			// Await timeout is long so parent-cancel doesn't beat the soft timer.
			await.Require(t.Context(), tb, func(t *await.T) {
				attempts++
				if attempts == 1 {
					<-t.Context().Done() // exits as soon as soft cancel fires
				}
			}, await.Timeout(5*time.Millisecond), await.PollFixed(time.Millisecond))
		})

		require.Equal(t, 2, attempts)
		require.False(t, tb.Failed())
		require.Contains(t, tb.logs(), "soft deadlock")
	})
}

func TestRequire_DeadlockDetected(t *testing.T) {
	// not using T.Parallel() so it can use t.Setenv to override the deadlock timeouts.
	// Await timeout is long enough that the soft timer fires before parent cancellation,
	// so the path is: soft fires → log + cancel → condition still running → hard fires.
	t.Setenv("AWAIT_SOFT_DEADLOCK_TIMEOUT", "50ms")
	t.Setenv("AWAIT_HARD_DEADLOCK_TIMEOUT", "100ms")

	const awaitTimeout = 10 * time.Second

	ctx := testcontext.For(t)
	tb := newRecordingTB()
	start := time.Now()
	tb.run(func() {
		await.Require(ctx, tb, func(*await.T) {
			select {} // ignores t.Context()
		}, await.Timeout(awaitTimeout), await.PollFixed(50*time.Millisecond))
	})
	elapsed := time.Since(start)
	require.True(t, tb.Failed())
	require.Contains(t, tb.logs(), "soft deadlock")
	require.Contains(t, tb.fatals(), "still running")
	require.Contains(t, tb.fatals(), "does it honor t.Context()")
	require.Less(t, elapsed, awaitTimeout,
		"should fail at hard deadlock, not wait the full await timeout (elapsed=%v)", elapsed)
}

func TestRequire_WaitsForInFlightAttemptOnTimeout(t *testing.T) {
	t.Parallel()

	var finished atomic.Bool
	ctx := testcontext.For(t)
	tb := newRecordingTB()
	tb.run(func() {
		await.Require(ctx, tb, func(t *await.T) {
			<-t.Context().Done()
			finished.Store(true)
		}, await.Timeout(time.Second), await.PollBackoff(time.Second))
	})
	require.True(t, tb.Failed())
	require.Contains(t, tb.fatals(), "not satisfied after")
	require.True(t, finished.Load(), "Require returned before the running attempt exited")
}

// recordingTB is a minimal testing.TB implementation for testing failure scenarios.
type recordingTB struct {
	testing.TB    // embed for interface satisfaction
	mu            sync.Mutex
	failed        atomic.Bool
	errorMessages []string
	fatalMessages []string
	logMessages   []string
	cleanups      []func()
}

func newRecordingTB() *recordingTB {
	return &recordingTB{}
}

func (r *recordingTB) Helper()      {}
func (r *recordingTB) Failed() bool { return r.failed.Load() }
func (r *recordingTB) Name() string { return "recordingTB" }
func (r *recordingTB) Logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logMessages = append(r.logMessages, fmt.Sprintf(format, args...))
}
func (r *recordingTB) Context() context.Context {
	return context.Background()
}

func (r *recordingTB) Cleanup(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanups = append(r.cleanups, fn)
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed.Store(true)
	r.errorMessages = append(r.errorMessages, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.mu.Lock()
	r.failed.Store(true)
	r.fatalMessages = append(r.fatalMessages, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	runtime.Goexit()
}

func (r *recordingTB) Fatal(args ...any) {
	r.mu.Lock()
	r.failed.Store(true)
	r.fatalMessages = append(r.fatalMessages, strings.TrimSuffix(fmt.Sprintln(args...), "\n"))
	r.mu.Unlock()
	runtime.Goexit()
}

func (r *recordingTB) FailNow() {
	r.failed.Store(true)
	runtime.Goexit()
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

	for _, cleanup := range slices.Backward(cleanups) {
		cleanup()
	}
}

func (r *recordingTB) fatals() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.fatalMessages, "\n")
}

func (r *recordingTB) errors() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.errorMessages, "\n")
}

func (r *recordingTB) logs() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.logMessages, "\n")
}

func TestRequire_RejectsInvalidEnv(t *testing.T) { //nolint:parallelsuitelint // t.Setenv forbids parallel tests
	for _, name := range []string{"AWAIT_ATTEMPT_TIMEOUT", "AWAIT_TIMEOUT", "AWAIT_POLL_INTERVAL", "AWAIT_MAX_POLL_INTERVAL", "AWAIT_SOFT_DEADLOCK_TIMEOUT", "AWAIT_HARD_DEADLOCK_TIMEOUT"} {
		for _, value := range []string{"nope", "50", "0s", "-1s"} {
			t.Run(name+"="+value, func(t *testing.T) {
				t.Setenv(name, value)

				called := false
				tb := newRecordingTB()
				tb.run(func() {
					await.RequireTruef(tb, func() bool { called = true; return true }, time.Second, time.Millisecond, "waiting")
				})

				require.True(t, tb.Failed())
				require.Contains(t, tb.fatals(), "invalid "+name)
				require.False(t, called)
			})
		}
	}
}
