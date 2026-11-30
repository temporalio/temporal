package await_test

import (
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
	"go.temporal.io/testx/testcontext"
)

func (s *awaitSuite) TestRequire_ImmediateSuccess() {
	attempts := 0

	await.Require(s.T().Context(), s.T(), func(t *await.T) {
		attempts++
	}, time.Second, 100*time.Millisecond)

	s.Equal(1, attempts, "condition should be called exactly once")
}

func (s *awaitSuite) TestRequire_RetriesUntilAttemptPasses() {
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
		s.Run(tc.name, func(s *awaitSuite) {
			var attempts atomic.Int32
			var continuedAfterFailure atomic.Bool
			await.Require(s.T().Context(), s.T(), func(t *await.T) {
				attempt := attempts.Add(1)
				if attempt < 3 {
					tc.fail(t, attempt)
					continuedAfterFailure.Store(true)
				}
			}, time.Second, 100*time.Millisecond)

			s.Equal(int32(3), attempts.Load())
			s.Equal(!tc.stops, continuedAfterFailure.Load())
		})
	}
}

func (s *awaitSuite) TestRequire_PropagatesParentContextValues() {
	type contextKey struct{}
	ctx := context.WithValue(s.T().Context(), contextKey{}, "value")

	var got any
	await.Require(ctx, s.T(), func(t *await.T) {
		got = t.Context().Value(contextKey{})
	}, time.Second, 100*time.Millisecond)

	s.Equal("value", got)
}

func (s *awaitSuite) TestRequire_SetsTimeoutContextDeadline() {
	longCtx := testcontext.For(s.T())
	longDeadline, ok := longCtx.Deadline()
	s.True(ok)

	shortTimeout := 1 * time.Second

	var shortCtx context.Context
	await.Require(longCtx, s.T(), func(t *await.T) {
		shortCtx = t.Context()
	}, shortTimeout, 100*time.Millisecond)

	s.NotNil(shortCtx)
	s.NotSame(longCtx, shortCtx)

	shortDeadline, ok := shortCtx.Deadline()
	s.True(ok)
	s.True(shortDeadline.Before(longDeadline))
	s.LessOrEqual(time.Until(shortDeadline), shortTimeout)
	s.Greater(time.Until(shortDeadline), shortTimeout-200*time.Millisecond)
}

func (s *awaitSuite) TestRequire_PollIntervalStartsAfterAttemptFinishes() {
	var attempts atomic.Int32
	var attemptStarts []time.Time
	var attemptEnds []time.Time
	attemptDuration := 60 * time.Millisecond
	pollInterval := 100 * time.Millisecond

	await.Require(s.T().Context(), s.T(), func(t *await.T) {
		attemptStarts = append(attemptStarts, time.Now())
		defer func() { attemptEnds = append(attemptEnds, time.Now()) }()

		time.Sleep(attemptDuration) //nolint:forbidigo // simulate attempt work to distinguish poll-after-start vs poll-after-end

		if attempts.Add(1) < 3 {
			t.Error("not ready")
		}
	}, time.Second, pollInterval)

	s.Equal(int32(3), attempts.Load())
	s.Len(attemptStarts, 3)
	s.Len(attemptEnds, 3)
	for i := 1; i < len(attemptStarts); i++ {
		gap := attemptStarts[i].Sub(attemptEnds[i-1])
		s.GreaterOrEqual(gap, pollInterval,
			"poll interval should run after attempt finishes (gap=%v < %v)", gap, pollInterval)
	}
}

func (s *awaitSuite) TestRequire_FailureScenarios() {
	s.Run("reports timeout", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				t.Error("not ready")
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
	})

	s.Run("cancels attempt context on timeout", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				<-t.Context().Done()
				if t.Context().Err() != context.DeadlineExceeded {
					t.Errorf("context error = %v", t.Context().Err())
				}
			}, 2*time.Second, time.Second)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
	})

	s.Run("does not poll again after attempt consumes timeout", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		var attempts atomic.Int32

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				attempts.Add(1)
				<-t.Context().Done() // block until timeout
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
		s.Equal(int32(1), attempts.Load())
	})

	s.Run("caps attempt context with parent deadline", func(s *awaitSuite) {
		ctx, cancel := context.WithTimeout(testcontext.For(s.T()), time.Second)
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
			}, 2*time.Second, time.Second)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
	})

	s.Run("parent context cancellation stops polling", func(s *awaitSuite) {
		ctx, cancel := context.WithCancel(testcontext.For(s.T()))
		defer cancel()
		var attempts atomic.Int32

		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				attempts.Add(1)
				t.Error("not ready")
				cancel()
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "context canceled before condition was satisfied")

		s.Equal(int32(1), attempts.Load(), "expected cancellation to stop polling")
	})

	s.Run("reports all attempt errors on timeout", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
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
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
		s.Equal("attempt errors:\n\n  --- attempt 1 ---\n    first attempt error\n\n  --- attempt 2 ---\n    last attempt error", tb.errors())
		s.Equal(int32(2), attempts.Load())
	})

	s.Run("truncates middle attempts when many fail", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		var attempts atomic.Int32
		tb := newRecordingTB()
		tb.run(func() {
			await.Require(ctx, tb, func(t *await.T) {
				n := attempts.Add(1)
				t.Errorf("attempt %d failed", n)
			}, 400*time.Millisecond, 50*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")

		n := attempts.Load()
		s.Greater(n, int32(4), "need >4 attempts to exercise truncation")

		errs := tb.errors()
		s.Contains(errs, "attempt errors:\n\n  --- attempt 1 ---\n    attempt 1 failed\n")
		s.Contains(errs, fmt.Sprintf("... %d attempts omitted ...", n-4))
		// Last three attempts present in order.
		for i := n - 2; i <= n; i++ {
			s.Contains(errs, fmt.Sprintf("--- attempt %d ---\n    attempt %d failed", i, i))
		}
	})

	s.Run("Requiref includes message on timeout", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		tb := newRecordingTB()
		tb.run(func() {
			await.Requiref(ctx, tb, func(t *await.T) {
				t.Error("not ready")
			}, time.Second, 100*time.Millisecond, "workflow %s not ready", "wf-123")
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "workflow wf-123 not ready")
	})

	s.Run("panic propagates", func(s *awaitSuite) {
		s.PanicsWithValue("unexpected nil pointer", func() {
			await.Require(s.T().Context(), s.T(), func(_ *await.T) {
				panic("unexpected nil pointer")
			}, time.Second, 100*time.Millisecond)
		})
	})

	s.Run("reports real TB misuse", func(s *awaitSuite) {
		for _, tc := range []struct {
			name   string
			misuse func(*recordingTB)
		}{
			{"Fatal stops real TB", func(tb *recordingTB) { tb.Fatal("wrong t used") }},
			{"Errorf marks real TB failed", func(tb *recordingTB) { tb.Errorf("assert-style misuse") }},
		} {
			s.Run(tc.name, func(s *awaitSuite) {
				ctx := testcontext.For(s.T())
				tb := newRecordingTB()
				tb.run(func() {
					await.Require(ctx, tb, func(_ *await.T) {
						tc.misuse(tb)
					}, time.Second, 100*time.Millisecond)
				})
				s.True(tb.Failed())
				s.Contains(tb.fatals(), "use the *await.T")
			})
		}
	})

	s.Run("does not poll after prior failure", func(s *awaitSuite) {
		ctx := testcontext.For(s.T())
		conditionCalled := false
		tb := newRecordingTB()
		tb.run(func() {
			tb.Errorf("previous failure")
			await.Require(ctx, tb, func(_ *await.T) {
				conditionCalled = true
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Empty(tb.fatals())
		s.False(conditionCalled, "condition should not run when test already failed")
	})
}

// Not using T.Parallel() so it can use t.Setenv to override the attempt timeout.
func TestRequire_RetriesAfterAttemptTimeout(t *testing.T) {
	attemptTimeout := 50 * time.Millisecond
	pollInterval := 100 * time.Millisecond
	t.Setenv("TEMPORAL_AWAIT_ATTEMPT_TIMEOUT", attemptTimeout.String())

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
		}, attemptTimeout+2*pollInterval, pollInterval)
	})

	require.True(t, tb.Failed())
	require.Contains(t, tb.fatals(), "not satisfied after")
	require.Positive(t, firstAttemptRemaining)
	require.LessOrEqual(t, firstAttemptRemaining, attemptTimeout)
	require.Greater(t, attempts.Load(), int32(1))
}

func TestRequire_RetriesAfterSoftCancellation(t *testing.T) {
	// not using T.Parallel() so it can use t.Setenv to override the deadlock timeouts
	t.Setenv("TEMPORAL_AWAIT_SOFT_DEADLOCK_TIMEOUT", "1ms")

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
			}, 5*time.Millisecond, time.Millisecond)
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
	t.Setenv("TEMPORAL_AWAIT_SOFT_DEADLOCK_TIMEOUT", "50ms")
	t.Setenv("TEMPORAL_AWAIT_HARD_DEADLOCK_TIMEOUT", "100ms")

	const awaitTimeout = 10 * time.Second

	ctx := testcontext.For(t)
	tb := newRecordingTB()
	start := time.Now()
	tb.run(func() {
		await.Require(ctx, tb, func(*await.T) {
			select {} // ignores t.Context()
		}, awaitTimeout, 50*time.Millisecond)
	})
	elapsed := time.Since(start)
	require.True(t, tb.Failed())
	require.Contains(t, tb.logs(), "soft deadlock")
	require.Contains(t, tb.fatals(), "still running")
	require.Contains(t, tb.fatals(), "does it honor t.Context()")
	require.Less(t, elapsed, awaitTimeout,
		"should fail at hard deadlock, not wait the full await timeout (elapsed=%v)", elapsed)
}

func (s *awaitSuite) TestRequire_WaitsForInFlightAttemptOnTimeout() {
	var finished atomic.Bool
	ctx := testcontext.For(s.T())
	tb := newRecordingTB()
	tb.run(func() {
		await.Require(ctx, tb, func(t *await.T) {
			<-t.Context().Done()
			finished.Store(true)
		}, time.Second, time.Second)
	})
	s.True(tb.Failed())
	s.Contains(tb.fatals(), "not satisfied after")
	s.True(finished.Load(), "Require returned before the running attempt exited")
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
