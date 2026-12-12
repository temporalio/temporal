package nursery_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/internal/nurseryjoin"
	"go.temporal.io/testx/nursery"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testcontext"
)

type GoroutineSuite struct {
	parallelsuite.Suite[*GoroutineSuite]
}

func TestGoroutineSuite(t *testing.T) {
	parallelsuite.Run(t, &GoroutineSuite{})
}

func (s *GoroutineSuite) TestContextUsesTestContext() {
	type key struct{}

	tb := s.T()
	testcontext.AttachDecorator(tb, key{}, func(ctx context.Context) context.Context {
		return context.WithValue(ctx, key{}, "decorated")
	})

	nursery.Go(tb, func(t *nursery.T) {
		ctx := t.Context()
		require.Equal(t, "decorated", ctx.Value(key{}))
		require.Equal(t, tb.Name(), testcontext.Name(ctx))
	})

	ctx := nursery.Context(tb)
	s.Equal("decorated", ctx.Value(key{}))
	deadline, ok := ctx.Deadline()
	s.True(ok)
	wantDeadline, _ := testcontext.For(tb).Deadline()
	s.Equal(wantDeadline, deadline)
	nurseryjoin.Join(tb)
}

func (s *GoroutineSuite) TestContextPicksUpLateDecorator() {
	s.Synctest(func(s *GoroutineSuite) {
		type key struct{}

		tb := s.T()
		before := nursery.Context(tb)
		attached := make(chan struct{})
		nursery.Go(tb, func(t *nursery.T) {
			before := t.Context()
			<-attached
			require.Nil(t, before.Value(key{}))
			require.Equal(t, "decorated", t.Context().Value(key{}))
		})
		synctest.Wait()

		testcontext.AttachDecorator(tb, key{}, func(ctx context.Context) context.Context {
			return context.WithValue(ctx, key{}, "decorated")
		})
		close(attached)

		s.Nil(before.Value(key{}))
		s.Equal("decorated", nursery.Context(tb).Value(key{}))
		nurseryjoin.Join(tb)
	})
}

func (s *GoroutineSuite) TestContextIsReused() {
	s.Synctest(func(s *GoroutineSuite) {
		type key struct{}

		tb := newRecordingTB(s.T())
		first := nursery.Context(tb)
		s.Same(first, nursery.Context(tb), "calls in a loop must not add contexts")

		testcontext.AttachDecorator(tb, key{}, func(ctx context.Context) context.Context {
			return context.WithValue(ctx, key{}, "decorated")
		})
		later := nursery.Context(tb)
		s.NotSame(first, later)
		s.Same(later, nursery.Context(tb))

		nursery.Go(tb, func(t *nursery.T) {
			failNow(t)
		})
		nurseryjoin.Join(tb)
		synctest.Wait()
		s.ErrorIs(first.Err(), context.Canceled)
		s.ErrorIs(later.Err(), context.Canceled)
	})
}

func (s *GoroutineSuite) TestGoLeavesTestContextUnconfigured() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := s.T()
		nursery.Go(tb, func(*nursery.T) {})
		deadline := time.Now().Add(time.Minute)
		testcontext.For(tb, testcontext.WithTimeout(time.Minute))
		got, ok := nursery.Context(tb).Deadline()
		s.True(ok)
		s.Equal(deadline, got)
	})
}

func (s *GoroutineSuite) TestErrorfIsNonFatal() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())

		continued := make(chan bool, 1)
		release := make(chan struct{}, 1)
		defer close(release)
		nursery.Go(tb, func(t *nursery.T) {
			t.Errorf("got %d", 42)
			continued <- t.Failed() && t.Context().Err() == nil
			<-release
		})
		s.True(<-continued)
		s.Equal([]string{"got 42"}, tb.errors())
		release <- struct{}{}
		nurseryjoin.Join(tb)
	})
}

func (s *GoroutineSuite) TestFailNowFailsTheTestWithoutAPrecedingErrorf() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		ctx := nursery.Context(tb)
		continued := false
		nursery.Go(tb, func(t *nursery.T) {
			failNow(t)
			continued = true
		})

		nurseryjoin.Join(tb)
		s.True(tb.Failed())
		s.Empty(tb.errors())
		s.False(continued)
		<-ctx.Done()
		s.ErrorIs(ctx.Err(), context.Canceled)
	})
}

func (s *GoroutineSuite) TestGoSkipReportsTheCallerOfTheWrapper() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		release := make(chan struct{})
		defer close(release)

		_, file, line, _ := runtime.Caller(0)
		startWorker(tb, func(*nursery.T) { <-release })
		tb.finish()
		synctest.Wait()
		s.Equal([]string{fmt.Sprintf("nursery: goroutine started at %s:%d did not finish within 10s", file, line+1)}, tb.errors())
	})
}

func failNow(t *nursery.T) { t.FailNow() }

func startWorker(tb testing.TB, fn func(*nursery.T)) {
	nursery.GoSkip(tb, 1, fn)
}

func (s *GoroutineSuite) TestRequireCancelsContextAndExitsOnlyTheWorker() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		ctx := nursery.Context(tb)
		woke := make(chan error, 1)
		nursery.Go(tb, func(t *nursery.T) {
			ctx := t.Context()
			<-ctx.Done()
			woke <- ctx.Err()
		})
		synctest.Wait()
		continued := false
		nursery.Go(tb, func(t *nursery.T) {
			require.Equal(t, "want", "got")
			continued = true
		})

		<-ctx.Done()
		nurseryjoin.Join(tb)
		s.ErrorIs(ctx.Err(), context.Canceled)
		s.False(continued)
		select {
		case err := <-woke:
			s.ErrorIs(err, context.Canceled)
		default:
			s.FailNow("the sibling did not finish")
		}
		s.Len(tb.errors(), 1)
		s.Contains(tb.errors()[0], "Not equal")
	})
}

func (s *GoroutineSuite) TestPanicReportsStackAndCancelsContext() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		nursery.Go(tb, func(t *nursery.T) {
			panic("worker panic") //nolint:forbidigo // Exercise panic recovery in nursery.
		})

		nurseryjoin.Join(tb)
		ctx := nursery.Context(tb)
		<-ctx.Done()
		s.ErrorIs(ctx.Err(), context.Canceled)
		messages := tb.errors()
		s.Len(messages, 1)
		s.Contains(messages[0], "worker panic")
		s.Contains(messages[0], "nursery_test.go")
		s.Contains(messages[0], "TestPanicReportsStackAndCancelsContext")
	})
}

func (s *GoroutineSuite) TestJoinCanRunAgain() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		finished := false
		nursery.Go(tb, func(t *nursery.T) {
			<-time.After(time.Second)
			finished = true
		})

		nurseryjoin.Join(tb)
		s.True(finished)
		nurseryjoin.Join(tb)
		finished = false
		nursery.Go(tb, func(*nursery.T) { finished = true })
		nurseryjoin.Join(tb)
		s.True(finished)
		tb.finish()
		s.Empty(tb.errors())
	})
}

func (s *GoroutineSuite) TestJoinTimeoutAndLateError() {
	for _, join := range []string{"Join", "Cleanup"} {
		s.Run(join, func(s *GoroutineSuite) {
			s.Synctest(func(s *GoroutineSuite) {
				tb := newRecordingTB(s.T())
				release, finished := make(chan struct{}, 1), make(chan struct{})
				defer close(release)

				_, file, line, _ := runtime.Caller(0)
				nursery.Go(tb, func(t *nursery.T) {
					defer close(finished)
					<-release
					t.Errorf("late error %d", 1)
				})

				start := time.Now()
				if join == "Join" {
					nurseryjoin.Join(tb)
					nurseryjoin.Join(tb)
				}
				tb.finish()
				s.Equal(10*time.Second, time.Since(start))
				synctest.Wait()
				s.Equal([]string{fmt.Sprintf("nursery: goroutine started at %s:%d did not finish within 10s", file, line+1)}, tb.errors())

				release <- struct{}{}
				<-finished
				s.Len(tb.errors(), 1)
			})
		})
	}
}

func (s *GoroutineSuite) TestCleanupCancelsAndJoins() {
	s.Synctest(func(s *GoroutineSuite) {
		tb := newRecordingTB(s.T())
		ready := make(chan context.Context, 1)
		finished := false
		nursery.Go(tb, func(t *nursery.T) {
			ctx := t.Context()
			ready <- ctx
			<-ctx.Done()
			finished = true
		})

		ctx := <-ready
		s.NoError(ctx.Err())
		tb.finish()
		s.ErrorIs(ctx.Err(), context.Canceled)
		s.True(finished)
		s.Empty(tb.errors())
	})
}

func (s *GoroutineSuite) TestSubtestsHaveSeparateState() {
	type key struct{}

	testcontext.AttachDecorator(s.T(), key{}, func(ctx context.Context) context.Context {
		return context.WithValue(ctx, key{}, "parent")
	})
	parent := nursery.Context(s.T())
	s.Run("child", func(s *GoroutineSuite) {
		ctx := nursery.Context(s.T())
		s.Equal("parent", parent.Value(key{}))
		s.Nil(ctx.Value(key{}))
		s.Equal(s.T().Name(), testcontext.Name(ctx))
	})
}

func (s *GoroutineSuite) TestGoPanicsAfterTestFinished() {
	tb := newRecordingTB(s.T())
	nursery.Context(tb)
	tb.finish()

	s.PanicsWithValue("nursery: Go called after the test finished", func() {
		nursery.Go(tb, func(*nursery.T) {})
	})
}

type recordingTB struct {
	testing.TB
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	messages   []string
	cleanups   []func()
	failed     bool
	finished   bool
	finishOnce sync.Once
}

func newRecordingTB(tb testing.TB) *recordingTB {
	ctx, cancel := context.WithCancel(tb.Context())
	r := &recordingTB{TB: tb, ctx: ctx, cancel: cancel}
	tb.Cleanup(r.finish)
	return r
}

func (r *recordingTB) Context() context.Context { return r.ctx }
func (r *recordingTB) Helper()                  {}

func (r *recordingTB) Cleanup(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanups = append(r.cleanups, fn)
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		panic("Errorf called after cleanup") //nolint:forbidigo // Match the real test handle after cleanup.
	}
	r.failed = true
	r.messages = append(r.messages, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fail() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed = true
}

func (r *recordingTB) FailNow() {
	panic("underlying FailNow called") //nolint:forbidigo // Detect calls to the unsafe assertion target.
}

func (r *recordingTB) Failed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed
}

func (r *recordingTB) errors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.messages...)
}

func (r *recordingTB) finish() {
	r.finishOnce.Do(func() {
		r.cancel()
		for _, cleanup := range slices.Backward(r.cleanups) {
			cleanup()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.finished = true
	})
}
