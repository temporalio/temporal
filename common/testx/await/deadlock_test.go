package await_test

import (
	"testing"
	"time"

	"go.temporal.io/testx/await"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testcontext"
)

// deadlockSuite is sequential because its methods use t.Setenv to override the deadlock timeouts.
type deadlockSuite struct {
	parallelsuite.Suite[*deadlockSuite]
}

func TestDeadlock(t *testing.T) {
	parallelsuite.Run(t, &deadlockSuite{})
}

func (s *deadlockSuite) TestRequireRetriesAfterSoftCancellation(parallelsuite.Sequential) {
	s.T().Setenv("TEMPORAL_AWAIT_SOFT_DEADLOCK_TIMEOUT", "1ms")

	s.Synctest(func(s *deadlockSuite) {
		tb := newRecordingTB()
		attempts := 0

		tb.run(func() {
			// Await timeout is long so parent-cancel doesn't beat the soft timer.
			await.Require(s.T().Context(), tb, func(t *await.T) {
				attempts++
				if attempts == 1 {
					<-t.Context().Done() // exits as soon as soft cancel fires
				}
			}, 5*time.Millisecond, time.Millisecond)
		})

		s.Equal(2, attempts)
		s.False(tb.Failed())
		s.Contains(tb.logs(), "soft deadlock")
	})
}

func (s *deadlockSuite) TestRequireDeadlockDetected(parallelsuite.Sequential) {
	// Await timeout is long enough that the soft timer fires before parent cancellation,
	// so the path is: soft fires → log + cancel → condition still running → hard fires.
	s.T().Setenv("TEMPORAL_AWAIT_SOFT_DEADLOCK_TIMEOUT", "50ms")
	s.T().Setenv("TEMPORAL_AWAIT_HARD_DEADLOCK_TIMEOUT", "100ms")

	const awaitTimeout = 10 * time.Second

	ctx := testcontext.For(s.T())
	tb := newRecordingTB()
	start := time.Now()
	tb.run(func() {
		await.Require(ctx, tb, func(*await.T) {
			select {} // ignores t.Context()
		}, awaitTimeout, 50*time.Millisecond)
	})
	elapsed := time.Since(start)
	s.True(tb.Failed())
	s.Contains(tb.logs(), "soft deadlock")
	s.Contains(tb.fatals(), "still running")
	s.Contains(tb.fatals(), "does it honor t.Context()")
	s.Less(elapsed, awaitTimeout,
		"should fail at hard deadlock, not wait the full await timeout (elapsed=%v)", elapsed)
}

func (s *deadlockSuite) TestRequireTrueDeadlockDetected(parallelsuite.Sequential) {
	s.T().Setenv("TEMPORAL_AWAIT_HARD_DEADLOCK_TIMEOUT", "100ms")

	const awaitTimeout = 10 * time.Second

	tb := newRecordingTB()
	start := time.Now()
	tb.run(func() {
		await.RequireTrue(tb, func() bool {
			select {} // never returns; predicate has no way to honor cancellation
		}, awaitTimeout, 50*time.Millisecond)
	})
	elapsed := time.Since(start)
	s.True(tb.Failed())
	s.Contains(tb.fatals(), "still running")
	s.Contains(tb.fatals(), "past deadline")
	s.Less(elapsed, awaitTimeout,
		"should fail at hard deadlock, not wait the full await timeout (elapsed=%v)", elapsed)
}
