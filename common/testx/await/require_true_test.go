package await_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
)

// RequireTrue is a thin bool-predicate adapter over the same polling runner
// covered by require_ctx_test.go, so these tests focus on adapter behavior.

func (s *awaitSuite) TestRequireTrue_ImmediateSuccess() {
	attempts := 0

	await.RequireTrue(s.T(), func() bool {
		attempts++
		return true
	}, time.Second, 100*time.Millisecond)

	s.Equal(1, attempts, "condition should be called exactly once")
}

func (s *awaitSuite) TestRequireTrue_RetriesFalseUntilTrue() {
	var attempts atomic.Int32

	await.RequireTrue(s.T(), func() bool {
		return attempts.Add(1) >= 3
	}, time.Second, 100*time.Millisecond)

	s.Equal(int32(3), attempts.Load())
}

func (s *awaitSuite) TestRequireTrue_FailureScenarios() {
	s.Run("reports timeout", func(s *awaitSuite) {
		tb := newRecordingTB()
		tb.run(func() {
			await.RequireTrue(tb, func() bool {
				return false
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
	})

	s.Run("RequireTruef includes message on timeout", func(s *awaitSuite) {
		tb := newRecordingTB()
		tb.run(func() {
			await.RequireTruef(tb, func() bool {
				return false
			}, time.Second, 100*time.Millisecond, "workflow %s not ready", "wf-123")
		})
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "workflow wf-123 not ready")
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
				tb := newRecordingTB()
				tb.run(func() {
					await.RequireTrue(tb, func() bool {
						tc.misuse(tb)
						return true
					}, time.Second, 100*time.Millisecond)
				})
				s.True(tb.Failed())
				s.Contains(tb.fatals(), "do not use test assertions")
			})
		}
	})

	s.Run("does not poll after prior failure", func(s *awaitSuite) {
		conditionCalled := false

		tb := newRecordingTB()
		tb.run(func() {
			tb.Errorf("previous failure")
			await.RequireTrue(tb, func() bool {
				conditionCalled = true
				return true
			}, time.Second, 100*time.Millisecond)
		})
		s.True(tb.Failed())
		s.Empty(tb.fatals())
		s.False(conditionCalled, "condition should not run when test already failed")
	})
}

func TestRequireTrue_DeadlockDetected(t *testing.T) {
	// not using T.Parallel() so it can use t.Setenv to override the deadlock timeouts
	t.Setenv("TEMPORAL_AWAIT_HARD_DEADLOCK_TIMEOUT", "100ms")

	const awaitTimeout = 10 * time.Second

	tb := newRecordingTB()
	start := time.Now()
	tb.run(func() {
		await.RequireTrue(tb, func() bool {
			select {} // never returns; predicate has no way to honor cancellation
		}, awaitTimeout, 50*time.Millisecond)
	})
	elapsed := time.Since(start)
	require.True(t, tb.Failed())
	require.Contains(t, tb.fatals(), "still running")
	require.Contains(t, tb.fatals(), "past deadline")
	require.Less(t, elapsed, awaitTimeout,
		"should fail at hard deadlock, not wait the full await timeout (elapsed=%v)", elapsed)
}
