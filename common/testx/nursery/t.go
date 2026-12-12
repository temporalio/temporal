package nursery

import (
	"context"
	"runtime"

	"github.com/stretchr/testify/require"
)

// T is the assertion target for a goroutine started by [Go].
type T struct {
	state *testState
}

var _ require.TestingT = (*T)(nil)

// Context returns the same per-test context as [Context]. Call it again to pick
// up a new deadline or decorator. The first fatal failure of any of the test's
// goroutines started by [Go] cancels every context returned.
func (t *T) Context() context.Context { return t.state.context() }

// Name returns the underlying test's name.
func (t *T) Name() string { return t.state.tb.Name() }

// Failed reports whether the underlying test has failed.
func (t *T) Failed() bool { return t.state.tb.Failed() }

// Helper forwards to the underlying test's Helper method.
func (t *T) Helper() { t.state.tb.Helper() }

// Errorf records a failure on the underlying test.
func (t *T) Errorf(format string, args ...any) {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Helper()
		s.tb.Errorf(format, args...)
	}
}

// Error records a failure on the underlying test.
func (t *T) Error(args ...any) {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Helper()
		s.tb.Error(args...)
	}
}

// Fail marks the underlying test as failed.
func (t *T) Fail() {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Fail()
	}
}

// FailNow marks the underlying test as failed, cancels the nursery contexts and exits
// the calling goroutine. Like [testing.T.FailNow], it implies Fail, so a goroutine that
// calls it without a preceding Errorf still fails the test.
func (t *T) FailNow() {
	t.Fail()
	t.state.cancel()
	runtime.Goexit()
}

// Fatal records a failure and stops the calling goroutine.
func (t *T) Fatal(args ...any) {
	t.state.tb.Helper()
	t.Error(args...)
	t.FailNow()
}

// Fatalf records a failure and stops the calling goroutine.
func (t *T) Fatalf(format string, args ...any) {
	t.state.tb.Helper()
	t.Errorf(format, args...)
	t.FailNow()
}

// Log writes to the underlying test's log.
func (t *T) Log(args ...any) {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Helper()
		s.tb.Log(args...)
	}
}

// Logf writes to the underlying test's log.
func (t *T) Logf(format string, args ...any) {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Helper()
		s.tb.Logf(format, args...)
	}
}
