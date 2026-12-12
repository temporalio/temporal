package nursery

import (
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/stretchr/testify/require"
)

// T is the assertion target for a goroutine started by [Go].
type T struct {
	state *testState

	contextMu sync.Mutex
	ctx       context.Context
	hinted    bool
}

var _ require.TestingT = (*T)(nil)

// Context returns the callback's context. It is canceled before the goroutines
// are joined or when any goroutine started by [Go] fails fatally. Call Context
// again to pick up a new deadline or decorator. Use [context.WithoutCancel] if
// the callback needs a context that stays live after the test body returns.
func (t *T) Context() context.Context {
	ctx := t.state.callbackContext()
	t.contextMu.Lock()
	defer t.contextMu.Unlock()
	t.ctx = ctx
	return ctx
}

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
		if hint := t.takeStopHint(); hint != "" {
			s.tb.Errorf("%s\n%s", fmt.Sprintf(format, args...), hint)
		} else {
			s.tb.Errorf(format, args...)
		}
	}
}

// Error records a failure on the underlying test.
func (t *T) Error(args ...any) {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.tb.Helper()
		if hint := t.takeStopHint(); hint != "" {
			s.tb.Errorf("%s%s", fmt.Sprintln(args...), hint)
		} else {
			s.tb.Error(args...)
		}
	}
}

// Fail marks the underlying test as failed.
func (t *T) Fail() {
	s := t.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		if hint := t.takeStopHint(); hint != "" {
			s.tb.Helper()
			s.tb.Errorf("%s", hint)
		} else {
			s.tb.Fail()
		}
	}
}

func (t *T) takeStopHint() string {
	t.contextMu.Lock()
	defer t.contextMu.Unlock()
	if t.hinted || t.ctx == nil || context.Cause(t.ctx) != errBodyReturned {
		return ""
	}
	t.hinted = true
	return "nursery: this goroutine failed after the test body returned and its context was canceled; wait for it in the body (s.Join/s.Rcv) if its result matters"
}

// FailNow marks the underlying test as failed, cancels the nursery contexts and exits
// the calling goroutine. Like [testing.T.FailNow], it implies Fail, so a goroutine that
// calls it without a preceding Errorf still fails the test.
func (t *T) FailNow() {
	t.Fail()
	t.state.fail()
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
