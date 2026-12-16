package nursery

import (
	"context"
	"errors"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/internal/nurseryjoin"
	"go.temporal.io/testx/testcontext"
)

const (
	gracePeriod = 10 * time.Second
	// minGrace is the shortest join, so goroutines that were just canceled can exit
	// even when the test context has already ended.
	minGrace = time.Second
)

var (
	states          sync.Map // testing.TB to *testState
	createStateMu   sync.Mutex
	errBodyReturned = errors.New("nursery: test body returned")
)

type testState struct {
	tb      testing.TB
	failed  context.Context
	cancel  context.CancelFunc
	stopped context.Context
	stop    context.CancelCauseFunc

	mu      sync.Mutex
	running map[*T]startSite
	idle    chan struct{}
	closed  bool

	contextMu       sync.Mutex
	base            context.Context
	joined          context.Context
	callback        context.Context
	callbackCancels []context.CancelCauseFunc
}

type startSite struct {
	file string
	line int
}

func loadState(tb testing.TB) *testState {
	value, _ := states.Load(tb)
	if state, ok := value.(*testState); ok {
		return state
	}
	return nil
}

func stateFor(tb testing.TB) *testState {
	if state := loadState(tb); state != nil {
		return state
	}

	createStateMu.Lock()
	defer createStateMu.Unlock()
	if state := loadState(tb); state != nil {
		return state
	}
	parent := tb.Context()
	if parent.Err() != nil {
		return nil
	}

	failed, cancel := context.WithCancel(parent)
	stopped, stop := context.WithCancelCause(failed)
	state := &testState{
		tb:      tb,
		failed:  failed,
		cancel:  cancel,
		stopped: stopped,
		stop:    stop,
		running: make(map[*T]startSite),
	}
	tb.Cleanup(func() {
		state.stopCallbacks()
		state.cancel()
		state.join(true)
		createStateMu.Lock()
		defer createStateMu.Unlock()
		states.Delete(tb)
	})
	states.Store(tb, state)
	return state
}

// Go runs fn in a new goroutine whose assertions are safe.
// The join reports the goroutine if it is still running when the grace period expires.
// The callback's [T.Context] is canceled before the join, which runs during
// cleanup for a standalone Go call. Wait in the test body if it needs the
// goroutine's result. Use [context.WithoutCancel] if the goroutine needs a
// context that stays live after the body returns.
func Go(tb testing.TB, fn func(t *T)) {
	GoSkip(tb, 1, fn)
}

// GoSkip is like [Go], but reports skip more stack frames above its caller as the place where
// the goroutine started. It is meant for helpers that wrap Go, so that the report of a
// goroutine that did not finish names the helper's caller. GoSkip(tb, 0, fn) is the same
// as calling Go from the same place.
func GoSkip(tb testing.TB, skip int, fn func(t *T)) {
	state := stateFor(tb)
	if state == nil {
		panic("nursery: Go called after the test finished") //nolint:forbidigo // A finished test cannot own another goroutine.
	}

	_, file, line, _ := runtime.Caller(skip + 1)
	t := &T{state: state}
	state.mu.Lock()
	if state.closed {
		state.mu.Unlock()
		if tb.Context().Err() != nil {
			panic("nursery: Go called after the test finished") //nolint:forbidigo // A finished test cannot own another goroutine.
		}
		panic("nursery: Go called after a join timed out") //nolint:forbidigo // A closed state can no longer report failures.
	}
	if len(state.running) == 0 {
		state.idle = make(chan struct{})
	}
	state.running[t] = startSite{file: file, line: line}
	state.mu.Unlock()

	go func() {
		defer state.finished(t)
		defer func() {
			if value := recover(); value != nil {
				t.Errorf("nursery: panic: %v\n%s", value, debug.Stack())
				state.fail()
			}
		}()
		fn(t)
	}()
}

func init() {
	nurseryjoin.Join = wait
	nurseryjoin.Active = func(tb testing.TB) bool { return loadState(tb) != nil }
}

// wait stops the callback contexts and waits for the goroutines started with tb.
// A test framework calls it through nurseryjoin when the test body returns, before
// the test's cleanups run.
func wait(tb testing.TB) {
	if state := loadState(tb); state != nil {
		state.stopCallbacks()
		if tb.Failed() {
			state.fail()
		}
		state.join(false)
	}
}

// Context returns the nursery context for tb. It inherits the current deadline
// and decorators from [testcontext.For]. Call Context again to pick up changes.
// The first fatal failure of any goroutine started with tb cancels every context returned.
// These contexts stay live during the body-end join for helpers that wait on a
// goroutine. Use [T.Context] for work that should stop when the body returns.
// Like Go, it initializes the per-test state.
func Context(tb testing.TB) context.Context {
	if state := stateFor(tb); state != nil {
		return state.context()
	}
	return tb.Context()
}

// context returns the test context joined with the failure signal.
func (s *testState) context() context.Context {
	s.contextMu.Lock()
	defer s.contextMu.Unlock()
	return s.contextLocked()
}

func (s *testState) contextLocked() context.Context {
	if parent := s.tb.Context(); parent.Err() != nil {
		if s.joined != nil {
			return s.joined
		}
		return parent
	}

	base := testcontext.For(s.tb)
	if s.base != base {
		ctx, cancel := context.WithCancel(base)
		// The registration is released when the failure signal is canceled, at the latest at test end.
		context.AfterFunc(s.failed, cancel)
		s.base = base
		s.joined = ctx
		s.callback = nil
	}
	return s.joined
}

func (s *testState) callbackContext() context.Context {
	s.contextMu.Lock()
	defer s.contextMu.Unlock()
	parent := s.contextLocked()
	if s.callback == nil {
		ctx, cancel := context.WithCancelCause(parent)
		if cause := context.Cause(s.stopped); cause != nil {
			cancel(cause)
		} else {
			context.AfterFunc(s.stopped, func() { cancel(context.Cause(s.stopped)) })
			s.callbackCancels = append(s.callbackCancels, cancel)
		}
		s.callback = ctx
	}
	return s.callback
}

func (s *testState) stopCallbacks() {
	s.contextMu.Lock()
	defer s.contextMu.Unlock()
	s.stop(errBodyReturned)
	// AfterFunc runs asynchronously. Cancel each context before the join starts.
	cause := context.Cause(s.stopped)
	for _, cancel := range s.callbackCancels {
		cancel(cause)
	}
	s.callbackCancels = nil
}

func (s *testState) fail() {
	// Let an in-progress body stop set the cause before the parent can cancel the callbacks.
	s.contextMu.Lock()
	defer s.contextMu.Unlock()
	s.cancel()
}

func (s *testState) finished(t *T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, t)
	if len(s.running) == 0 {
		close(s.idle)
	}
}

// grace caps the grace period by the cached context's deadline and the hard test
// deadline. It reads the context that Context or T.Context already created.
func (s *testState) grace() time.Duration {
	s.contextMu.Lock()
	ctx := s.joined
	s.contextMu.Unlock()
	contextRemaining := gracePeriod
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			contextRemaining = time.Until(deadline)
		}
	}
	goTestRemaining := gracePeriod
	if deadline, ok := testcontext.GoTestDeadline(s.tb); ok {
		goTestRemaining = time.Until(deadline)
	}
	return joinGrace(contextRemaining, goTestRemaining)
}

func joinGrace(contextRemaining, goTestRemaining time.Duration) time.Duration {
	return min(gracePeriod, max(contextRemaining, minGrace), max(goTestRemaining, 0))
}

func (s *testState) join(cleanup bool) {
	s.mu.Lock()
	timedOut := false
	defer func() {
		s.mu.Unlock()
		if timedOut {
			s.fail()
		}
	}()
	if len(s.running) > 0 && !s.closed {
		grace := s.grace()
		timer := time.NewTimer(grace)
		defer timer.Stop()
		for len(s.running) > 0 && !s.closed {
			idle := s.idle
			s.mu.Unlock()
			select {
			case <-idle:
				s.mu.Lock()
			case <-timer.C:
				s.mu.Lock()
				if !s.closed && len(s.running) > 0 {
					s.closed = true
					timedOut = true
					for _, site := range s.running {
						s.tb.Errorf("nursery: goroutine started at %s:%d did not finish within %s after the test body returned; use the goroutine's own context, which stops with the body, not a context captured outside", site.file, site.line, grace)
					}
				}
				return
			}
		}
	}
	if cleanup {
		s.closed = true
	}
}
