package nursery

import (
	"context"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/internal/nurseryjoin"
	"go.temporal.io/testx/testcontext"
)

const gracePeriod = 10 * time.Second

var (
	states        sync.Map // testing.TB to *testState
	createStateMu sync.Mutex
)

type testState struct {
	tb     testing.TB
	failed context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	running map[*T]startSite
	idle    chan struct{}
	closed  bool

	contextMu sync.Mutex
	base      context.Context
	joined    context.Context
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
	state := &testState{tb: tb, failed: failed, cancel: cancel, running: make(map[*T]startSite)}
	tb.Cleanup(func() {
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
// The goroutine is always joined before the test is done.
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
				state.cancel()
			}
		}()
		fn(t)
	}()
}

func init() {
	nurseryjoin.Join = wait
}

// wait blocks until every goroutine started with tb has finished, for at most
// 10 seconds. The cleanup registered by the first Go also joins them, so waiting
// earlier is only needed by parallelsuite, which joins before a method's cleanups.
func wait(tb testing.TB) {
	if state := loadState(tb); state != nil {
		state.join(false)
	}
}

// Context returns the nursery context for tb. It inherits the current deadline
// and decorators from [testcontext.For]. Call Context again to pick up changes.
// The first fatal failure of any goroutine started with tb cancels every context returned.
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
	}
	return s.joined
}

func (s *testState) finished(t *T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, t)
	if len(s.running) == 0 {
		close(s.idle)
	}
}

func (s *testState) join(cleanup bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.running) > 0 && !s.closed {
		timer := time.NewTimer(gracePeriod)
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
					for _, site := range s.running {
						s.tb.Errorf("nursery: goroutine started at %s:%d did not finish within %s", site.file, site.line, gracePeriod)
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
