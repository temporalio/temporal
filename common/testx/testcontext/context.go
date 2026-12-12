package testcontext

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
)

const (
	defaultTimeout = 90 * time.Second
	// maxTimeout is the lifetime of a test context that uses the default or
	// TEMPORAL_TEST_TIMEOUT-configured timeout, measured from its creation,
	// unless that timeout is larger: such a context lasts max(timeout,
	// maxTimeout), so awaits late in a test still get the time they ask for.
	//
	// A timeout requested via [WithTimeout] is its own deadline and is used
	// exactly.
	maxTimeout        = 2 * time.Minute
	testTimeoutEnvVar = "TEMPORAL_TEST_TIMEOUT"
)

// What limited a test context's deadline; reported by [TimeoutError].
const (
	limitTestTimeout     = "test timeout"
	limitExplicitTimeout = "explicit test timeout"
	limitGoTestTimeout   = "go test timeout"
)

// contextStore tracks one context state per test.
type contextStore struct {
	sync.Mutex
	byTest map[testing.TB]*contextState
}

// testContexts is process-global so repeated helpers in the same test share
// one context and one cleanup.
var testContexts = contextStore{
	byTest: make(map[testing.TB]*contextState),
}

// config records options for creating a test context.
type config struct {
	// timeout is the explicitly requested timeout, or zero to use the default.
	timeout time.Duration
}

// ownerKey marks a context as belonging to a test's context chain. Context
// values are inherited, so any context derived from a test context carries the
// mark too.
type ownerKey struct{}

// TimeoutError is the cause of a test context whose deadline passed; see
// [context.Cause]. Contexts derived from the test context report it too, so it
// tells a test context timeout apart from a deadline the caller added.
//
// It wraps [context.DeadlineExceeded], so errors.Is matches either.
type TimeoutError struct {
	// Timeout is the test context's lifetime, from creation to deadline.
	Timeout time.Duration
	// LimitedBy names what set the deadline: the test timeout, an explicit
	// [WithTimeout], or the `go test -timeout` deadline.
	LimitedBy string
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("test exceeded timeout of %v (limited by %s)", e.Timeout, e.LimitedBy)
}

func (e *TimeoutError) Unwrap() error {
	return context.DeadlineExceeded
}

// GoTestDeadline returns the deadline imposed by `go test -timeout`, if any.
//
// It is a hard external cap for any test-scoped deadline: crossing it panics
// the whole test binary - taking every sibling test with it - instead of
// failing just this test.
//
// NOTE: tb.Context() does NOT carry this deadline; only [testing.T.Deadline] has it.
func GoTestDeadline(tb testing.TB) (deadline time.Time, ok bool) {
	// testing.TB does not expose Deadline, but *testing.T and *testing.B do.
	d, hasDeadline := tb.(interface{ Deadline() (time.Time, bool) })
	if !hasDeadline {
		return time.Time{}, false
	}
	// Inside a synctest bubble the clock is fake and Deadline panics; a
	// real-clock deadline would be meaningless there anyway.
	defer func() { _ = recover() }()
	return d.Deadline()
}

// DefaultTimeout returns the effective default timeout, honoring
// TEMPORAL_TEST_TIMEOUT. Helpers use it to bound a single operation; the test
// context itself lasts at least [maxTimeout].
func DefaultTimeout() time.Duration {
	timeout, _ := effectiveTimeout(0)
	return timeout
}

// For returns the test context for tb. The context is canceled when the test
// ends or when its deadline passes.
//
// The deadline is fixed when the context is created: max(timeout,
// [maxTimeout]) for the default or TEMPORAL_TEST_TIMEOUT-configured timeout,
// exactly the timeout requested via [WithTimeout], and never later than the
// `go test -timeout` deadline. When it passes, [context.Cause] returns a
// [*TimeoutError].
//
// The first call creates the test context and fixes its timeout. An explicit
// different timeout on a later call fails the test.
//
// The result is stable and safe to cache. It sees decorators attached at any
// time, including after it was obtained.
func For(tb testing.TB, opts ...Option) context.Context {
	tb.Helper()

	st := getOrCreateContextState(tb, newConfig(opts))
	return st.live
}

// Configure creates the test context for tb like [For], without returning it.
// It sets the timeout before [AttachDecorator] creates the context with the
// default one.
func Configure(tb testing.TB, opts ...Option) {
	tb.Helper()
	getOrCreateContextState(tb, newConfig(opts))
}

// Name returns the owning test's name, or an empty string for a foreign context.
func Name(ctx context.Context) string {
	st, ok := ctx.Value(ownerKey{}).(*contextState)
	if !ok {
		return ""
	}
	return st.owner.Name()
}

// Option configures the test context returned by [For].
type Option func(*config)

// WithTimeout sets a custom timeout for the test context. An explicitly
// requested timeout is used exactly, even below [maxTimeout].
func WithTimeout(timeout time.Duration) Option {
	return func(cfg *config) {
		if timeout <= 0 {
			return
		}
		cfg.timeout = timeout
	}
}

func newConfig(opts []Option) config {
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// AttachDecorator applies decorator to the test context once for key.
// Reusing the same key is a no-op. If the test context does not exist yet,
// AttachDecorator creates it with the default timeout. Call [Configure] with
// [WithTimeout] first when using a custom timeout.
//
// The decorator reaches contexts obtained from [For] before it was attached.
// Decorators must only add values. Changing cancellation or the deadline fails
// the test.
func AttachDecorator[K comparable](tb testing.TB, key K, decorator func(context.Context) context.Context) {
	tb.Helper()

	if any(key) == nil {
		tb.Fatal("testcontext: context decorator key must not be nil")
		return
	}
	if decorator == nil {
		tb.Fatal("testcontext: context decorator must not be nil")
		return
	}

	st := getOrCreateContextState(tb, config{})

	// Decorators may be registered by independent helpers, so apply each keyed
	// decorator at most once while preserving call order.
	st.mu.Lock()
	defer st.mu.Unlock()

	if slices.Contains(st.decoratorKeys, any(key)) {
		return
	}
	decorated := decorator(st.current)
	deadline, hasDeadline := st.current.Deadline()
	decoratedDeadline, decoratedHasDeadline := decorated.Deadline()
	if decorated.Done() != st.current.Done() || decoratedDeadline != deadline || decoratedHasDeadline != hasDeadline {
		tb.Fatalf("testcontext: context decorator for key %v must only add values; it changed the context's cancellation or deadline (use Configure with WithTimeout for the deadline)", key)
		return
	}
	st.current = decorated
	st.decoratorKeys = append(st.decoratorKeys, key)
}

// liveContext is the context [For] returns. Cancellation and the deadline are
// fixed by the base context, while Value reads the current decorated chain, so
// decorators attached after a caller obtained the context still reach it.
type liveContext struct {
	context.Context // The undecorated base provides cancellation and the deadline.
	st              *contextState
}

func (c *liveContext) Value(key any) any {
	c.st.mu.Lock()
	current := c.st.current
	c.st.mu.Unlock()
	return current.Value(key)
}

// contextState is the test context state shared by test helpers.
type contextState struct {
	// owner is the testing.TB this state was created for; immutable.
	owner testing.TB
	// timeout is the timeout the context was created with; immutable.
	timeout time.Duration
	// base is the undecorated test context; immutable.
	base   context.Context
	cancel context.CancelFunc
	live   *liveContext
	// cause is the base context's deadline cause; immutable.
	cause *TimeoutError

	mu sync.Mutex
	// current is the context with every decorator attached. Never nil, so late
	// callers see a canceled context instead of a panic.
	current       context.Context
	decoratorKeys []any
}

func newContextState(tb testing.TB, timeout time.Duration, explicitTimeout bool) *contextState {
	createdAt := time.Now()

	lifetime, limitedBy := timeout, limitExplicitTimeout
	if !explicitTimeout {
		// A defaulted or TEMPORAL_TEST_TIMEOUT-configured timeout lasts
		// whichever of the two is larger; see [maxTimeout].
		lifetime, limitedBy = max(timeout, maxTimeout), limitTestTimeout
	}
	deadline := createdAt.Add(lifetime)
	if goTestDeadline, ok := GoTestDeadline(tb); ok && goTestDeadline.Before(deadline) {
		deadline, limitedBy = goTestDeadline, limitGoTestTimeout
	}

	cause := &TimeoutError{Timeout: deadline.Sub(createdAt), LimitedBy: limitedBy}
	ctx, cancel := context.WithDeadlineCause(tb.Context(), deadline, cause)

	st := &contextState{
		owner:   tb,
		timeout: timeout,
		cancel:  cancel,
		cause:   cause,
	}
	st.base = context.WithValue(ctx, ownerKey{}, st)
	st.current = st.base
	st.live = &liveContext{Context: st.base, st: st}
	return st
}

func getOrCreateContextState(tb testing.TB, cfg config) *contextState {
	tb.Helper()

	timeout, explicitTimeout := effectiveTimeout(cfg.timeout)

	testContexts.Lock()
	st, ok := testContexts.byTest[tb]
	if !ok {
		st = newContextState(tb, timeout, explicitTimeout)
		testContexts.byTest[tb] = st

		tb.Cleanup(func() {
			// Deregister first: a concurrent helper must not find state that is
			// about to be torn down.
			testContexts.Lock()
			delete(testContexts.byTest, tb)
			testContexts.Unlock()

			if err := st.cleanup(); err != nil {
				tb.Errorf("%v", err)
			}
		})
	}
	testContexts.Unlock()

	// A freshly created context adopts the requested timeout, so only an
	// existing one can conflict with an explicitly requested timeout.
	if ok && cfg.timeout != 0 && timeout != st.timeout {
		tb.Fatalf("testcontext: test context already exists with timeout %v; cannot change it to %v", st.timeout, timeout)
	}
	return st
}

// cleanup cancels the test context and returns its [*TimeoutError] if the
// deadline had already passed.
func (s *contextState) cleanup() error {
	// A context keeps the cause of whatever ended it first, so this is ours
	// only if the deadline passed before the test ended and tb.Context() was
	// canceled.
	var timeoutErr *TimeoutError
	timedOut := errors.As(context.Cause(s.base), &timeoutErr) && timeoutErr == s.cause

	// Keep current: it is canceled now, but callers still racing with cleanup
	// must get a context, not a panic.
	s.cancel()
	if !timedOut {
		return nil
	}
	return timeoutErr
}

// effectiveTimeout resolves the timeout to use and reports whether it was
// explicitly configured (as opposed to defaulted).
func effectiveTimeout(customTimeout time.Duration) (timeout time.Duration, explicit bool) {
	// 1. Custom timeout (via WithTimeout option).
	if customTimeout > 0 {
		return customTimeout, true
	}

	// 2. TEMPORAL_TEST_TIMEOUT environment variable. Like the default, this
	// is raised to maxTimeout if lower - it does not pin an exact deadline.
	if envTimeout := os.Getenv(testTimeoutEnvVar); envTimeout != "" {
		if dur, err := time.ParseDuration(envTimeout); err == nil && dur > 0 {
			return dur, false
		}
	}

	// 3. Default timeout.
	return defaultTimeout, false
}
