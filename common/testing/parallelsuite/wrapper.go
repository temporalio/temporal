package parallelsuite

import (
	"context"
	"testing"
	"time"

	serverawait "go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/testx/parallelsuite"
)

type Scope = parallelsuite.Scope

// Suite extends the shared parallel suite with server assertions.
type Suite[T parallelsuite.TestingSuite] struct {
	parallelsuite.Suite[T]
	protorequire.ProtoAssertions
	historyrequire.HistoryRequire
}

// InitAssertions binds server assertions to each test, subtest, or await attempt.
func (s *Suite[T]) InitAssertions() {
	s.ProtoAssertions = protorequire.New(s.AssertionT())
	s.HistoryRequire = historyrequire.New(s.AssertionT())
}

// Await retries fn on assertion failure until timeout. Polling uses the interval
// as a constant. Zero selects the default backoff.
func (s *Suite[T]) Await(fn func(T), timeout, interval time.Duration) {
	s.T().Helper()
	s.Suite.Await(fn, timeout, serverawait.PositionalPoll(interval))
}

// AwaitTrue retries fn until it returns true or timeout expires. Polling uses the interval
// as a constant. Zero selects the default backoff.
func (s *Suite[T]) AwaitTrue(fn func() bool, timeout, interval time.Duration) {
	s.T().Helper()
	s.Suite.AwaitTrue(fn, timeout, serverawait.PositionalPoll(interval))
}

func WithContext(ctx context.Context, scope Scope) Scope {
	return parallelsuite.WithContext(ctx, scope)
}

// Await retries fn on assertion failure with a scope for each attempt.
func Await(s Scope, fn func(Scope), timeout, interval time.Duration) {
	s.TB().Helper()
	parallelsuite.Await(s, fn, timeout, serverawait.PositionalPoll(interval))
}

func Run[T parallelsuite.TestingSuite](t *testing.T, s T, args ...any) {
	t.Helper()
	parallelsuite.Run(t, s, args...)
}

// Deprecated: use [Run] for new tests. This only exists for backwards-compatibility
// with legacy behavior to ease migration.
func RunLegacySequential[T parallelsuite.TestingSuite](t *testing.T, s T, args ...any) {
	t.Helper()
	parallelsuite.RunLegacySequential(t, s, args...) //nolint:staticcheck // SA1019: forwarding the legacy runner
}
