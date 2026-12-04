package await

import (
	"fmt"
	"testing"
	"time"

	"go.temporal.io/testx/testcontext"
)

const requireTrueMisuseHint = "do not use test assertions inside the predicate - return false to retry or use await.Require for assertions"

// RequireTrue runs `condition` repeatedly until it returns true, or until the
// timeout expires. The timeout is capped at the test's deadline, if one is set.
//
// Use [RequireTrue] for simple local predicates only. Do not use assertions or
// side effects in the predicate - use [Require] for these.
//
// Polling backs off from 100ms to 2s. Pass [PollBackoff] to change where it starts, or
// [PollFixed] for a constant interval. Pass [Messagef] to add a formatted message
// to the timeout failure.
func RequireTrue(tb testing.TB, condition func() bool, opts ...Option) {
	tb.Helper()
	run(testcontext.For(tb), tb, func(t *T) {
		if !condition() {
			t.Fail()
		}
	}, newConfig().with(opts), "RequireTrue", requireTrueMisuseHint, false)
}

// RequireTruef is like [RequireTrue] but accepts a format string that is included
// in the failure message when the condition is not satisfied before the timeout.
// The poll interval is constant. A zero poll interval selects the default backoff
// and a negative one panics.
func RequireTruef(tb testing.TB, condition func() bool, timeout, pollInterval time.Duration, msg string, args ...any) {
	tb.Helper()
	run(testcontext.For(tb), tb, func(t *T) {
		if !condition() {
			t.Fail()
		}
	}, legacyConfig(timeout, pollInterval, fmt.Sprintf(msg, args...)), "RequireTruef", requireTrueMisuseHint, false)
}
