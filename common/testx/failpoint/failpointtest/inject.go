// Package failpointtest injects failpoints into a failpoint registry in tests.
package failpointtest

import (
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/testx/failpoint"
)

// Option changes how Inject treats the failpoint.
type Option func(*options)

type options struct {
	mayNotFire bool
	matcher    failpoint.Matcher
}

// MayNotFire lets the test pass although the failpoint never fired. Without it, the test fails if
// a failpoint that it injected never fired, since a failpoint with the wrong key, scope or
// configuration would otherwise make the test pass without testing anything.
func MayNotFire() Option {
	return func(o *options) { o.mayNotFire = true }
}

// Scoped limits the failpoint to the executions that matcher matches. Without it, the failpoint
// applies to every execution that no other failpoint of the key matches.
func Scoped(matcher failpoint.Matcher) Option {
	return func(o *options) { o.matcher = matcher }
}

// Injectable is the type of a failpoint that Inject can register: the *SwitchFailpoint of a
// failpoint.Switch or the *failpoint.Failpoint[T] of a failpoint.Key[T].
type Injectable[F any] interface {
	Disable()
	TotalFires() int64
	MissedScopes() (scopes []string, truncated bool)
	RecordMisses() F
}

// Inject registers a new failpoint for key in registry and returns it for the test to configure.
// The key is a failpoint.Switch or a failpoint.Key[T], and the failpoint has the matching type.
// When the test ends, it removes the failpoint, unless the test replaced it, and disables it,
// which releases the executions that it holds, and it fails the test if the failpoint never fired,
// unless it has the MayNotFire option.
func Inject[F Injectable[F]](
	t testing.TB,
	registry *failpoint.Registry,
	key failpoint.KeyOf[F],
	opts ...Option,
) F {
	t.Helper()
	var options options
	for _, opt := range opts {
		opt(&options)
	}
	if registry == nil {
		t.Fatal("failpointtest.Inject: the registry is nil")
	}
	fp := failpoint.New(key).RecordMisses()
	registry.Set(fp, options.matcher)
	t.Cleanup(func() {
		// Remove only this registration; the test may have replaced it. Delete disables it.
		if any(registry.Get(key, options.matcher)) == any(fp) {
			registry.Delete(key, options.matcher)
		}
		// Release what the failpoint still holds, if the test replaced it.
		fp.Disable()
		// A failpoint with the wrong key or scope would otherwise make the test pass without
		// testing anything.
		if fp.TotalFires() == 0 {
			scopes, truncated := fp.MissedScopes()
			missed := describeMissed(options.matcher, scopes, truncated)
			if options.mayNotFire {
				t.Logf("failpoint %s was injected and never fired%s", key, missed)
			} else {
				t.Errorf("failpoint %s was injected but never fired; check its key and scope%s", key, missed)
			}
		}
	})
	return fp
}

// describeMissed shows the scope that the failpoint was injected for next to the scopes that the key
// ran in instead, in the shape of a failed assertion, to help find why the failpoint did not fire.
func describeMissed(matcher failpoint.Matcher, scopes []string, truncated bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n  want  %s", matcher)
	if len(scopes) == 0 {
		b.WriteString("\n  got   (no execution with another scope was seen)")
		return b.String()
	}
	for i, scope := range scopes {
		if i == 0 {
			b.WriteString("\n  got   ")
		} else {
			b.WriteString("\n        ")
		}
		b.WriteString(scope)
	}
	if truncated {
		fmt.Fprintf(&b, "\n        (only the first %d distinct scopes are shown)", len(scopes))
	}
	return b.String()
}
