// Package failpointtest injects failpoints into a failpoint registry in tests.
package failpointtest

import (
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

// Inject registers a new failpoint for key in registry and returns it for the test to configure.
// When the test ends, it removes the failpoint, unless the test replaced it, and disables it,
// and it fails the test if the failpoint never fired, unless it has the MayNotFire option.
func Inject(
	t testing.TB,
	registry *failpoint.Registry,
	key failpoint.Switch,
	opts ...Option,
) *failpoint.Failpoint {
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
		// Remove only this registration; the test may have replaced it.
		if registry.Get(key, options.matcher) == fp {
			registry.Delete(key, options.matcher)
		}
		fp.Disable()
		// A failpoint with the wrong key or scope would otherwise make the test pass without
		// testing anything.
		if fp.TotalFires() == 0 {
			missed := describeMissed(fp.MissedScopes())
			if options.mayNotFire {
				t.Logf("failpoint %s was injected and never fired%s", key, missed)
			} else {
				t.Errorf("failpoint %s was injected but never fired; check its key and scope%s", key, missed)
			}
		}
	})
	return fp
}

// describeMissed says in which scopes the key was executed instead, to help find the reason that a
// failpoint did not fire.
func describeMissed(scopes []string) string {
	if len(scopes) == 0 {
		return "; no execution of the key outside its scope was seen"
	}
	return "; the key was executed in these scopes instead: [" + strings.Join(scopes, ", ") + "]"
}
