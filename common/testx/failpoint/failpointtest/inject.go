// Package failpointtest injects failpoints into a failpoint registry in tests.
package failpointtest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/testx/failpoint"
)

// NewRegistry creates a registry owned by one test and calls [failpoint.Registry.DisableAll]
// at cleanup to release blocked executions. For a registry shared between tests, use
// per-registration cleanup (t.Cleanup(registry.Set(...))) so parallel tests keep their own registrations.
func NewRegistry(t testing.TB) *failpoint.Registry {
	t.Helper()
	registry := failpoint.NewRegistry()
	t.Cleanup(registry.DisableAll)
	return registry
}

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

// Scoped requires every supplied matcher to match. Without it, the failpoint
// applies to every execution that no other failpoint of the key matches.
// Each dimension may appear at most once across all Scoped options. Repeating a dimension panics.
func Scoped(matcher failpoint.Matcher) Option {
	return func(o *options) { o.matcher = o.matcher.And(matcher) }
}

// Injectable is a failpoint handle that Inject can register and track.
type Injectable interface {
	failpoint.Handle
	Disable()
	TotalFires() int64
	MissedScopes() (scopes []string, truncated bool)
	RecordMisses()
}

// Inject registers a new failpoint for key in registry and returns it for the test to configure.
// When the test ends, it removes its registration if still current and disables the failpoint.
// The test fails if the failpoint never fired unless MayNotFire is set.
func Inject[F Injectable](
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
	fp := failpoint.New(key)
	fp.RecordMisses()
	remove := registry.Set(fp, options.matcher)
	t.Cleanup(func() {
		remove()
		// Set disables a replaced failpoint. The test may have reconfigured it since then.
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

// InjectContext injects a failpoint into a new registry and returns a context derived from ctx with that registry attached.
// It uses Inject for cleanup and for checking that the failpoint fired.
func InjectContext[F Injectable](ctx context.Context, t testing.TB, key failpoint.KeyOf[F], opts ...Option) (context.Context, F) {
	t.Helper()
	registry := NewRegistry(t)
	fp := Inject(t, registry, key, opts...)
	return failpoint.WithRegistry(ctx, registry), fp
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
