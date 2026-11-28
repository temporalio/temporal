// Package failpointtest injects failpoints into a failpoint registry in tests.
package failpointtest

import (
	"testing"

	"go.temporal.io/testx/failpoint"
)

// Option changes how Inject treats the failpoint.
type Option func(*options)

type options struct {
	mayNotFire bool
}

// MayNotFire lets the test pass although the failpoint never fired. Without it, the test fails if
// a failpoint that it injected never fired, since a failpoint with the wrong key, scope or
// configuration would otherwise make the test pass without testing anything.
func MayNotFire() Option {
	return func(o *options) { o.mayNotFire = true }
}

// Inject registers a new failpoint for key in registry and returns it for the test to configure.
// When the test ends, it removes the failpoint, unless the test replaced it, and disables it,
// and it fails the test if the failpoint never fired, unless it has the MayNotFire option.
func Inject[T any](
	t testing.TB,
	registry *failpoint.Registry,
	key failpoint.Key[T],
	opts ...Option,
) *failpoint.Failpoint[T] {
	t.Helper()
	var options options
	for _, opt := range opts {
		opt(&options)
	}
	if registry == nil {
		t.Fatal("failpointtest.Inject: the registry is nil")
	}
	fp := failpoint.New(key)
	registry.Set(fp)
	t.Cleanup(func() {
		// Remove only this registration; the test may have replaced it.
		if registry.Get(key) == fp {
			registry.Delete(key)
		}
		fp.Disable()
		// A failpoint with the wrong key or scope would otherwise make the test pass without
		// testing anything.
		if !options.mayNotFire && fp.TotalFires() == 0 {
			t.Errorf("failpoint %s was injected but never fired; check its key and scope", key)
		}
	})
	return fp
}
