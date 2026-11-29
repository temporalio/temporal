package failpointtest_test

import (
	"runtime"
	"slices"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

// recordingTB records whether the test failed, and runs the cleanups on demand, instead of
// failing the real test. Fatal ends the goroutine, like testing.T does.
type recordingTB struct {
	testing.TB
	failed   bool
	cleanups []func()
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Errorf(string, ...any) { r.failed = true }

func (r *recordingTB) Fatal(...any) {
	r.failed = true
	runtime.Goexit()
}

func (r *recordingTB) Fatalf(string, ...any) {
	r.failed = true
	runtime.Goexit()
}

func (r *recordingTB) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

// finish runs the cleanups, last registered first, like the end of a test.
func (r *recordingTB) finish() {
	for _, cleanup := range slices.Backward(r.cleanups) {
		cleanup()
	}
}

var (
	injectKey = failpoint.NewKey[error]("failpointtest.inject", "test key")
	otherKey  = failpoint.NewKey[error]("failpointtest.other", "test key")
)

type injectSuite struct {
	parallelsuite.Suite[*injectSuite]
}

func TestInjectSuite(t *testing.T) {
	parallelsuite.Run(t, &injectSuite{})
}

func (s *injectSuite) TestInject() {

	s.Run("registers the failpoint and removes it when the test ends", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		rec := &recordingTB{TB: s.T()}
		fp := failpointtest.Inject(rec, registry, injectKey)
		s.Same(fp, registry.Get(injectKey))
		fp.On()
		s.True(injectKey.Trip(registry))

		rec.finish()
		s.Nil(registry.Get(injectKey))
		s.False(injectKey.Trip(registry))
		s.False(rec.failed)
	})

	s.Run("fails the test if the failpoint never fired", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		rec := &recordingTB{TB: s.T()}
		fp := failpointtest.Inject(rec, registry, injectKey)
		fp.On() // configured, but nothing executes it

		rec.finish()
		s.True(rec.failed)
	})

	s.Run("MayNotFire lets the test pass", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		rec := &recordingTB{TB: s.T()}
		failpointtest.Inject(rec, registry, injectKey, failpointtest.MayNotFire())

		rec.finish()
		s.False(rec.failed)
	})

	s.Run("doesn't remove a failpoint that replaced it", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		rec := &recordingTB{TB: s.T()}
		failpointtest.Inject(rec, registry, injectKey, failpointtest.MayNotFire())
		replacement := failpoint.New(injectKey)
		registry.Set(replacement)

		rec.finish()
		s.Same(replacement, registry.Get(injectKey))
	})

	s.Run("fails the test for a nil registry", func(s *injectSuite) {
		rec := &recordingTB{TB: s.T()}
		done := make(chan struct{})
		go func() {
			defer close(done)
			failpointtest.Inject(rec, nil, otherKey)
		}()
		<-done
		s.True(rec.failed)
	})
}
