package failpointtest_test

import (
	"errors"
	"fmt"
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
	errors   []string
	logs     []string
	cleanups []func()
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.failed = true
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Logf(format string, args ...any) {
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fatal(...any) {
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
	injectKey = failpoint.NewSwitch("failpointtest.inject", "test key")
	otherKey  = failpoint.NewSwitch("failpointtest.other", "test key")
	faultKey  = failpoint.NewFaultKey("failpointtest.fault", "test key")
	tenant    = failpoint.NewDimension("tenant")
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
		s.Same(fp, registry.Get(injectKey, failpoint.AnyScope))
		fp.On()
		s.True(injectKey.Trip(registry))

		rec.finish()
		s.Nil(registry.Get(injectKey, failpoint.AnyScope))
		s.False(injectKey.Trip(registry))
		s.False(rec.failed)
	})

	s.Run("injects a fault key and releases a held execution when the test ends", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		rec := &recordingTB{TB: s.T()}
		fp := failpointtest.Inject(rec, registry, faultKey, failpointtest.Scoped(tenant.Matches("acme")))
		injected := errors.New("injected")
		fp.Return(injected)
		s.NoError(faultKey.Fail(s.Context(), registry, tenant.Is("globex")))
		s.ErrorIs(faultKey.Fail(s.Context(), registry, tenant.Is("acme")), injected)

		fp.Block()
		done := make(chan error, 1)
		go func() {
			done <- faultKey.Fail(s.Context(), registry, tenant.Is("acme"))
		}()
		s.NoError(fp.Wait(s.Context()))

		rec.finish()
		s.NoError(s.Rcv(done))
		s.False(rec.failed)
	})

	s.Run("Scoped limits the failpoint to all supplied matchers", func(s *injectSuite) {
		region := failpoint.NewDimension("region")
		byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
		options := []failpointtest.Option{failpointtest.Scoped(byTenant), failpointtest.Scoped(byRegion)}
		for _, tc := range []struct {
			name    string
			options []failpointtest.Option
			matcher failpoint.Matcher
		}{
			{"one option", options[:1], byTenant},
			{"two options", options, byTenant.And(byRegion)},
		} {
			s.Run(tc.name, func(s *injectSuite) {
				registry := failpoint.NewRegistry()
				rec := &recordingTB{TB: s.T()}
				fp := failpointtest.Inject(rec, registry, injectKey, tc.options...).On()
				s.Same(fp, registry.Get(injectKey, tc.matcher))
				s.True(injectKey.Trip(registry, tenant.Is("acme"), region.Is("eu")))
				s.False(injectKey.Trip(registry, tenant.Is("globex"), region.Is("eu")))

				rec.finish()
				s.Nil(registry.Get(injectKey, tc.matcher))
				s.False(rec.failed)
			})
		}
	})

	s.Run("injects a value for a hook key", func(s *injectSuite) {
		registry := failpoint.NewRegistry()
		key := failpoint.NewHookKey[int]("failpointtest.hook")
		failpointtest.Inject(s.T(), registry, key, failpointtest.Scoped(tenant.Matches("acme"))).Return(42)

		value, ok := key.ExecuteWith(registry, nil, tenant.Is("acme"))
		s.True(ok)
		s.Equal(42, value)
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
		registry.Set(replacement, failpoint.AnyScope)

		rec.finish()
		s.Same(replacement, registry.Get(injectKey, failpoint.AnyScope))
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

	s.Run("the error of a failpoint that never fired names the scopes that the key ran in", func(s *injectSuite) {
		manyTenants := make([]failpoint.ScopeValue, 9)
		for i := range manyTenants {
			manyTenants[i] = tenant.Is(fmt.Sprintf("o%d", i))
		}
		for _, tc := range []struct {
			name       string
			mayNotFire bool
			execute    []failpoint.ScopeValue
			wantMsg    string
		}{
			{
				name:    "the failpoint never fired and the key ran in another scope",
				execute: []failpoint.ScopeValue{tenant.Is("globex")},
				wantMsg: "failpoint failpointtest.inject was injected but never fired; check its key and scope\n" +
					"  want  tenant=acme\n" +
					"  got   tenant=globex",
			},
			{
				name: "the key never ran outside the scope",
				wantMsg: "failpoint failpointtest.inject was injected but never fired; check its key and scope\n" +
					"  want  tenant=acme\n" +
					"  got   (no execution with another scope was seen)",
			},
			{
				name:       "MayNotFire logs instead of failing",
				mayNotFire: true,
				execute:    []failpoint.ScopeValue{tenant.Is("globex")},
				wantMsg: "failpoint failpointtest.inject was injected and never fired\n" +
					"  want  tenant=acme\n" +
					"  got   tenant=globex",
			},
			{
				name:    "several scopes are listed under got",
				execute: []failpoint.ScopeValue{tenant.Is("globex"), tenant.Is("initech"), tenant.Is("globex")},
				wantMsg: "failpoint failpointtest.inject was injected but never fired; check its key and scope\n" +
					"  want  tenant=acme\n" +
					"  got   tenant=globex\n" +
					"        tenant=initech",
			},
			{
				name:    "more than 8 scopes say that only the first are shown",
				execute: manyTenants,
				wantMsg: "failpoint failpointtest.inject was injected but never fired; check its key and scope\n" +
					"  want  tenant=acme\n" +
					"  got   tenant=o0\n        tenant=o1\n        tenant=o2\n        tenant=o3\n" +
					"        tenant=o4\n        tenant=o5\n        tenant=o6\n        tenant=o7\n" +
					"        (only the first 8 distinct scopes are shown)",
			},
		} {
			s.Run(tc.name, func(s *injectSuite) {
				registry := failpoint.NewRegistry()
				rec := &recordingTB{TB: s.T()}
				opts := []failpointtest.Option{failpointtest.Scoped(tenant.Matches("acme"))}
				if tc.mayNotFire {
					opts = append(opts, failpointtest.MayNotFire())
				}
				failpointtest.Inject(rec, registry, injectKey, opts...).On()
				for _, value := range tc.execute {
					injectKey.Trip(registry, value)
				}

				rec.finish()
				if tc.mayNotFire {
					s.False(rec.failed)
					s.Equal([]string{tc.wantMsg}, rec.logs)
					return
				}
				s.True(rec.failed)
				s.Equal([]string{tc.wantMsg}, rec.errors)
			})
		}
	})
}
