package failpoint_test

import (
	"sync"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type registrySuite struct {
	parallelsuite.Suite[*registrySuite]
}

func TestRegistrySuite(t *testing.T) {
	parallelsuite.Run(t, &registrySuite{})
}

func (s *registrySuite) TestSetGetDelete() {
	registry := failpoint.NewRegistry()
	matcher := tenant.Matches("t1")
	s.Nil(registry.Get(testSwitch, failpoint.AnyScope))

	fp1 := failpoint.New(testSwitch)
	fp2 := failpoint.New(testSwitch)
	registry.Set(fp1, failpoint.AnyScope)
	registry.Set(fp2, matcher)
	s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))
	s.Same(fp2, registry.Get(testSwitch, matcher))
	s.Nil(registry.Get(testSwitch, tenant.Matches("t2")))

	fp3 := failpoint.New(testSwitch)
	registry.Set(fp3, matcher)
	s.Same(fp3, registry.Get(testSwitch, matcher), "the same matcher replaces the registration")

	registry.Delete(testSwitch, matcher)
	s.Nil(registry.Get(testSwitch, matcher))
	s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))

	registry.Delete(testSwitch, failpoint.AnyScope)
	s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
}

func (s *registrySuite) TestSetRejectsNilAndEmptyKey() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.Panics(func() { registry.Set((*failpoint.SwitchFailpoint)(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set((*failpoint.Failpoint[int])(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.SwitchFailpoint), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.Failpoint[int]), failpoint.AnyScope) })

	// A zero key cannot affect a valid registration.
	registry.Delete(failpoint.Switch{}, failpoint.AnyScope)
	s.Nil(registry.Get(failpoint.Switch{}, failpoint.AnyScope))
	s.Same(fp, registry.Get(testSwitch, failpoint.AnyScope))
}

// TestConcurrentReadWrite fails under -race if Get or lookup (used by Trip) reads the failpoints
// without the lock. An unrelated entry stays registered so that readers get past the count check.
func (s *registrySuite) TestConcurrentReadWrite() {
	const iterations = 2000
	registry := failpoint.NewRegistry()
	registry.Set(failpoint.New(failpoint.UndeclaredSwitch("test.other")), failpoint.AnyScope)
	fp := failpoint.New(testSwitch)
	matcher := tenant.Matches("t1")

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range iterations {
				registry.Set(fp, matcher)
				registry.Delete(testSwitch, matcher)
			}
		})
		wg.Go(func() {
			for range iterations {
				_ = registry.Get(testSwitch, matcher)
			}
		})
		wg.Go(func() {
			for range iterations {
				_ = testSwitch.Trip(registry, tenant.Is("t1"))
			}
		})
	}
	wg.Wait()
}

func (s *registrySuite) TestNeverExecuted() {
	names := func(registry *failpoint.Registry) []string {
		var out []string
		for _, k := range registry.NeverExecuted() {
			out = append(out, k.Name)
		}
		return out
	}

	s.Run("executions of a registry without failpoints or rules count", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.False(registry.Configured())
		testSwitch.Trip(registry)
		s.NotContains(names(registry), "test.switch")
		s.Contains(names(registry), "scope.a")
	})

	s.Run("executions count whether or not they fire", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.*"}}}))
		s.True(registry.Configured())
		s.Contains(names(registry), "test.switch")
		s.Contains(names(registry), "scope.a")

		testSwitch.Trip(registry)
		s.NotContains(names(registry), "test.switch")
		s.Contains(names(registry), "scope.a")
	})

	s.Run("a failpoint configures the registry", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		registry.Set(failpoint.New(scopeSwitch), failpoint.AnyScope)
		s.True(registry.Configured())
		scopeSwitch.Trip(registry, tenant.Is("t1"))
		s.NotContains(names(registry), "scope.a")
		s.Contains(names(registry), "test.switch")
	})
}
