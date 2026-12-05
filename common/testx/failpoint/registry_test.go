package failpoint_test

import (
	"slices"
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
	matcher := tenant.Matches("acme")
	s.Nil(registry.Get(testSwitch, failpoint.AnyScope))

	fp1 := failpoint.New(testSwitch)
	fp2 := failpoint.New(testSwitch)
	registry.Set(fp1, failpoint.AnyScope)
	registry.Set(fp2, matcher)
	s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))
	s.Same(fp2, registry.Get(testSwitch, matcher))
	s.Nil(registry.Get(failpoint.NewHookKey[int](testSwitch.Name()), matcher))
	s.Nil(registry.Get(testSwitch, tenant.Matches("globex")))

	fp3 := failpoint.New(testSwitch)
	registry.Set(fp3, matcher)
	s.Same(fp3, registry.Get(testSwitch, matcher), "the same matcher replaces the registration")

	registry.Delete(testSwitch, matcher)
	s.Nil(registry.Get(testSwitch, matcher))
	s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))

	registry.Delete(testSwitch, failpoint.AnyScope)
	s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
}

func (s *registrySuite) TestCompareAndDelete() {
	registry := failpoint.NewRegistry()
	matcher := tenant.Matches("acme")
	fp := failpoint.New(faultKey)
	other := failpoint.New(faultKey)
	registry.Set(fp, matcher)

	s.False(registry.CompareAndDelete(other, matcher))
	s.False(registry.CompareAndDelete(fp, failpoint.AnyScope))
	s.Same(fp, registry.Get(faultKey, matcher))
	s.True(registry.CompareAndDelete(fp, matcher))
	s.Nil(registry.Get(faultKey, matcher))
	s.False(registry.CompareAndDelete(fp, matcher))
}

func (s *registrySuite) TestUndeclaredKeyDoesNotConfigureRegistry() {
	registry := failpoint.NewRegistry()
	key := failpoint.NewHookKey[int]("test.internal")
	registry.Set(key.NewFailpoint(), failpoint.AnyScope)
	s.False(registry.Configured())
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

// The fallback keeps the same key visible to readers while writers replace and delete a matcher.
func (s *registrySuite) TestConcurrentReadWrite() {
	const iterations = 2000
	registry := failpoint.NewRegistry()
	fallback := failpoint.New(testSwitch)
	registry.Set(fallback, failpoint.AnyScope)
	fp := failpoint.New(testSwitch)
	replacement := failpoint.New(testSwitch)
	matcher := tenant.Matches("acme")

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range iterations {
				registry.Set(fp, matcher)
				registry.Set(replacement, matcher)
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
				_ = testSwitch.Trip(registry, tenant.Is("acme"))
			}
		})
	}
	s.WaitGroup(&wg)
	s.Same(fallback, registry.Get(testSwitch, failpoint.AnyScope))
	s.Nil(registry.Get(testSwitch, matcher))
}

func (s *registrySuite) TestNeverExecuted() {
	for _, tc := range []struct {
		name    string
		key     failpoint.AnyKey
		execute func(*registrySuite, *failpoint.Registry)
	}{
		{"Trip", testSwitch, func(s *registrySuite, registry *failpoint.Registry) {
			s.False(testSwitch.Trip(registry))
		}},
		{"registered Trip", scopeSwitch, func(s *registrySuite, registry *failpoint.Registry) {
			registry.Set(failpoint.New(scopeSwitch).On(), failpoint.AnyScope)
			s.Equal(failpoint.Keys(), registry.NeverExecuted())
			s.True(scopeSwitch.Trip(registry))
		}},
		{"Fail", faultKey, func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(faultKey.Fail(s.Context(), registry))
		}},
		{"FailWith", faultKey, func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(faultKey.FailWith(s.Context(), registry, "arg"))
		}},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			keys := failpoint.Keys()
			s.Equal(keys, registry.NeverExecuted())

			tc.execute(s, registry)

			want := slices.DeleteFunc(keys, func(key failpoint.KeyInfo) bool { return key.Name == tc.key.Name() })
			s.Equal(want, registry.NeverExecuted())
		})
	}
}

func (s *registrySuite) TestConfigured() {
	for _, tc := range []struct {
		name      string
		configure func(*registrySuite, *failpoint.Registry) func()
	}{
		{"registration", func(_ *registrySuite, registry *failpoint.Registry) func() {
			registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
			return func() { registry.Delete(testSwitch, failpoint.AnyScope) }
		}},
		{"rule", func(s *registrySuite, registry *failpoint.Registry) func() {
			set := failpoint.RuleSet{Rules: []failpoint.Rule{{Key: "test.*"}}}
			s.NoError(registry.SetRules(set))
			return func() { registry.ClearRules(set) }
		}},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			s.False(registry.Configured())
			remove := tc.configure(s, registry)
			s.True(registry.Configured())
			remove()
			s.True(registry.Configured())
		})
	}
}
