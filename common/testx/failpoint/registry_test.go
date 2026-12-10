package failpoint_test

import (
	"errors"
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

func (s *registrySuite) TestEverConfigured() {
	var absent *failpoint.Registry
	s.False(absent.EverConfigured())

	s.Run("registration", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.False(registry.EverConfigured())
		remove := registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
		s.True(registry.EverConfigured())
		remove()
		s.False(registry.Configured())
		s.True(registry.EverConfigured())
	})
	s.Run("rules", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{}))
		s.Error(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{}}}))
		s.False(registry.EverConfigured())

		set := failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   "test.switch",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
			}},
		}
		s.NoError(registry.SetRules(set))
		s.True(registry.EverConfigured())
		s.True(registry.ClearRules(set))
		s.False(registry.Configured())
		s.True(registry.EverConfigured())
	})
}

func (s *registrySuite) TestSetGetDelete() {
	matcher := tenant.Matches("acme")
	s.Run("sets, gets, replaces, and deletes registrations", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))

		fp1 := failpoint.New(testSwitch)
		fp2 := failpoint.New(testSwitch).On()
		registry.Set(fp1, failpoint.AnyScope)
		registry.Set(fp2, matcher)
		s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))
		s.Same(fp2, registry.Get(testSwitch, matcher))
		s.Nil(registry.Get(testSwitch, tenant.Matches("globex")))

		fp3 := failpoint.New(testSwitch).On()
		registry.Set(fp3, matcher)
		s.Same(fp3, registry.Get(testSwitch, matcher), "the same matcher replaces the registration")
		s.False(fp2.IsOn())

		registry.Delete(testSwitch, matcher)
		s.Nil(registry.Get(testSwitch, matcher))
		s.False(fp3.IsOn())
		s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))

		registry.Delete(testSwitch, failpoint.AnyScope)
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
	})

	s.Run("removes and disables its registration once", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		remove := registry.Set(fp, matcher)

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
		s.False(fp.IsOn())

		registry.Set(fp.On(), matcher)
		remove()
		s.Same(fp, registry.Get(testSwitch, matcher))
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	})

	s.Run("keeps a replacement registered and enabled", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		remove := registry.Set(failpoint.New(testSwitch), matcher)
		replacement := failpoint.New(testSwitch).On()
		registry.Set(replacement, matcher)

		remove()
		s.Same(replacement, registry.Get(testSwitch, matcher))
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	})

	s.Run("registering the same failpoint twice keeps the first cleanup valid", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		remove := registry.Set(fp, matcher)
		registry.Set(fp, matcher)
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
	})

	s.Run("removes only its matcher for a shared failpoint", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch)
		removeScoped := registry.Set(fp, matcher)
		removeUnscoped := registry.Set(fp, failpoint.AnyScope)

		removeScoped()
		s.Nil(registry.Get(testSwitch, matcher))
		s.Same(fp, registry.Get(testSwitch, failpoint.AnyScope))
		removeUnscoped()
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
	})

	s.Run("is configured while a failpoint or a rule set is installed", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.False(registry.Configured())
		remove := registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
		s.True(registry.Configured())
		set := failpoint.RuleSet{Rules: []failpoint.Rule{{
			Key: "test.switch", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}},
		}}}
		s.NoError(registry.SetRules(set))
		remove()
		s.True(registry.Configured())
		s.True(registry.ClearRules(set))
		s.False(registry.Configured())

		s.NoError(registry.SetRules(set))
		remove = registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{}))
		s.True(registry.Configured())
		remove()
		s.False(registry.Configured())
	})
}

func (s *registrySuite) TestLookupSpecificity() {
	for _, tc := range []struct {
		name      string
		matchers  [2]failpoint.Matcher
		wantFires [2]int64
	}{
		{
			name:      "a scoped match beats an earlier unscoped registration",
			matchers:  [2]failpoint.Matcher{failpoint.AnyScope, tenant.Matches("acme")},
			wantFires: [2]int64{0, 1},
		},
		{
			name:      "the first scoped match wins a tie",
			matchers:  [2]failpoint.Matcher{region.Matches("eu"), tenant.Matches("acme")},
			wantFires: [2]int64{1, 0},
		},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			first := failpoint.New(testSwitch).On()
			second := failpoint.New(testSwitch).On()
			registry.Set(first, tc.matchers[0])
			registry.Set(second, tc.matchers[1])

			s.True(testSwitch.Trip(registry, tenant.Is("acme"), region.Is("eu")))
			fires := [2]int64{first.TotalFires(), second.TotalFires()}
			s.Equal(tc.wantFires, fires)
		})
	}
}

func (s *registrySuite) TestSpentRegistrationFallsThrough() {
	for _, tc := range []struct {
		name     string
		register bool
	}{
		{
			name:     "AnyScope registration",
			register: true,
		},
		{
			name: "rule",
		},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			if tc.register {
				general := failpoint.New(testFault)
				general.Return(errBang)
				registry.Set(general, failpoint.AnyScope)
			} else {
				s.NoError(registry.SetRules(failpoint.RuleSet{
					Rules: []failpoint.Rule{
						{
							Key:                   failpoint.KeyPattern(testFault.Name()),
							ActivationProbability: 1,
							FireProbability:       1,
							Faults: []failpoint.Fault{
								{Errors: []error{errBang}},
							},
						},
					},
				}))
			}

			scoped := failpoint.New(testFault)
			registry.Set(scoped, tenant.Matches("acme"))
			ctx := s.Context()
			s.NoError(testFault.Fail(ctx, registry, tenant.Is("acme")), "a new handle exempts its scope")
			scoped.Return(errBoom, failpoint.Once)
			s.ErrorIs(testFault.Fail(ctx, registry, tenant.Is("acme")), errBoom)
			s.ErrorIs(testFault.Fail(ctx, registry, tenant.Is("acme")), errBang)
			scoped.Disable()
			s.NoError(testFault.Fail(ctx, registry, tenant.Is("acme")), "Disable exempts the scope again")
		})
	}

	s.Run("another execution spends the action during the predicate", func(s *registrySuite) {
		s.Synctest(func(s *registrySuite) {
			registry, general := registryWithFailpoint(testFault)
			general.Return(errBang)
			scoped := failpoint.New(testFault)
			registry.Set(scoped, tenant.Matches("acme"))
			checking := make(chan struct{})
			resume := make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			scoped.Return(errBoom, failpoint.Once, failpoint.When(func(arg string) bool {
				if arg == "first" {
					close(checking)
					<-resume
				}
				return arg != "skip"
			}))

			ctx := s.Context()
			result := make(chan error, 1)
			go func() { result <- testFault.FailWith(ctx, registry, "first", tenant.Is("acme")) }()
			<-checking
			s.NoError(testFault.FailWith(ctx, registry, "skip", tenant.Is("acme")))
			s.ErrorIs(testFault.FailWith(ctx, registry, "second", tenant.Is("acme")), errBoom)
			release()
			s.ErrorIs(s.Rcv(result), errBang)
		})
	})
}

// A switch and a fault key can have the same name. Each one only sees its own registration.
func (s *registrySuite) TestSwitchAndFaultWithSameName() {
	registry := failpoint.NewRegistry()
	// A switch with the same name as the fault key, turned on.
	switchKey := failpoint.UndeclaredSwitch(testFault.Name())
	switchFP := failpoint.New(switchKey).On()
	// The fault key is set to return an error.
	faultFP := failpoint.New(testFault)
	faultErr := errors.New("fault error")
	faultFP.Return(faultErr)
	registry.Set(switchFP, failpoint.AnyScope)
	registry.Set(faultFP, failpoint.AnyScope)

	// Each key finds its own failpoint.
	s.Same(switchFP, registry.Get(switchKey, failpoint.AnyScope))
	s.Same(faultFP, registry.Get(testFault, failpoint.AnyScope))
	// Trip uses the switch. Fail uses the fault key.
	s.True(switchKey.Trip(registry))
	s.ErrorIs(testFault.Fail(s.Context(), registry), faultErr)
	// Removing the switch does not affect the other kinds.
	registry.Delete(switchKey, failpoint.AnyScope)
	s.False(switchKey.Trip(registry))
	s.ErrorIs(testFault.Fail(s.Context(), registry), faultErr)
}

func (s *registrySuite) TestNeverExecuted() {
	// Other tests declare keys while this one runs, so it looks only at the keys that it knows.
	known := []string{testSwitch.Name(), scopeSwitch.Name(), testFault.Name()}
	never := func(registry *failpoint.Registry) []string {
		var names []string
		for _, key := range registry.NeverExecuted() {
			if slices.Contains(known, key.Name) {
				names = append(names, key.Name)
			}
		}
		return names
	}
	for _, tc := range []struct {
		name    string
		reached string
		execute func(*registrySuite, *failpoint.Registry)
	}{
		{"Trip without a registration", testSwitch.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.False(testSwitch.Trip(registry))
		}},
		{"Trip with an enabled registration", scopeSwitch.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			registry.Set(failpoint.New(scopeSwitch).On(), failpoint.AnyScope)
			s.ElementsMatch(known, never(registry))
			s.True(scopeSwitch.Trip(registry))
		}},
		{"Fail", testFault.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(testFault.Fail(s.Context(), registry))
		}},
		{"FailWith", testFault.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(testFault.FailWith(s.Context(), registry, "arg"))
		}},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			s.ElementsMatch(known, never(registry))

			tc.execute(s, registry)
			want := slices.DeleteFunc(slices.Clone(known), func(name string) bool { return name == tc.reached })
			s.ElementsMatch(want, never(registry))
		})
	}
}

func (s *registrySuite) TestReached() {
	registry := failpoint.NewRegistry()
	known := []string{
		testSwitch.Name(), testFault.Name(), testWrapper.Before().Name(), testWrapper.After().Name(), scopeSwitch.Name(),
	}
	never := func() []string {
		var names []string
		for _, key := range registry.NeverExecuted() {
			if slices.Contains(known, key.Name) {
				names = append(names, key.Name)
			}
		}
		return names
	}
	s.ElementsMatch(known, never())

	s.False(registry.Configured())
	registry.Reached(testWrapper)
	registry.ReachedKey(testSwitch)
	registry.ReachedKey(testFault)
	s.Equal([]string{scopeSwitch.Name()}, never())
	s.False(registry.EverConfigured())

	var absent *failpoint.Registry
	absent.Reached(testWrapper)
	absent.ReachedKey(testSwitch)
}

func (s *registrySuite) TestNonemptyRulesConfigureRegistry() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{}))
	s.False(registry.Configured())

	set := failpoint.RuleSet{Rules: []failpoint.Rule{{Key: "*", FireProbability: 1, Faults: []failpoint.Fault{{}}}}}
	s.NoError(registry.SetRules(set))
	s.True(registry.Configured())
	s.True(registry.ClearRules(set))
	s.False(registry.Configured())
}

func (s *registrySuite) TestSetRejectsNilAndEmptyKey() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.Panics(func() { registry.Set((*failpoint.SwitchFailpoint)(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.SwitchFailpoint), failpoint.AnyScope) })
	s.Panics(func() { registry.Set((*failpoint.Failpoint[string])(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.Failpoint[string]), failpoint.AnyScope) })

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
	s.Join(&wg)
	s.Same(fallback, registry.Get(testSwitch, failpoint.AnyScope))
	s.Nil(registry.Get(testSwitch, matcher))
}
