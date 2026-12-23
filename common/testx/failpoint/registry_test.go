package failpoint_test

import (
	"context"
	"errors"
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
		s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
	})

	s.Run("keeps a replacement registered and enabled", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		remove := registry.Set(failpoint.New(testSwitch), matcher)
		replacement := failpoint.New(testSwitch).On()
		registry.Set(replacement, matcher)

		remove()
		s.Same(replacement, registry.Get(testSwitch, matcher))
		s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
	})

	s.Run("registering the same failpoint twice keeps the first cleanup valid", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		remove := registry.Set(fp, matcher)
		registry.Set(fp, matcher)
		s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
	})

	s.Run("registering a handle twice panics", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch)
		registry.Set(fp, matcher)
		s.PanicsWithValue("failpoint: a handle can only be registered for one matcher", func() {
			registry.Set(fp, failpoint.AnyScope)
		})
		s.Same(fp, registry.Get(testSwitch, matcher))
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
	})

	s.Run("is configured while a failpoint or a rule set is installed", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		set := failpoint.RuleSet{Rules: []failpoint.Rule{{
			Key: "test.switch", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}},
		}}}

		// A new registry has nothing installed.
		s.False(registry.Configured())

		// A failpoint alone, or a rule set alone, is enough: each keeps it configured after the other is gone.
		remove := registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
		s.True(registry.Configured())
		removeRules, err := registry.InstallRules(set)
		s.NoError(err)
		remove()
		s.True(registry.Configured())

		// Only removing the last one, here the rule set that its owner clears, ends it.
		removeRules()
		s.False(registry.Configured())

		// The same in the other order: an empty rule set removes the rules, and then the failpoint is the last one.
		s.NoError(registry.SetRules(set))
		remove = registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{}))
		s.True(registry.Configured())
		remove()
		s.False(registry.Configured())
	})
}

func (s *registrySuite) TestCompareAndSet() {
	matcher := tenant.Matches("acme")
	s.Run("fills an empty slot and replaces a matching handle", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		original := failpoint.New(testSwitch).On()
		_, ok := registry.CompareAndSet(original, matcher, nil)
		s.True(ok)

		replacement := failpoint.New(testSwitch).On()
		remove, ok := registry.CompareAndSet(replacement, matcher, original)
		s.True(ok)
		s.Same(replacement, registry.Get(testSwitch, matcher))
		s.False(original.IsOn())

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
		s.False(replacement.IsOn())
	})

	for _, tc := range []struct {
		name     string
		expected failpoint.Handle
	}{
		{name: "rejects a mismatching handle", expected: failpoint.New(testSwitch)},
		{name: "rejects a nil expectation for an occupied slot"},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			original := failpoint.New(testSwitch).On()
			removeOriginal := registry.Set(original, matcher)

			remove, ok := registry.CompareAndSet(failpoint.New(testSwitch).On(), matcher, tc.expected)
			s.False(ok)
			s.Nil(remove)
			s.Same(original, registry.Get(testSwitch, matcher))
			s.True(original.IsOn())
			removeOriginal()
			s.Nil(registry.Get(testSwitch, matcher))
		})
	}

	s.Run("rejects a nonnil expectation for an empty slot", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch)
		remove, ok := registry.CompareAndSet(fp, matcher, fp)
		s.False(ok)
		s.Nil(remove)
		s.Nil(registry.Get(testSwitch, matcher))
	})

	s.Run("panics on FromCtx", func(s *registrySuite) {
		fp := failpoint.New(testSwitch)
		s.PanicsWithValue("failpoint: cannot register a failpoint on FromCtx", func() {
			failpoint.FromCtx.CompareAndSet(fp, matcher, nil)
		})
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

			s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme"), region.Is("eu")))
			fires := [2]int64{first.TotalFires(), second.TotalFires()}
			s.Equal(tc.wantFires, fires)
		})
	}
}

func (s *registrySuite) TestLookupRetriesAfterReplacement() {
	registry := failpoint.NewRegistry()
	checking, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	old := failpoint.New(testFault)
	old.Return(errBang, failpoint.When(func(string) bool {
		close(checking)
		<-resume
		return true
	}))
	registry.Set(old, failpoint.AnyScope)

	ctx := s.Context()
	result := make(chan error, 1)
	go func() { result <- testFault.FailWith(ctx, registry, "request") }()
	s.Rcv(checking)
	replacement := failpoint.New(testFault)
	replacement.Return(errBoom)
	registry.Set(replacement, failpoint.AnyScope)
	old.Return(errBang, failpoint.Once)
	release()
	s.ErrorIs(s.Rcv(result), errBoom)
	s.Zero(old.TotalFires())
}

func (s *registrySuite) TestConfiguredDuringHandoff() {
	registry := failpoint.NewRegistry()
	set := failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key: "test.switch", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}},
	}}}
	fp := failpoint.New(testSwitch)
	remove := registry.Set(fp, failpoint.AnyScope)
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	started, result := make(chan struct{}), make(chan bool, 1)
	go func() {
		close(started)
		for ctx.Err() == nil {
			if !registry.Configured() {
				result <- false
				return
			}
		}
		result <- true
	}()
	s.Rcv(started)
	for range 1000 {
		removeRules, err := registry.InstallRules(set)
		s.NoError(err)
		remove()
		remove = registry.Set(fp, failpoint.AnyScope)
		removeRules()
	}
	cancel()
	s.True(s.Rcv(result), "the registry always had rules, a registration, or both")
	remove()
	s.False(registry.Configured())
}

func (s *registrySuite) TestRegistrationFallsThrough() {
	s.Run("a spent registration", func(s *registrySuite) {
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
				s.NoError(testFault.Fail(s.Context(), registry, tenant.Is("acme")), "a new handle exempts its scope")
				scoped.Return(errBoom, failpoint.Once)
				s.ErrorIs(testFault.Fail(s.Context(), registry, tenant.Is("acme")), errBoom)
				s.ErrorIs(testFault.Fail(s.Context(), registry, tenant.Is("acme")), errBang)
				scoped.Disable()
				s.NoError(testFault.Fail(s.Context(), registry, tenant.Is("acme")), "Disable exempts the scope again")
				scoped.Return(errBoom)
				s.ErrorIs(testFault.Fail(s.Context(), registry, tenant.Is("acme")), errBoom)
			})
		}
	})

	s.Run("another execution spends the action during the predicate", func(s *registrySuite) {
		s.Synctest(func(s *registrySuite) {
			registry, general := registryWithFailpoint(s.T(), testFault)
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

			result := make(chan error, 1)
			s.Go(func(s *registrySuite) {
				s.Snd(result, testFault.FailWith(s.Context(), registry, "first", tenant.Is("acme")))
			})
			s.Rcv(checking)
			s.ErrorIs(testFault.FailWith(s.Context(), registry, "skip", tenant.Is("acme")), errBang, "a rejected execution falls through")
			s.ErrorIs(testFault.FailWith(s.Context(), registry, "second", tenant.Is("acme")), errBoom)
			release()
			s.ErrorIs(s.Rcv(result), errBang)
		})
	})

	s.Run("a When rejection", func(s *registrySuite) {
		registry, general := registryWithFailpoint(s.T(), testFault)
		general.Return(errBang)
		scoped := failpoint.New(testFault)
		registry.Set(scoped, tenant.Matches("acme"))
		scoped.Return(errBoom, failpoint.Once, failpoint.When(func(arg string) bool { return arg == "match" }))

		s.ErrorIs(testFault.FailWith(s.Context(), registry, "other", tenant.Is("acme")), errBang, "a registration that is less specific decides")
		s.Zero(scoped.TotalFires(), "a rejected execution is not a fire")
		s.ErrorIs(testFault.FailWith(s.Context(), registry, "match", tenant.Is("acme")), errBoom, "a rejected execution does not consume the one-shot")
		s.Equal(int64(1), scoped.TotalFires())
		s.ErrorIs(testFault.FailWith(s.Context(), registry, "match", tenant.Is("acme")), errBang, "the spent registration falls through too")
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
	s.True(switchKey.Trip(s.Context(), registry))
	s.ErrorIs(testFault.Fail(s.Context(), registry), faultErr)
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
				_ = testSwitch.Trip(s.Context(), registry, tenant.Is("acme"))
			}
		})
	}
	s.Join(&wg)
	s.Same(fallback, registry.Get(testSwitch, failpoint.AnyScope))
	s.Nil(registry.Get(testSwitch, matcher))
}
