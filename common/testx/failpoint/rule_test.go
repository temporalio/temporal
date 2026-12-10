package failpoint_test

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type rulesSuite struct {
	parallelsuite.Suite[*rulesSuite]
}

func TestRulesSuite(t *testing.T) {
	parallelsuite.Run(t, &rulesSuite{})
}

// newRulesRegistry returns a registry with the rules set.
func (s *rulesSuite) newRulesRegistry(seed uint64, rules ...failpoint.Rule) *failpoint.Registry {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: seed, Rules: rules}))
	return registry
}

func (s *rulesSuite) TestClearRules() {
	always := failpoint.Rule{
		Key:                   "test.switch",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 1}},
	}
	set := failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{always}}

	s.Run("clears the rules that it is given", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, always)
		s.True(testSwitch.Trip(registry))
		s.True(registry.ClearRules(set))
		s.False(testSwitch.Trip(registry))
		s.False(registry.ClearRules(set), "nothing is left to clear")
	})

	s.Run("leaves rules that replaced them", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, always)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 2, Rules: []failpoint.Rule{always}}))
		s.False(registry.ClearRules(set), "the seed differs")
		s.True(testSwitch.Trip(registry))

		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:                   "*",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 1}},
		}}}))
		s.False(registry.ClearRules(set), "the rules differ")
		s.True(testSwitch.Trip(registry))
	})

	s.Run("does nothing for a registry without rules", func(s *rulesSuite) {
		s.False(failpoint.NewRegistry().ClearRules(set))
	})
}

func (s *rulesSuite) TestSetRulesValidates() {
	for _, tc := range []struct {
		name    string
		rule    failpoint.Rule
		wantErr string
	}{
		{name: "pattern", rule: failpoint.Rule{
			Key:    "test.*",
			Faults: []failpoint.Fault{{}},
		}},
		{name: "pattern that matches no key", rule: failpoint.Rule{
			Key:    "nothing.*",
			Faults: []failpoint.Fault{{}},
		}},
		{name: "declared key", rule: failpoint.Rule{
			Key:    "test.switch",
			Faults: []failpoint.Fault{{}},
		}},
		{name: "empty key", rule: failpoint.Rule{}, wantErr: "key must not be empty"},
		{name: "activation above 1", rule: failpoint.Rule{
			Key:                   "*",
			ActivationProbability: 1.5,
			Faults:                []failpoint.Fault{{}},
		}, wantErr: "probability 1.5"},
		{name: "negative probability", rule: failpoint.Rule{
			Key:    "*",
			Faults: []failpoint.Fault{{Probability: -0.1}},
		}, wantErr: "probability -0.1"},
		{name: "NaN probability", rule: failpoint.Rule{
			Key:    "*",
			Faults: []failpoint.Fault{{Probability: math.NaN()}},
		}, wantErr: "probability NaN"},
		{name: "no faults", rule: failpoint.Rule{
			Key:                   "*",
			ActivationProbability: 1,
		}, wantErr: "has no faults"},
		{name: "faults that add up to 1", rule: failpoint.Rule{
			Key:    "*",
			Faults: []failpoint.Fault{{Probability: 0.1}, {Probability: 0.2}, {Probability: 0.7}},
		}},
		{name: "faults that add up to more than 1", rule: failpoint.Rule{
			Key:    "*",
			Faults: []failpoint.Fault{{Probability: 0.6}, {Probability: 0.6}},
		}, wantErr: "add up to more than 1"},
		{
			name: "undeclared key",
			rule: failpoint.Rule{
				Key:    "test.swich",
				Faults: []failpoint.Fault{{}},
			},
			wantErr: `"test.swich" is not declared; declared keys: `,
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{tc.rule}})
			if tc.wantErr == "" {
				s.NoError(err)
				return
			}
			s.ErrorContains(err, tc.wantErr)
		})
	}

	s.Run("the error names the declared keys", func(s *rulesSuite) {
		err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:    "unknown",
			Faults: []failpoint.Fault{{}},
		}}})
		s.ErrorContains(err, "test.only, test.switch")
	})

	s.Run("duplicate key and scope", func(s *rulesSuite) {
		err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:    "a.*",
			Faults: []failpoint.Fault{{}},
		}, {
			Key:    "a.*",
			Faults: []failpoint.Fault{{}},
		}}})
		s.ErrorContains(err, `duplicate failpoint rule for key "a.*"`)

		s.NoError(failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:    "a.*",
			Scope:  tenant.Matches("acme"),
			Faults: []failpoint.Fault{{}},
		}, {
			Key:    "a.*",
			Faults: []failpoint.Fault{{}},
		}}}))
	})

	s.Run("a rule that an earlier rule decides first is an error", func(s *rulesSuite) {
		rule := func(key failpoint.KeyPattern, scope failpoint.Matcher) failpoint.Rule {
			return failpoint.Rule{
				Key:                   key,
				Scope:                 scope,
				ActivationProbability: 1,
				Faults:                []failpoint.Fault{{Probability: 1}},
			}
		}
		byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
		tenantAndRegion := byTenant.And(byRegion)
		for _, tc := range []struct {
			name    string
			rules   []failpoint.Rule
			wantErr string
		}{
			{
				name: "exact key after pattern",
				rules: []failpoint.Rule{
					rule("test.*", failpoint.AnyScope),
					rule("test.switch", failpoint.AnyScope),
				},
				wantErr: "never reached",
			},
			{
				name: "pattern after broader pattern",
				rules: []failpoint.Rule{
					rule("*", failpoint.AnyScope),
					rule("test.*", failpoint.AnyScope),
				},
				wantErr: "never reached",
			},
			{
				name: "same scope",
				rules: []failpoint.Rule{
					rule("test.*", tenantAndRegion),
					rule("test.switch", byRegion.And(byTenant)),
				},
				wantErr: "scope region=eu and tenant=acme is never reached",
			},
			{
				name: "earlier scope is a subset",
				rules: []failpoint.Rule{
					rule("test.*", byTenant),
					rule("test.switch", tenantAndRegion),
				},
				wantErr: "never reached",
			},
			{
				name: "earlier scope is a superset",
				rules: []failpoint.Rule{
					rule("test.*", tenantAndRegion),
					rule("test.switch", byTenant),
				},
				wantErr: "",
			},
			{
				name: "same tenant with different regions",
				rules: []failpoint.Rule{
					rule("test.*", tenantAndRegion),
					rule("test.switch", byTenant.And(region.Matches("us"))),
				},
				wantErr: "",
			},
			{
				name: "any scope before a scope",
				rules: []failpoint.Rule{
					rule("test.*", failpoint.AnyScope),
					rule("test.switch", tenantAndRegion),
				},
				wantErr: "never reached",
			},
			{
				name: "exact key before pattern",
				rules: []failpoint.Rule{
					rule("test.switch", failpoint.AnyScope),
					rule("test.*", failpoint.AnyScope),
				},
				wantErr: "",
			},
			{
				name: "scope before any scope",
				rules: []failpoint.Rule{
					rule("test.*", tenant.Matches("acme")),
					rule("test.switch", failpoint.AnyScope),
				},
				wantErr: "",
			},
			{
				name: "other scope",
				rules: []failpoint.Rule{
					rule("test.*", tenant.Matches("acme")),
					rule("test.switch", tenant.Matches("globex")),
				},
				wantErr: "",
			},
			{
				name: "other keys",
				rules: []failpoint.Rule{
					rule("other.*", failpoint.AnyScope),
					rule("test.switch", failpoint.AnyScope),
				},
				wantErr: "",
			},
		} {
			s.Run(tc.name, func(s *rulesSuite) {
				err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: tc.rules})
				if tc.wantErr == "" {
					s.NoError(err)
					return
				}
				s.ErrorContains(err, tc.wantErr)
			})
		}
	})

	s.Run("an invalid list changes nothing", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 1}},
		})
		s.Error(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:    "test.swich",
			Faults: []failpoint.Fault{{}},
		}}}))
		s.True(testSwitch.Trip(registry))
	})
}

func (s *rulesSuite) TestDraws() {
	s.Run("the fire sequence is a function of the seed", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "seq.*",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 0.5}},
		}
		names := []string{"seq.a", "seq.b", "seq.c"}
		run := func(seed uint64) map[string]string {
			registry := s.newRulesRegistry(seed, rule)
			got := map[string]string{}
			for _, name := range names {
				got[name] = sequence(registry, failpoint.UndeclaredSwitch(name), 32)
			}
			return got
		}

		// The exact fire sequences of seed 42.
		s.Equal(map[string]string{
			"seq.a": "10110010011001001100100100010100",
			"seq.b": "01010101100110010001011000011011",
			"seq.c": "01101010010011111011101111101000",
		}, run(42))
		first, again := run(42), run(42)
		s.Equal(first, again)
		s.NotEqual(first, run(43))
	})

	s.Run("activation is decided once per key and rule", func(s *rulesSuite) {
		registry := s.newRulesRegistry(7, failpoint.Rule{
			Key:                   "act.*",
			ActivationProbability: 0.5,
			Faults:                []failpoint.Fault{{Probability: 1}},
		})
		activated := 0
		for i := range 200 {
			// An activated key fires on every execution, and the others never do.
			got := sequence(registry, failpoint.UndeclaredSwitch(fmt.Sprintf("act.%d", i)), 3)
			s.Contains([]string{"000", "111"}, got)
			if got == "111" {
				activated++
			}
		}
		s.InDelta(100, activated, 25)
	})
}

func (s *rulesSuite) TestRulesDoNotApplyTo() {
	s.Run("a registered failpoint wins", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 1}},
		})
		s.True(testSwitch.Trip(registry))

		fp := failpoint.New(testSwitch)
		registry.Set(fp, failpoint.AnyScope)
		s.False(testSwitch.Trip(registry), "an off failpoint shadows the rule")
		fp.On()
		s.True(testSwitch.Trip(registry))
		fp.Disable()
		s.False(testSwitch.Trip(registry))
		s.EqualValues(1, fp.TotalFires())

		registry.Delete(testSwitch, failpoint.AnyScope)
		s.True(testSwitch.Trip(registry), "the rule applies again")

		registry.Set(failpoint.New(testSwitch), tenant.Matches("acme"))
		s.False(testSwitch.Trip(registry, tenant.Is("acme")))
		s.True(testSwitch.Trip(registry, tenant.Is("globex")), "a failpoint of another scope does not shadow the rule")
	})

	s.Run("only a rule that names an ExactOnly key fires it", func(s *rulesSuite) {
		always := failpoint.Rule{
			Key:                   "*",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 1}},
		}

		registry := s.newRulesRegistry(1, always)
		s.True(testSwitch.Trip(registry))
		s.False(exactOnlySwitch.Trip(registry), "a pattern does not match an ExactOnly key")
		s.False(failpoint.Switch{}.Trip(registry), "a pattern does not match a zero key")

		named := failpoint.Rule{
			Key:                   "test.only",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 1}},
		}
		registry = s.newRulesRegistry(1, always, named)
		s.True(testSwitch.Trip(registry))
		s.True(exactOnlySwitch.Trip(registry), "a rule that names the key fires it, even after a pattern")
	})
}

func (s *rulesSuite) TestScope() {
	rule := failpoint.Rule{
		Key:                   "scope.*",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 0.5}},
	}
	key := scopeSwitch

	s.Run("every scope has its own counter and the same sequence", func(s *rulesSuite) {
		registry := s.newRulesRegistry(5, rule)
		want := sequence(s.newRulesRegistry(5, rule), key, 24)
		s.Equal(want, sequence(registry, key, 24, tenant.Is("acme")))
		s.Equal(want, sequence(registry, key, 24, tenant.Is("globex")))
		s.Equal(want, sequence(registry, key, 24))
	})

	for _, tc := range []struct {
		name  string
		scope failpoint.Scope
	}{
		{
			name:  "scope order does not change the counter",
			scope: failpoint.Scope{region.Is("eu"), tenant.Is("acme")},
		},
		{
			name: "scope order does not change the counter with more than four values",
			scope: failpoint.Scope{
				region.Is("eu"), region.Is("us"), tenant.Is("acme"), tenant.Is("globex"), tenant.Is("initech"),
			},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			reversed := slices.Clone(tc.scope)
			slices.Reverse(reversed)
			wantReversed := slices.Clone(reversed)
			want := sequence(s.newRulesRegistry(5, rule), key, 24, tc.scope...)
			registry := s.newRulesRegistry(5, rule)
			first := sequence(registry, key, 10, tc.scope...)
			s.Equal(want, first+sequence(registry, key, 14, reversed...))
			s.Equal(wantReversed, reversed)
		})
	}

	s.Run("a scope matcher limits the rule", func(s *rulesSuite) {
		scoped := rule
		scoped.Scope = tenant.Matches("acme")
		registry := s.newRulesRegistry(5, scoped)
		s.Contains(sequence(registry, key, 24, tenant.Is("acme")), "1")
		s.Equal(strings.Repeat("0", 24), sequence(registry, key, 24, tenant.Is("globex")))
		s.Equal(strings.Repeat("0", 24), sequence(registry, key, 24))
	})

	s.Run("the first matching rule decides, even if it did not activate the key", func(s *rulesSuite) {
		registry := s.newRulesRegistry(5,
			failpoint.Rule{
				Key:                   "scope.a",
				ActivationProbability: 0,
				Faults:                []failpoint.Fault{{}},
			},
			failpoint.Rule{
				Key:                   "scope.*",
				ActivationProbability: 1,
				Faults:                []failpoint.Fault{{Probability: 1}},
			},
		)
		s.Equal("0000", sequence(registry, key, 4))
		s.Equal("1111", sequence(registry, failpoint.UndeclaredSwitch("scope.b"), 4))
	})

	s.Run("a rule for another scope does not decide", func(s *rulesSuite) {
		registry := s.newRulesRegistry(5,
			failpoint.Rule{
				Key:                   "scope.*",
				Scope:                 tenant.Matches("acme"),
				ActivationProbability: 0,
				Faults:                []failpoint.Fault{{}},
			},
			failpoint.Rule{
				Key:                   "scope.*",
				ActivationProbability: 1,
				Faults:                []failpoint.Fault{{Probability: 1}},
			},
		)
		s.Equal("0000", sequence(registry, key, 4, tenant.Is("acme")))
		s.Equal("1111", sequence(registry, key, 4, tenant.Is("globex")))
	})
}

func (s *rulesSuite) TestSetRulesKeepsStateOfUnchangedRules() {
	rule := failpoint.Rule{
		Key:                   "keep.*",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 0.5}},
	}
	other := failpoint.Rule{
		Key:                   "other.*",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 1}},
	}
	key := failpoint.UndeclaredSwitch("keep.a")
	whole := sequence(s.newRulesRegistry(9, rule), key, 24)

	s.Run("a list with the rule unchanged continues the sequence", func(s *rulesSuite) {
		registry := s.newRulesRegistry(9, rule)
		first := sequence(registry, key, 10)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{other, rule}}))
		s.Equal(whole, first+sequence(registry, key, 14))
	})

	s.Run("a changed rule starts over", func(s *rulesSuite) {
		registry := s.newRulesRegistry(9, rule)
		sequence(registry, key, 10)
		changed := rule
		changed.Faults = []failpoint.Fault{{Probability: 0.75}}
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{changed}}))
		s.Equal(sequence(s.newRulesRegistry(9, changed), key, 14), sequence(registry, key, 14))
	})

	s.Run("changing a matcher moves the rule to the new scope", func(s *rulesSuite) {
		scoped := rule
		scoped.Faults = []failpoint.Fault{{Probability: 1}}
		scoped.Scope = tenant.Matches("acme").And(region.Matches("eu"))
		registry := s.newRulesRegistry(9, scoped)
		s.True(key.Trip(registry, tenant.Is("acme"), region.Is("eu")))
		s.False(key.Trip(registry, tenant.Is("acme"), region.Is("us")))

		scoped.Scope = tenant.Matches("acme").And(region.Matches("us"))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{scoped}}))
		s.False(key.Trip(registry, tenant.Is("acme"), region.Is("eu")))
		s.True(key.Trip(registry, tenant.Is("acme"), region.Is("us")))
	})

	s.Run("reversing matcher conditions continues the sequence", func(s *rulesSuite) {
		scoped := rule
		scoped.Scope = tenant.Matches("acme").And(region.Matches("eu"))
		scope := failpoint.Scope{tenant.Is("acme"), region.Is("eu")}
		want := sequence(s.newRulesRegistry(9, scoped), key, 24, scope...)
		registry := s.newRulesRegistry(9, scoped)
		first := sequence(registry, key, 10, scope...)

		scoped.Scope = region.Matches("eu").And(tenant.Matches("acme"))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{scoped}}))
		s.Equal(want, first+sequence(registry, key, 14, scope...))
	})

	s.Run("a new seed starts over", func(s *rulesSuite) {
		registry := s.newRulesRegistry(9, rule)
		sequence(registry, key, 10)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 10, Rules: []failpoint.Rule{rule}}))
		s.Equal(sequence(s.newRulesRegistry(10, rule), key, 14), sequence(registry, key, 14))
	})

	s.Run("setting the same list again changes nothing, and no rules clears the list", func(s *rulesSuite) {
		registry := s.newRulesRegistry(9, rule)
		first := sequence(registry, key, 10)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{rule}}))
		s.Equal(whole, first+sequence(registry, key, 14))

		s.NoError(registry.SetRules(failpoint.RuleSet{}))
		s.Equal(strings.Repeat("0", 8), sequence(registry, key, 8))
	})
}

// TestConcurrentExecutions fails under -race if the hit path shares state without synchronization.
// The execution numbers are handed out atomically, so the executions that fire in total are those
// of the numbers 1..N whatever the interleaving.
func (s *rulesSuite) TestConcurrentExecutions() {
	const (
		goroutines = 8
		executions = 500
		total      = goroutines * executions
	)
	rule := failpoint.Rule{
		Key:                   "conc.*",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 0.5}},
	}
	key := failpoint.UndeclaredSwitch("conc.a")
	want := strings.Count(sequence(s.newRulesRegistry(3, rule), key, total), "1")

	registry := s.newRulesRegistry(3, rule)
	var fired atomic.Int64
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for range executions {
				if key.Trip(registry) {
					fired.Add(1)
				}
			}
		})
	}
	// Publishing lists that keep the rule unchanged, and registering failpoints of other keys,
	// races with the executions and keeps the counters.
	other := failpoint.Rule{
		Key:                   "other.*",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 1}},
	}
	setErr := make(chan error, 1)
	wg.Go(func() {
		defer close(setErr)
		for i := range 200 {
			rules := []failpoint.Rule{rule}
			if i%2 == 0 {
				rules = []failpoint.Rule{other, rule}
			}
			if err := registry.SetRules(failpoint.RuleSet{Seed: 3, Rules: rules}); err != nil {
				setErr <- err
				return
			}
			registry.Set(failpoint.New(failpoint.UndeclaredSwitch("conc.other")), failpoint.AnyScope)
		}
	})
	s.WaitGroup(&wg)
	s.NoError(<-setErr)
	s.EqualValues(want, fired.Load())
}

// sequence returns which of the first n executions of key in scope fire, as a string of 0 and 1.
func sequence(registry *failpoint.Registry, key failpoint.Switch, n int, scope ...failpoint.ScopeValue) string {
	var b strings.Builder
	for range n {
		if key.Trip(registry, scope...) {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	}
	return b.String()
}

// Not in rulesSuite because testing.AllocsPerRun cannot run in parallel with other tests.
//
//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestRuleExecutionDoesNotAllocate(t *testing.T) {
	registry := failpoint.NewRegistry()
	require.NoError(t, registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{
		{
			Key:                   "alloc.hit.*",
			ActivationProbability: 1,
			Faults:                []failpoint.Fault{{Probability: 0.5}},
		},
	}}))
	hit := failpoint.UndeclaredSwitch("alloc.hit.a")
	miss := failpoint.UndeclaredSwitch("alloc.miss.a")
	for _, key := range []failpoint.Switch{hit, miss} {
		t.Run(key.Name(), func(t *testing.T) {
			_ = key.Trip(registry, tenant.Is("acme"), region.Is("eu")) // Creates the state.
			allocs := testing.AllocsPerRun(100, func() {
				_ = key.Trip(registry, tenant.Is("acme"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}

// Past the cap, new scopes share one counter, so the decisions of any of them are those of a single scope
// that runs all their executions in turn.
func (s *rulesSuite) TestScopesBeyondTheCapShareOneCounter() {
	rule := failpoint.Rule{
		Key:                   "scope.a",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 0.5}},
	}
	registry := s.newRulesRegistry(9, rule)
	for i := range failpoint.MaxScopes {
		scopeSwitch.Trip(registry, tenant.Is(fmt.Sprintf("early-%d", i)))
	}

	reference := s.newRulesRegistry(9, rule)
	for i := range 200 {
		s.Equal(scopeSwitch.Trip(reference, tenant.Is("only")), scopeSwitch.Trip(registry, tenant.Is(fmt.Sprintf("late-%d", i))), "execution %d", i+1)
	}
}

// Scopes that find one slot left under the cap must not all get a counter of their own: one gets it
// and the others share the overflow counter, so the executions that they number are those of one
// dedicated counter and of one shared by two scopes, whatever the order they arrive in.
func (s *rulesSuite) TestConcurrentAdmissionAtTheCap() {
	const executions = 40
	rule := failpoint.Rule{
		Key:                   "scope.a",
		ActivationProbability: 1,
		Faults:                []failpoint.Fault{{Probability: 0.5}},
	}
	tripped := func(registry *failpoint.Registry, scope string, n int) int {
		count := 0
		for range n {
			if scopeSwitch.Trip(registry, tenant.Is(scope)) {
				count++
			}
		}
		return count
	}
	reference := s.newRulesRegistry(9, rule)
	one, two := tripped(reference, "only", executions), tripped(s.newRulesRegistry(9, rule), "only", 2*executions)
	s.NotEqual(2*one, two, "the seed must tell one counter of 2n executions from two of n")
	want := one + two

	for round := range 20 {
		registry := s.newRulesRegistry(9, rule)
		for i := range failpoint.MaxScopes - 1 {
			scopeSwitch.Trip(registry, tenant.Is(fmt.Sprintf("early-%d", i)))
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		counts := make([]int, 3)
		for i := range counts {
			wg.Go(func() {
				<-start
				counts[i] = tripped(registry, fmt.Sprintf("late-%d", i), executions)
			})
		}
		close(start)
		wg.Wait()
		s.Equal(want, counts[0]+counts[1]+counts[2], "round %d", round)
	}
}

// The faults of a rule are the bands of one mixture, so two switch faults decide as one fault that
// has the sum of their probabilities.
func (s *rulesSuite) TestSwitchFaultsAreBandsOfOneMixture() {
	rule := func(faults ...failpoint.Fault) failpoint.Rule {
		return failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			Faults:                faults,
		}
	}
	bands := sequence(s.newRulesRegistry(7, rule(failpoint.Fault{Probability: 0.25}, failpoint.Fault{Probability: 0.25})), testSwitch, 200)
	whole := sequence(s.newRulesRegistry(7, rule(failpoint.Fault{Probability: 0.5})), testSwitch, 200)
	s.Equal(whole, bands)
}
