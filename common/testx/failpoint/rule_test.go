package failpoint_test

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type rulesSuite struct {
	parallelsuite.Suite[*rulesSuite]
}

var delayNoChaos = failpoint.NewKey[time.Duration]("delayrule.nochaos", "A delay key excluded from chaos.", failpoint.NoChaos)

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
	always := failpoint.Rule{Key: "test.switch", ActivationProbability: 1, Probability: 1}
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

		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "*", ActivationProbability: 1, Probability: 1}}}))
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
		{name: "pattern", rule: failpoint.Rule{Key: "test.*"}},
		{name: "pattern that matches no key", rule: failpoint.Rule{Key: "nothing.*"}},
		{name: "declared key", rule: failpoint.Rule{Key: "test.switch"}},
		{name: "empty key", rule: failpoint.Rule{}, wantErr: "key must not be empty"},
		{name: "activation above 1", rule: failpoint.Rule{Key: "*", ActivationProbability: 1.5}, wantErr: "probability 1.5"},
		{name: "negative probability", rule: failpoint.Rule{Key: "*", Probability: -0.1}, wantErr: "probability -0.1"},
		{name: "NaN probability", rule: failpoint.Rule{Key: "*", Probability: math.NaN()}, wantErr: "probability NaN"},
		{
			name:    "undeclared key",
			rule:    failpoint.Rule{Key: "test.swich"},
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
		err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "unknown"}}})
		s.ErrorContains(err, "test.only, test.switch")
	})

	s.Run("duplicate key and scope", func(s *rulesSuite) {
		err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "a.*"}, {Key: "a.*"}}})
		s.ErrorContains(err, `duplicate failpoint rule for key "a.*"`)

		s.NoError(failpoint.NewRegistry().SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "a.*", Scope: tenant.Matches("acme")}, {Key: "a.*"}}}))
	})

	s.Run("a rule that an earlier rule decides first is an error", func(s *rulesSuite) {
		rule := func(key failpoint.KeyPattern, scope failpoint.Matcher) failpoint.Rule {
			return failpoint.Rule{Key: key, Scope: scope, ActivationProbability: 1, Probability: 1}
		}
		for _, tc := range []struct {
			name    string
			rules   []failpoint.Rule
			wantErr string
		}{
			{"exact key after pattern", []failpoint.Rule{rule("test.*", failpoint.AnyScope), rule("test.switch", failpoint.AnyScope)}, "never reached"},
			{"pattern after broader pattern", []failpoint.Rule{rule("*", failpoint.AnyScope), rule("test.*", failpoint.AnyScope)}, "never reached"},
			{"same scope", []failpoint.Rule{rule("test.*", tenant.Matches("a")), rule("test.switch", tenant.Matches("a"))}, "never reached"},
			{"subset of the scope", []failpoint.Rule{rule("test.*", tenant.Matches("a")), rule("test.switch", tenant.Matches("a").And(region.Matches("eu")))}, "never reached"},
			{"superset of the scope", []failpoint.Rule{rule("test.*", tenant.Matches("a").And(region.Matches("eu"))), rule("test.switch", tenant.Matches("a"))}, ""},
			{"overlapping scopes", []failpoint.Rule{rule("test.*", tenant.Matches("a").And(region.Matches("eu"))), rule("test.switch", tenant.Matches("a").And(region.Matches("us")))}, ""},
			{"same region and different tenants", []failpoint.Rule{rule("test.*", tenant.Matches("a").And(region.Matches("eu"))), rule("test.switch", tenant.Matches("b").And(region.Matches("eu")))}, ""},
			{"any scope before a scope", []failpoint.Rule{rule("test.*", failpoint.AnyScope), rule("test.switch", tenant.Matches("a"))}, "never reached"},
			{"exact key before pattern", []failpoint.Rule{rule("test.switch", failpoint.AnyScope), rule("test.*", failpoint.AnyScope)}, ""},
			{"scope before any scope", []failpoint.Rule{rule("test.*", tenant.Matches("a")), rule("test.switch", failpoint.AnyScope)}, ""},
			{"other scope", []failpoint.Rule{rule("test.*", tenant.Matches("a")), rule("test.switch", tenant.Matches("b"))}, ""},
			{"other keys", []failpoint.Rule{rule("other.*", failpoint.AnyScope), rule("test.switch", failpoint.AnyScope)}, ""},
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
		registry := s.newRulesRegistry(1, failpoint.Rule{Key: "test.switch", ActivationProbability: 1, Probability: 1})
		s.Error(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.swich"}}}))
		s.True(testSwitch.Trip(registry))
	})
}

func (s *rulesSuite) TestDraws() {
	s.Run("the fire sequence is a function of the seed", func(s *rulesSuite) {
		rule := failpoint.Rule{Key: "seq.*", ActivationProbability: 1, Probability: 0.5}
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
		registry := s.newRulesRegistry(7, failpoint.Rule{Key: "act.*", ActivationProbability: 0.5, Probability: 1})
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

func (s *rulesSuite) TestDelayValidation() {
	span := &failpoint.DelayRange{Max: time.Second}
	delay := failpoint.Rule{Key: failpoint.KeyPattern(delayKey.Name()), Delay: span}
	pattern := failpoint.Rule{Key: "delayrule.*", Delay: span}
	for _, tc := range []struct {
		name  string
		rules []failpoint.Rule
		err   string
	}{
		{"negative minimum", []failpoint.Rule{{Key: "*", Delay: &failpoint.DelayRange{Min: -1, Max: 1}}}, "minimum must be nonnegative"},
		{"zero maximum", []failpoint.Rule{{Key: "*", Delay: &failpoint.DelayRange{}}}, "maximum must be positive"},
		{"reversed range", []failpoint.Rule{{Key: "*", Delay: &failpoint.DelayRange{Min: 2, Max: 1}}}, "maximum must be at least the minimum"},
		{"mixed with errors", []failpoint.Rule{{Key: "*", Delay: span, Errors: []failpoint.ErrorChoice{{Err: errBoom}}}}, "cannot combine Delay with Errors"},
		{"delay on switch", []failpoint.Rule{{Key: "test.switch", Delay: span}}, "fires only time.Duration keys"},
		{"delay on error", []failpoint.Rule{{Key: "errrule.a", Delay: span}}, "fires only time.Duration keys"},
		{"delay on other value", []failpoint.Rule{{Key: "test.int", Delay: span}}, "fires only time.Duration keys"},
		{"switch on delay", []failpoint.Rule{{Key: delay.Key}}, "fires only switches"},
		{"error on delay", []failpoint.Rule{errorRule(delay.Key, failpoint.ErrorChoice{Err: errBoom})}, "fires only error keys"},
		{"explicit NoChaos key", []failpoint.Rule{{Key: failpoint.KeyPattern(delayNoChaos.Name()), Delay: span}}, "NoChaos"},
		{"duplicate", []failpoint.Rule{delay, delay}, "duplicate"},
		{"shadowed", []failpoint.Rule{pattern, delay}, "never reached"},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.ErrorContains(failpoint.NewRegistry().SetRules(failpoint.RuleSet{Rules: tc.rules}), tc.err)
		})
	}
}

func (s *rulesSuite) TestDelayKinds() {
	delay := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1, Delay: &failpoint.DelayRange{Min: 1, Max: 1}}
	switchRule := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1}
	errRule := errorRule("*", failpoint.ErrorChoice{Err: errBoom, Probability: 1})

	registry := s.newRulesRegistry(1, switchRule, errRule)
	got, ok := delayKey.Execute(registry)
	s.False(ok)
	s.Zero(got)

	registry = s.newRulesRegistry(1, delay)
	s.False(testSwitch.Trip(registry))
	_, ok = errRuleA.Execute(registry)
	s.False(ok)
	_, ok = delayNoChaos.Execute(registry)
	s.False(ok)

	registry = s.newRulesRegistry(1, switchRule, errRule, delay)
	got, ok = delayKey.Execute(registry)
	s.True(ok)
	s.Equal(time.Nanosecond, got)
}

func (s *rulesSuite) TestDelayDraws() {
	rule := failpoint.Rule{
		Key: failpoint.KeyPattern(delayKey.Name()), ActivationProbability: 1, Probability: 0.5,
		Delay: &failpoint.DelayRange{Max: 2},
	}
	const miss = -time.Nanosecond
	run := func(registry *failpoint.Registry, n int) []time.Duration {
		results := make([]time.Duration, n)
		for i := range results {
			duration, ok := delayKey.Execute(registry)
			if !ok {
				s.Zero(duration)
				results[i] = miss
				continue
			}
			s.GreaterOrEqual(duration, time.Duration(0))
			s.LessOrEqual(duration, 2*time.Nanosecond)
			results[i] = duration
		}
		return results
	}
	want := run(s.newRulesRegistry(42, rule), 64)
	for _, d := range []time.Duration{miss, 0, 1, 2} {
		s.Contains(want, d)
	}
	s.NotEqual(want, run(s.newRulesRegistry(43, rule), 64))

	registry := s.newRulesRegistry(42, rule)
	got := run(registry, 16)
	rule.Delay = new(*rule.Delay)
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 42, Rules: []failpoint.Rule{rule}}))
	s.Equal(want, append(got, run(registry, 48)...))

	rule.ActivationProbability = 0
	for _, d := range run(s.newRulesRegistry(42, rule), 16) {
		s.Equal(miss, d)
	}
}

func (s *rulesSuite) TestDelayRegistrationOverridesRule() {
	span := &failpoint.DelayRange{Min: 1, Max: 1}
	rule := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1, Delay: span}
	registry := s.newRulesRegistry(1, rule)
	*span = failpoint.DelayRange{Min: 2, Max: 2}
	delay, ok := delayKey.Execute(registry)
	s.True(ok)
	s.Equal(time.Nanosecond, delay)
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
	delay, ok = delayKey.Execute(registry)
	s.True(ok)
	s.Equal(2*time.Nanosecond, delay)

	fp := delayKey.NewFailpoint()
	registry.Set(fp, failpoint.AnyScope)
	fp.Return(3 * time.Nanosecond)
	delay, ok = delayKey.Execute(registry)
	s.True(ok)
	s.Equal(3*time.Nanosecond, delay)
	fp.Disable()
	delay, ok = delayKey.Execute(registry)
	s.False(ok)
	s.Zero(delay)
}

func (s *rulesSuite) TestRulesDoNotApplyTo() {
	s.Run("a registered failpoint wins", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, failpoint.Rule{Key: "test.switch", ActivationProbability: 1, Probability: 1})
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

	s.Run("a pattern never matches a NoChaos key", func(s *rulesSuite) {
		always := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1}

		registry := s.newRulesRegistry(1, always)
		s.True(testSwitch.Trip(registry))
		s.False(noChaosSwitch.Trip(registry), "a pattern does not match a NoChaos key")
		s.False(failpoint.Switch{}.Trip(registry), "a pattern does not match a zero key")

		registry = failpoint.NewRegistry()
		s.ErrorContains(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.only", ActivationProbability: 1, Probability: 1}}}), "NoChaos")
	})

	s.Run("a pattern does not touch other keys", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1})
		_, ok := errorKey.Execute(registry)
		s.False(ok)
		s.True(testSwitch.Trip(registry))
	})

	s.Run("a rule cannot name another key", func(s *rulesSuite) {
		registry := failpoint.NewRegistry()
		s.ErrorContains(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.int", Probability: 1}}}), "not a switch")
	})
}

func (s *rulesSuite) TestScope() {
	rule := failpoint.Rule{Key: "scope.*", ActivationProbability: 1, Probability: 0.5}
	key := scopeSwitch

	s.Run("every scope has its own counter and the same sequence", func(s *rulesSuite) {
		registry := s.newRulesRegistry(5, rule)
		want := sequence(s.newRulesRegistry(5, rule), key, 24)
		s.Equal(want, sequence(registry, key, 24, tenant.Is("acme")))
		s.Equal(want, sequence(registry, key, 24, tenant.Is("globex")))
		s.Equal(want, sequence(registry, key, 24))
	})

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
			failpoint.Rule{Key: "scope.a", ActivationProbability: 0},
			failpoint.Rule{Key: "scope.*", ActivationProbability: 1, Probability: 1},
		)
		s.Equal("0000", sequence(registry, key, 4))
		s.Equal("1111", sequence(registry, failpoint.UndeclaredSwitch("scope.b"), 4))
	})

	s.Run("a rule for another scope does not decide", func(s *rulesSuite) {
		registry := s.newRulesRegistry(5,
			failpoint.Rule{Key: "scope.*", Scope: tenant.Matches("acme"), ActivationProbability: 0},
			failpoint.Rule{Key: "scope.*", ActivationProbability: 1, Probability: 1},
		)
		s.Equal("0000", sequence(registry, key, 4, tenant.Is("acme")))
		s.Equal("1111", sequence(registry, key, 4, tenant.Is("globex")))
	})
}

func (s *rulesSuite) TestSetRulesKeepsStateOfUnchangedRules() {
	rule := failpoint.Rule{Key: "keep.*", ActivationProbability: 1, Probability: 0.5}
	other := failpoint.Rule{Key: "other.*", ActivationProbability: 1, Probability: 1}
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
		changed.Probability = 0.75
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{changed}}))
		s.Equal(sequence(s.newRulesRegistry(9, changed), key, 14), sequence(registry, key, 14))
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
	rule := failpoint.Rule{Key: "conc.*", ActivationProbability: 1, Probability: 0.5}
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
	other := failpoint.Rule{Key: "other.*", ActivationProbability: 1, Probability: 1}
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
		{Key: "alloc.hit.*", ActivationProbability: 1, Probability: 0.5},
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
