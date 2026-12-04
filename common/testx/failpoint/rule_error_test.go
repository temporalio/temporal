package failpoint_test

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

var (
	errRuleA       = failpoint.NewKey[error]("errrule.a", "test key")
	errRuleB       = failpoint.NewKey[error]("errrule.b", "test key")
	errRuleNoChaos = failpoint.NewKey[error]("errrule.nochaos", "test key", failpoint.NoChaos)

	errBoom = errors.New("boom")
	errBang = errors.New("bang")
)

type errorRulesSuite struct {
	parallelsuite.Suite[*errorRulesSuite]
}

type errorWithPayload struct{ payload any }

func (errorWithPayload) Error() string { return "error with payload" }

type zeroLengthArrayError [0]struct{ Data []byte }

func (zeroLengthArrayError) Error() string { return "zero-length array error" }

func TestErrorRulesSuite(t *testing.T) {
	parallelsuite.Run(t, &errorRulesSuite{})
}

func (s *errorRulesSuite) errSequence(registry *failpoint.Registry, key failpoint.Key[error], n int, scope ...failpoint.ScopeValue) string {
	s.T().Helper()
	var b strings.Builder
	for i := range n {
		err, ok := key.Execute(registry, scope...)
		switch err {
		case errBoom:
			s.True(ok, "execution %d returned %v", i+1, err)
			b.WriteByte('b')
		case errBang:
			s.True(ok, "execution %d returned %v", i+1, err)
			b.WriteByte('g')
		case nil:
			s.False(ok, "execution %d returned no error", i+1)
			b.WriteByte('-')
		default:
			s.FailNow("unexpected error", "execution %d returned %v", i+1, err)
		}
	}
	return b.String()
}

func errorRule(key failpoint.KeyPattern, choices ...failpoint.ErrorChoice) failpoint.Rule {
	return failpoint.Rule{Key: key, ActivationProbability: 1, Errors: choices}
}

func (s *errorRulesSuite) setRules(seed uint64, rules ...failpoint.Rule) (*failpoint.Registry, error) {
	registry := failpoint.NewRegistry()
	return registry, registry.SetRules(failpoint.RuleSet{Seed: seed, Rules: rules})
}

func (s *errorRulesSuite) TestValidation() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 0.5}
	for _, tc := range []struct {
		name    string
		rule    failpoint.Rule
		wantErr string
	}{
		{name: "error rule on an error key", rule: errorRule("errrule.a", boom)},
		{
			name: "error rule on a NoChaos key",
			rule: errorRule("errrule.nochaos", boom), wantErr: "NoChaos",
		},
		{
			name: "error rule on a switch key",
			rule: errorRule("test.switch", boom), wantErr: "is a switch; a rule with Errors fires only error keys",
		},
		{
			name: "switch rule on an error key",
			rule: failpoint.Rule{Key: "errrule.a", Probability: 1}, wantErr: "is an error key; a rule without Errors fires only switches",
		},
		{
			name: "error rule on a key that is not an error key",
			rule: errorRule("test.int", boom), wantErr: "not a switch or an error key",
		},
		{
			name: "probability on an error rule",
			rule: failpoint.Rule{Key: "errrule.a", Probability: 0.5, Errors: []failpoint.ErrorChoice{boom}}, wantErr: "Probability must be 0",
		},
		{
			name: "probabilities above 1",
			rule: errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: 0.6}), wantErr: "add up to 1.1, more than 1",
		},
		{
			name: "probabilities that add up to 1",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 0.1}, failpoint.ErrorChoice{Err: errBang, Probability: 0.9}),
		},
		{
			name: "sum just inside the rounding tolerance",
			rule: errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: math.Nextafter(1+1e-9, 1) - 0.5}),
		},
		{
			name: "sum just outside the rounding tolerance",
			rule: errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: math.Nextafter(1+1e-9, 2) - 0.5}), wantErr: "more than 1",
		},
		{
			name: "error probability outside [0, 1]",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: -0.1}), wantErr: "error probability -0.1",
		},
		{
			name: "NaN error probability",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: math.NaN()}), wantErr: "error probability NaN",
		},
		{
			name: "nil error",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Probability: 0.5}), wantErr: "nil error",
		},
		{
			name: "typed nil error",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: (*errorWithPayload)(nil), Probability: 1}), wantErr: "typed-nil error",
		},
		{
			name: "duplicate error",
			rule: errorRule("errrule.a", boom, boom), wantErr: "duplicate error",
		},
		{
			name: "error with an interface field holding a slice",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: errorWithPayload{payload: []int{1}}, Probability: 1}), wantErr: "not comparable",
		},
		{
			name: "error with an incomparable zero-length array type",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: zeroLengthArrayError{}, Probability: 1}), wantErr: "not comparable",
		},
		{
			name: "error with an interface field holding an incomparable zero-length array",
			rule: errorRule("errrule.a", failpoint.ErrorChoice{Err: errorWithPayload{payload: zeroLengthArrayError{}}, Probability: 1}), wantErr: "not comparable",
		},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			_, err := s.setRules(1, tc.rule)
			if tc.wantErr == "" {
				s.NoError(err)
				return
			}
			s.ErrorContains(err, tc.wantErr)
		})
	}
}

func (s *errorRulesSuite) TestFiring() {
	s.Run("a single error at probability 1 is returned by every execution", func(s *errorRulesSuite) {
		registry, err := s.setRules(1, errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1}))
		s.NoError(err)
		got, ok := errRuleA.Execute(registry)
		s.True(ok)
		s.Equal(errBoom, got)
		s.Equal("bbbb", s.errSequence(registry, errRuleA, 4))
	})

	s.Run("two errors split the executions deterministically for a seed", func(s *errorRulesSuite) {
		rule := errorRule("errrule.a",
			failpoint.ErrorChoice{Err: errBoom, Probability: 0.4},
			failpoint.ErrorChoice{Err: errBang, Probability: 0.3},
		)
		run := func(seed uint64, rule failpoint.Rule) string {
			registry, err := s.setRules(seed, rule)
			s.NoError(err)
			return s.errSequence(registry, errRuleA, 32)
		}
		first := run(3, rule)
		s.Equal("bg-gbgg-gb--gbgbg-bbb-bgbbb-b-gb", first)
		s.Equal(first, run(3, rule))
		s.NotEqual(first, run(4, rule))
		reversed := rule
		reversed.Errors = slices.Clone(rule.Errors)
		slices.Reverse(reversed.Errors)
		s.NotEqual(first, run(3, reversed))
	})

	s.Run("probability 0 for an error never returns it", func(s *errorRulesSuite) {
		registry, err := s.setRules(1, errorRule("errrule.a",
			failpoint.ErrorChoice{Err: errBoom, Probability: 0}, failpoint.ErrorChoice{Err: errBang, Probability: 1}))
		s.NoError(err)
		s.Equal("gggg", s.errSequence(registry, errRuleA, 4))
	})

	s.Run("a rule that is not activated returns nothing", func(s *errorRulesSuite) {
		rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
		rule.ActivationProbability = 0
		registry, err := s.setRules(1, rule)
		s.NoError(err)
		s.Equal("----", s.errSequence(registry, errRuleA, 4))
	})

	s.Run("an inactive first matching rule decides", func(s *errorRulesSuite) {
		first := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
		first.Scope = tenant.Matches("acme")
		first.ActivationProbability = 0
		later := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBang, Probability: 1})
		registry, err := s.setRules(1, first, later)
		s.NoError(err)
		s.Equal("--", s.errSequence(registry, errRuleA, 2, tenant.Is("acme")))
		s.Equal("gg", s.errSequence(registry, errRuleA, 2, tenant.Is("globex")))
	})

	s.Run("a scope of two pairs limits the rule", func(s *errorRulesSuite) {
		rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
		rule.Scope = tenant.Matches("acme").And(region.Matches("eu"))
		registry, err := s.setRules(1, rule)
		s.NoError(err)
		s.Equal("bb", s.errSequence(registry, errRuleA, 2, tenant.Is("acme"), region.Is("eu")))
		s.Equal("--", s.errSequence(registry, errRuleA, 2, tenant.Is("acme")))
		s.Equal("--", s.errSequence(registry, errRuleA, 2, tenant.Is("acme"), region.Is("us")))
	})

	s.Run("a registered failpoint wins over the rule", func(s *errorRulesSuite) {
		registry, err := s.setRules(1, errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1}))
		s.NoError(err)
		fp := failpoint.New(errRuleA)
		registry.Set(fp, failpoint.AnyScope)
		s.Equal("--", s.errSequence(registry, errRuleA, 2), "an off failpoint shadows the rule")
		fp.Return(errBang)
		s.Equal("gg", s.errSequence(registry, errRuleA, 2))
		registry.Delete(errRuleA, failpoint.AnyScope)
		s.Equal("bb", s.errSequence(registry, errRuleA, 2))
	})
}

func (s *errorRulesSuite) TestSetRulesCopiesErrors() {
	rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	registry, err := s.setRules(1, rule)
	s.NoError(err)
	rule.Errors[0] = failpoint.ErrorChoice{Err: errBang, Probability: 0}
	s.Equal("bb", s.errSequence(registry, errRuleA, 2))
}

func (s *errorRulesSuite) TestKinds() {
	s.Run("a pattern selects the keys of the kind of the rule", func(s *errorRulesSuite) {
		registry, err := s.setRules(1,
			failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1},
			errorRule("*", failpoint.ErrorChoice{Err: errBoom, Probability: 1}),
		)
		s.NoError(err)
		s.True(testSwitch.Trip(registry))
		s.Equal("bb", s.errSequence(registry, errRuleA, 2))
		s.Equal("bb", s.errSequence(registry, errRuleB, 2))
		_, ok := intKey.Execute(registry)
		s.False(ok)
	})

	s.Run("a pattern never matches a NoChaos error key", func(s *errorRulesSuite) {
		registry, err := s.setRules(1, errorRule("errrule.*", failpoint.ErrorChoice{Err: errBoom, Probability: 1}))
		s.NoError(err)
		s.Equal("bb", s.errSequence(registry, errRuleA, 2))
		s.Equal("--", s.errSequence(registry, errRuleNoChaos, 2))
	})

	s.Run("an error rule does not fire a switch", func(s *errorRulesSuite) {
		registry, err := s.setRules(1, errorRule("*", failpoint.ErrorChoice{Err: errBoom, Probability: 1}))
		s.NoError(err)
		s.False(testSwitch.Trip(registry))
	})

	s.Run("a rule shadows only a later rule of its kind", func(s *errorRulesSuite) {
		boom := failpoint.ErrorChoice{Err: errBoom, Probability: 1}
		for _, tc := range []struct {
			name    string
			rules   []failpoint.Rule
			wantErr string
		}{
			{"switch before error", []failpoint.Rule{{Key: "*"}, errorRule("errrule.a", boom)}, ""},
			{"error before switch", []failpoint.Rule{errorRule("*", boom), {Key: "test.switch"}}, ""},
			{"error before error", []failpoint.Rule{errorRule("*", boom), errorRule("errrule.a", boom)}, "never reached"},
			{"switch before switch", []failpoint.Rule{{Key: "*"}, {Key: "test.switch"}}, "never reached"},
		} {
			_, err := s.setRules(1, tc.rules...)
			if tc.wantErr == "" {
				s.NoError(err, tc.name)
				continue
			}
			s.ErrorContains(err, tc.wantErr, tc.name)
		}
	})
}

func (s *errorRulesSuite) TestEqual() {
	boom := []failpoint.ErrorChoice{{Err: errBoom, Probability: 0.5}}
	base := failpoint.Rule{Key: "k", Scope: tenant.Matches("a"), ActivationProbability: 1, Errors: boom}
	for _, tc := range []struct {
		name  string
		other failpoint.Rule
		want  bool
	}{
		{"same fields and a copy of the errors", failpoint.Rule{Key: "k", Scope: tenant.Matches("a"), ActivationProbability: 1, Errors: append([]failpoint.ErrorChoice(nil), boom...)}, true},
		{"other key", failpoint.Rule{Key: "j", Scope: base.Scope, ActivationProbability: 1, Errors: boom}, false},
		{"other scope", failpoint.Rule{Key: "k", ActivationProbability: 1, Errors: boom}, false},
		{"other activation", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 0.5, Errors: boom}, false},
		{"other probability", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Probability: 0.1, Errors: boom}, false},
		{"other error", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errBang, Probability: 0.5}}}, false},
		{"an equal error of another value", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errors.New("boom"), Probability: 0.5}}}, false},
		{"other error probability", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errBoom, Probability: 0.4}}}, false},
		{"no errors", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1}, false},
		{"more errors", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: append(append([]failpoint.ErrorChoice(nil), boom...), failpoint.ErrorChoice{Err: errBang})}, false},
	} {
		s.Equal(tc.want, base.Equal(tc.other), tc.name)
	}
}

func (s *errorRulesSuite) TestEqualWithNonComparableError() {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "interface field holding a slice", err: errorWithPayload{payload: []int{1}}},
		{name: "zero-length array", err: zeroLengthArrayError{}},
		{name: "interface field holding a zero-length array", err: errorWithPayload{payload: zeroLengthArrayError{}}},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: tc.err, Probability: 1})
			var equal bool
			s.NotPanics(func() { equal = rule.Equal(rule) })
			s.False(equal)
		})
	}
}

func (s *errorRulesSuite) TestResolve() {
	catalog := map[string]error{"Boom": errBoom, "Bang": errBang}
	one := new(1.0)

	s.Run("names resolve in sorted order", func(s *errorRulesSuite) {
		set, err := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{
			{Key: "errrule.a", ActivationProbability: one, Errors: map[string]*float64{"Boom": new(0.25), "Bang": new(0.5)}},
		}}.Resolve(nil, 1, catalog)
		s.NoError(err)
		s.Equal([]failpoint.ErrorChoice{{Err: errBang, Probability: 0.5}, {Err: errBoom, Probability: 0.25}}, set.Rules[0].Errors)
		s.Zero(set.Rules[0].Probability)
	})

	s.Run("null probability with errors", func(s *errorRulesSuite) {
		spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{map[string]any{
			"key": "errrule.a", "activationProbability": 1, "Probability": nil, "errors": map[string]any{"Boom": 1},
		}}})
		s.NoError(err)
		_, err = spec.Resolve(nil, 1, catalog)
		s.ErrorContains(err, "probability is not allowed with errors")
	})

	for _, tc := range []struct {
		name    string
		weight  any
		wantErr string
	}{
		{name: "null weight", wantErr: `error "Boom" requires a numeric probability`},
		{name: "zero weight", weight: 0},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{map[string]any{
				"key": "errrule.a", "activationProbability": 1, "errors": map[string]any{"Boom": tc.weight},
			}}})
			s.NoError(err)
			set, err := spec.Resolve(nil, 1, catalog)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal([]failpoint.ErrorChoice{{Err: errBoom, Probability: 0}}, set.Rules[0].Errors)
		})
	}

	for _, tc := range []struct {
		name    string
		rule    failpoint.RuleSpec
		wantErr string
	}{
		{
			name:    "unknown name",
			rule:    failpoint.RuleSpec{Key: "errrule.a", ActivationProbability: one, Errors: map[string]*float64{"Nope": one}},
			wantErr: `unknown error "Nope"; known errors: Bang, Boom`,
		},
		{
			name:    "probability with errors",
			rule:    failpoint.RuleSpec{Key: "errrule.a", ActivationProbability: one, Probability: one, Errors: map[string]*float64{"Boom": one}},
			wantErr: "probability is not allowed with errors",
		},
		{
			name:    "activation probability is required",
			rule:    failpoint.RuleSpec{Key: "errrule.a", Errors: map[string]*float64{"Boom": one}},
			wantErr: "activationProbability is required",
		},
		{
			name:    "an error rule on a switch",
			rule:    failpoint.RuleSpec{Key: "test.switch", ActivationProbability: one, Errors: map[string]*float64{"Boom": one}},
			wantErr: "fires only error keys",
		},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			_, err := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{tc.rule}}.Resolve(nil, 1, catalog)
			s.ErrorContains(err, tc.wantErr)
		})
	}
}
