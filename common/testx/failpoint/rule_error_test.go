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
	errorRuleKey = failpoint.NewFaultKey("errrule.a", "test key")
	noChaosFault = failpoint.NewFaultKey("errrule.nochaos", "test key", failpoint.NoChaos)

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

func errorRule(key failpoint.KeyPattern, choices ...failpoint.ErrorChoice) failpoint.Rule {
	return failpoint.Rule{Key: key, ActivationProbability: 1, Errors: choices}
}

func (s *errorRulesSuite) newRegistry(seed uint64, rules ...failpoint.Rule) *failpoint.Registry {
	s.T().Helper()
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: seed, Rules: rules}))
	return registry
}

func (s *errorRulesSuite) TestValidation() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 0.5}
	for _, tc := range []struct {
		name    string
		rule    failpoint.Rule
		wantErr string
	}{
		{name: "error rule on a fault key", rule: errorRule("errrule.a", boom)},
		{
			name: "error rule on a NoChaos key",
			rule: errorRule("errrule.nochaos", boom), wantErr: "NoChaos",
		},
		{
			name: "error rule on a switch key",
			rule: errorRule("test.switch", boom), wantErr: "is a switch. A rule with Errors or Delay requires a fault key",
		},
		{
			name: "switch rule on a fault key",
			rule: failpoint.Rule{Key: "errrule.a", Probability: 1}, wantErr: "is a fault key. A rule without Errors or Delay requires a switch",
		},
		{
			name: "error rule on an undeclared hook key",
			rule: errorRule(failpoint.KeyPattern(intKey.Name()), boom), wantErr: `"test.int" is not declared`,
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
			err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{tc.rule}})
			if tc.wantErr == "" {
				s.NoError(err)
				return
			}
			s.ErrorContains(err, tc.wantErr)
		})
	}
}

func (s *errorRulesSuite) TestKindFilteringAndRegistrationPrecedence() {
	switchRule := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1}
	alwaysError := errorRule("*", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	type outcome struct {
		switchOn bool
		err      error
	}
	for _, tc := range []struct {
		name               string
		rules              []failpoint.Rule
		register           bool
		enableRegistration bool
		tenant             string
		want               outcome
	}{
		{name: "switch rule only", rules: []failpoint.Rule{switchRule}, want: outcome{switchOn: true}},
		{name: "error rule only", rules: []failpoint.Rule{alwaysError}, want: outcome{err: errBoom}},
		{
			name:  "switch rule before error rule with the same pattern and scope",
			rules: []failpoint.Rule{switchRule, alwaysError}, want: outcome{true, errBoom},
		},
		{
			name:  "error rule before switch rule with the same pattern and scope",
			rules: []failpoint.Rule{alwaysError, switchRule}, want: outcome{true, errBoom},
		},
		{
			name:  "disabled registrations override both rules",
			rules: []failpoint.Rule{switchRule, alwaysError}, register: true, tenant: "acme",
		},
		{
			name:  "enabled registrations decide both executions",
			rules: []failpoint.Rule{{Key: "*"}, alwaysError}, register: true, enableRegistration: true,
			tenant: "acme", want: outcome{true, errBang},
		},
		{
			name:  "registrations in another scope let both rules fire",
			rules: []failpoint.Rule{switchRule, alwaysError}, register: true,
			tenant: "globex", want: outcome{true, errBoom},
		},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			registry := s.newRegistry(1, tc.rules...)
			if tc.register {
				switchFP := testSwitch.NewFailpoint()
				errorFP := errorRuleKey.NewFailpoint()
				if tc.enableRegistration {
					switchFP.On()
					errorFP.Return(errBang)
				}
				registry.Set(switchFP, tenant.Matches("acme"))
				registry.Set(errorFP, tenant.Matches("acme"))
			}
			scope := tenant.Is(tc.tenant)
			s.Equal(tc.want, outcome{testSwitch.Trip(registry, scope), errorRuleKey.Fail(s.Context(), registry, scope)})

			s.NoError(noChaosFault.Fail(s.Context(), registry, scope))
		})
	}
}

func (s *errorRulesSuite) TestWeightedDraws() {
	rule := errorRule("errrule.a",
		failpoint.ErrorChoice{Err: errBoom, Probability: 0.4},
		failpoint.ErrorChoice{Err: errBang, Probability: 0.3},
	)
	run := func(seed uint64, rule failpoint.Rule) string {
		registry := s.newRegistry(seed, rule)
		var sequence strings.Builder
		for range 32 {
			switch err := errorRuleKey.Fail(s.Context(), registry); err {
			case errBoom:
				sequence.WriteByte('b')
			case errBang:
				sequence.WriteByte('g')
			case nil:
				sequence.WriteByte('-')
			default:
				s.FailNow("unexpected error", "%v", err)
			}
		}
		return sequence.String()
	}
	const expected = "bg-gbgg-gb--gbgbg-bbb-bgbbb-b-gb"
	s.Equal(expected, run(3, rule))
	s.Equal(expected, run(3, rule))
	s.NotEqual(expected, run(4, rule))

	reversed := rule
	reversed.Errors = slices.Clone(rule.Errors)
	slices.Reverse(reversed.Errors)
	s.NotEqual(expected, run(3, reversed))

	zeroWeight := errorRule("errrule.a",
		failpoint.ErrorChoice{Err: errBoom, Probability: 0},
		failpoint.ErrorChoice{Err: errBang, Probability: 1},
	)
	s.Equal(strings.Repeat("g", 32), run(3, zeroWeight))
}

func (s *errorRulesSuite) TestFirstMatchingErrorRuleDecides() {
	first := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	first.Scope = tenant.Matches("acme").And(region.Matches("eu"))
	first.ActivationProbability = 0
	later := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBang, Probability: 1})
	registry := s.newRegistry(1, first, later)

	s.NoError(errorRuleKey.Fail(s.Context(), registry, tenant.Is("acme"), region.Is("eu")))
	s.Same(errBang, errorRuleKey.Fail(s.Context(), registry, tenant.Is("acme")))
}

func (s *errorRulesSuite) TestSetRulesCopiesErrors() {
	rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	registry := s.newRegistry(1, rule)
	rule.Errors[0] = failpoint.ErrorChoice{Err: errBang, Probability: 0}
	s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))
}

func (s *errorRulesSuite) TestErrorRuleConflicts() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 1}
	for _, tc := range []struct {
		name    string
		rules   []failpoint.Rule
		wantErr string
	}{
		{"switch pattern before exact fault key", []failpoint.Rule{{Key: "*"}, errorRule("errrule.a", boom)}, ""},
		{"error pattern before exact switch key", []failpoint.Rule{errorRule("*", boom), {Key: "test.switch"}}, ""},
		{"error pattern before exact fault key", []failpoint.Rule{errorRule("*", boom), errorRule("errrule.a", boom)}, "never reached"},
		{"duplicate error rules", []failpoint.Rule{errorRule("*", boom), errorRule("*", failpoint.ErrorChoice{Err: errBang, Probability: 1})}, "duplicate failpoint rule"},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Rules: tc.rules})
			if tc.wantErr == "" {
				s.NoError(err)
				return
			}
			s.ErrorContains(err, tc.wantErr)
		})
	}
}

func (s *errorRulesSuite) TestEqual() {
	boom := []failpoint.ErrorChoice{{Err: errBoom, Probability: 0.5}}
	base := failpoint.Rule{Key: "k", Scope: tenant.Matches("a"), ActivationProbability: 1, Errors: boom}
	for _, tc := range []struct {
		name  string
		other failpoint.Rule
		want  bool
	}{
		{"same fields and a copy of the errors", failpoint.Rule{Key: "k", Scope: tenant.Matches("a"), ActivationProbability: 1, Errors: slices.Clone(boom)}, true},
		{"other key", failpoint.Rule{Key: "j", Scope: base.Scope, ActivationProbability: 1, Errors: boom}, false},
		{"other scope", failpoint.Rule{Key: "k", ActivationProbability: 1, Errors: boom}, false},
		{"other activation", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 0.5, Errors: boom}, false},
		{"other probability", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Probability: 0.1, Errors: boom}, false},
		{"other error", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errBang, Probability: 0.5}}}, false},
		{"same message from a different error", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errors.New("boom"), Probability: 0.5}}}, false},
		{"other error probability", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{{Err: errBoom, Probability: 0.4}}}, false},
		{"no errors", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1}, false},
		{"more errors", failpoint.Rule{Key: "k", Scope: base.Scope, ActivationProbability: 1, Errors: []failpoint.ErrorChoice{boom[0], {Err: errBang}}}, false},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			s.Equal(tc.want, base.Equal(tc.other))
		})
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
			wantErr: "A rule with Errors or Delay requires a fault key",
		},
	} {
		s.Run(tc.name, func(s *errorRulesSuite) {
			_, err := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{tc.rule}}.Resolve(nil, 1, catalog)
			s.ErrorContains(err, tc.wantErr)
		})
	}
}
