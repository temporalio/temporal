package failpoint_test

import (
	"maps"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

var specKey = failpoint.NewSwitch("spec.test", "A key of the tests of RuleSetSpec.")

type specSuite struct {
	parallelsuite.Suite[*specSuite]
}

func TestSpecSuite(t *testing.T) {
	parallelsuite.Run(t, &specSuite{})
}

func (s *specSuite) TestDelayRules() {
	for _, tc := range []struct {
		name       string
		delay      map[string]any
		additional map[string]any
		wantMin    time.Duration
		wantErr    string
	}{
		{name: "duration strings", delay: map[string]any{"min": "1s", "max": "10s"}, wantMin: time.Second},
		{name: "default minimum", delay: map[string]any{"max": "10s"}},
		{name: "missing maximum", delay: map[string]any{"min": "1s"}, wantErr: "delay.max is required"},
		{name: "null maximum", delay: map[string]any{"max": nil}, wantErr: "delay.max is required"},
		{name: "zero maximum", delay: map[string]any{"max": "0s"}, wantErr: "maximum must be positive"},
		{name: "invalid duration", delay: map[string]any{"min": "soon", "max": "10s"}, wantErr: "delay.min: time: invalid duration"},
		{name: "numeric duration", delay: map[string]any{"max": 10}, wantErr: "invalid failpoint rules"},
		{name: "null probability", delay: map[string]any{"max": "10s"}, additional: map[string]any{"probability": nil}, wantErr: "probability is required"},
		{name: "mixed with errors", delay: map[string]any{"max": "10s"}, additional: map[string]any{"errors": map[string]any{"Boom": 1}}, wantErr: "errors are not allowed with delay"},
		{name: "mixed with null errors", delay: map[string]any{"max": "10s"}, additional: map[string]any{"errors": nil}, wantErr: "errors are not allowed with delay"},
	} {
		s.Run(tc.name, func(s *specSuite) {
			rule := map[string]any{"key": delayKey.Name(), "activationProbability": 1, "probability": 1, "delay": tc.delay}
			maps.Copy(rule, tc.additional)
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{rule}})
			if err != nil {
				s.NotEmpty(tc.wantErr)
				s.ErrorContains(err, tc.wantErr)
				return
			}
			set, err := spec.Resolve(nil, 42, nil)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal([]failpoint.Rule{{
				Key: failpoint.KeyPattern(delayKey.Name()), ActivationProbability: 1, Probability: 1,
				Delay: &failpoint.DelayRange{Min: tc.wantMin, Max: 10 * time.Second},
			}}, set.Rules)
		})
	}
}

func (s *specSuite) TestDecode() {
	typed := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{Key: "undeclared.key"}}}
	for _, tc := range []struct {
		name string
		raw  any
		want failpoint.RuleSetSpec
		// wantErr is whether DecodeRules rejects raw.
		wantErr bool
	}{
		{
			name: "nil",
			raw:  nil,
			want: failpoint.RuleSetSpec{},
		},
		{
			name: "seed and rules",
			raw: map[string]any{
				"seed": 42,
				"rules": []any{
					map[string]any{"key": specKey.Name(), "activationProbability": 0.5, "probability": 1},
					map[string]any{"key": "spec.*", "scope": map[string]any{"tenant": "a"}, "probability": 1},
				},
			},
			want: failpoint.RuleSetSpec{
				Seed: new(uint64(42)),
				Rules: []failpoint.RuleSpec{
					{Key: specKey.Name(), ActivationProbability: new(0.5), Probability: new(1.0)},
					{Key: "spec.*", Scope: map[string]string{"tenant": "a"}, Probability: new(1.0)},
				},
			},
		},
		{
			name: "names are case-insensitive",
			raw: map[string]any{
				"SEED":  1,
				"Rules": []any{map[string]any{"KEY": "spec.*", "ActivationProbability": 0.5}},
			},
			want: failpoint.RuleSetSpec{
				Seed:  new(uint64(1)),
				Rules: []failpoint.RuleSpec{{Key: "spec.*", ActivationProbability: new(0.5)}},
			},
		},
		{
			name: "a RuleSetSpec passes through",
			raw:  typed,
			want: typed,
		},
		{
			name: "a pointer to a RuleSetSpec passes through",
			raw:  &typed,
			want: typed,
		},
		{
			name:    "unknown field",
			raw:     map[string]any{"seeds": 1},
			wantErr: true,
		},
		{
			name:    "unknown rule field",
			raw:     map[string]any{"rules": []any{map[string]any{"key": "a", "action": "Return"}}},
			wantErr: true,
		},
		{
			name:    "string probability",
			raw:     map[string]any{"rules": []any{map[string]any{"key": "a", "probability": "high"}}},
			wantErr: true,
		},
		{
			name:    "fractional seed",
			raw:     map[string]any{"seed": 0.5},
			wantErr: true,
		},
		{
			name:    "negative seed",
			raw:     map[string]any{"seed": -1},
			wantErr: true,
		},
		{
			name:    "rules not a list",
			raw:     map[string]any{"rules": "all"},
			wantErr: true,
		},
		{
			name:    "not a map",
			raw:     []any{"rules"},
			wantErr: true,
		},
		{
			name:    "non-string key",
			raw:     map[any]any{1: "a"},
			wantErr: true,
		},
		{
			name:    "nested non-string key",
			raw:     map[string]any{"rules": []any{map[any]any{1: "a"}}},
			wantErr: true,
		},
		{
			name:    "scope not a map",
			raw:     map[string]any{"rules": []any{map[string]any{"key": "a", "scope": "x"}}},
			wantErr: true,
		},
		{
			name:    "trailing garbage",
			raw:     trailingText("{}"),
			wantErr: true,
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			got, err := failpoint.DecodeRules(tc.raw)
			if tc.wantErr {
				s.ErrorContains(err, "invalid failpoint rules")
				return
			}
			s.NoError(err)
			s.Equal(tc.want, got)
		})
	}
}

func (s *specSuite) TestResolve() {
	tenant, region := failpoint.NewDimension("tenant"), failpoint.NewDimension("region")
	one := new(1.0)
	dimensions := map[string]failpoint.Dimension{"tenant": tenant, "region": region}
	const fallbackSeed = 7
	for _, tc := range []struct {
		name  string
		seed  *uint64
		rules []failpoint.RuleSpec
		// dimensions are those of the test unless they are set; an empty map is no dimensions.
		dimensions map[string]failpoint.Dimension
		want       failpoint.RuleSet
		wantErr    string
	}{
		{
			name:  "no scope",
			rules: []failpoint.RuleSpec{{Key: "spec.*", ActivationProbability: one, Probability: one}},
			want: failpoint.RuleSet{Seed: fallbackSeed, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: failpoint.AnyScope, ActivationProbability: 1, Probability: 1},
			}},
		},
		{
			name:  "empty scope",
			rules: []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{}, ActivationProbability: one, Probability: one}},
			want: failpoint.RuleSet{Seed: fallbackSeed, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: failpoint.AnyScope, ActivationProbability: 1, Probability: 1},
			}},
		},
		{
			name:  "one dimension",
			rules: []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"region": "eu"}, ActivationProbability: one, Probability: one}},
			want: failpoint.RuleSet{Seed: fallbackSeed, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: region.Matches("eu"), ActivationProbability: 1, Probability: 1},
			}},
		},
		{
			name: "probabilities are kept",
			rules: []failpoint.RuleSpec{
				{Key: "spec.*", ActivationProbability: new(0.5), Probability: new(0.25)},
			},
			want: failpoint.RuleSet{Seed: fallbackSeed, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: failpoint.AnyScope, ActivationProbability: 0.5, Probability: 0.25},
			}},
		},
		{
			name:  "the spec's seed wins over the fallback",
			seed:  new(uint64(0)),
			rules: []failpoint.RuleSpec{{Key: "spec.*", ActivationProbability: one, Probability: one}},
			want: failpoint.RuleSet{Seed: 0, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: failpoint.AnyScope, ActivationProbability: 1, Probability: 1},
			}},
		},
		{
			name:    "unknown dimension",
			rules:   []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"zone": "z"}, ActivationProbability: one, Probability: one}},
			wantErr: `unknown scope dimension "zone"; known dimensions: region, tenant`,
		},
		{
			name:       "no dimensions",
			rules:      []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"tenant": "a"}, ActivationProbability: one, Probability: one}},
			dimensions: map[string]failpoint.Dimension{},
			wantErr:    `unknown scope dimension "tenant"`,
		},
		{
			name:       "alias for the zero dimension",
			rules:      []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"account": "a"}, ActivationProbability: one, Probability: one}},
			dimensions: map[string]failpoint.Dimension{"account": {}},
			wantErr:    `scope dimension "account" maps to the zero dimension`,
		},
		{
			name:    "empty value",
			rules:   []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"tenant": ""}, ActivationProbability: one, Probability: one}},
			wantErr: "empty value",
		},
		{
			name:       "two dimensions with names in a different order",
			rules:      []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"account": "a", "region": "eu"}, ActivationProbability: one, Probability: one}},
			dimensions: map[string]failpoint.Dimension{"account": tenant, "region": region},
			want: failpoint.RuleSet{Seed: fallbackSeed, Rules: []failpoint.Rule{
				{Key: "spec.*", Scope: tenant.Matches("a").And(region.Matches("eu")), ActivationProbability: 1, Probability: 1},
			}},
		},
		{
			name: "more dimensions than a matcher holds",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"a": "1", "b": "1", "c": "1", "d": "1", "e": "1"},
				ActivationProbability: one,
				Probability:           one,
			}},
			dimensions: map[string]failpoint.Dimension{
				"a": failpoint.NewDimension("a"), "b": failpoint.NewDimension("b"), "c": failpoint.NewDimension("c"),
				"d": failpoint.NewDimension("d"), "e": failpoint.NewDimension("e"),
			},
			wantErr: "at most 4",
		},
		{
			name:       "two names of one dimension",
			rules:      []failpoint.RuleSpec{{Key: "spec.*", Scope: map[string]string{"tenant": "a", "account": "b"}, ActivationProbability: one, Probability: one}},
			dimensions: map[string]failpoint.Dimension{"tenant": tenant, "account": tenant},
			wantErr:    `scope dimension "tenant" repeats the dimension of another entry`,
		},
		{
			name: "names the rule that failed",
			rules: []failpoint.RuleSpec{
				{Key: "spec.*", ActivationProbability: one, Probability: one},
				{Key: "spec.*", Scope: map[string]string{"zone": "z"}, ActivationProbability: one, Probability: one},
			},
			wantErr: `invalid failpoint rule 1 ("spec.*")`,
		},
		{
			name:    "undeclared key",
			rules:   []failpoint.RuleSpec{{Key: "spec.undeclared", ActivationProbability: one, Probability: one}},
			wantErr: "invalid failpoint rules",
		},
		{
			name:    "empty key",
			rules:   []failpoint.RuleSpec{{ActivationProbability: one, Probability: one}},
			wantErr: "invalid failpoint rules",
		},
		{
			name:    "probability above one",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), Probability: new(1.5), ActivationProbability: one}},
			wantErr: "invalid failpoint rules",
		},
		{
			name:    "negative activation probability",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), ActivationProbability: new(-0.5), Probability: one}},
			wantErr: "invalid failpoint rules",
		},
		{
			name:    "activation probability is required",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), Probability: one}},
			wantErr: "activationProbability is required",
		},
		{
			name:    "probability is required",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), ActivationProbability: one}},
			wantErr: "probability is required",
		},
		{
			name:    "empty errors map",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), ActivationProbability: one, Probability: one, Errors: map[string]*float64{}}},
			wantErr: "errors must not be empty",
		},
		{
			name:    "duplicate rule",
			rules:   []failpoint.RuleSpec{{Key: specKey.Name(), ActivationProbability: one, Probability: one}, {Key: specKey.Name(), ActivationProbability: one, Probability: one}},
			wantErr: "invalid failpoint rules",
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			dims := tc.dimensions
			if dims == nil {
				dims = dimensions
			}
			got, err := failpoint.RuleSetSpec{Seed: tc.seed, Rules: tc.rules}.Resolve(dims, fallbackSeed, nil)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(tc.want, got)
		})
	}
}

func (s *specSuite) TestResolveDecodedEmptyErrors() {
	spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{map[string]any{
		"key": specKey.Name(), "activationProbability": 1, "probability": 1, "errors": map[string]any{},
	}}})
	s.NoError(err)
	_, err = spec.Resolve(nil, 0, nil)
	s.ErrorContains(err, "errors must not be empty")
}

// trailingText is a value that marshals to a JSON document followed by garbage, which no
// decoder of data should accept.
type trailingText string

func (j trailingText) MarshalJSON() ([]byte, error) { return []byte(string(j) + " x"), nil }
