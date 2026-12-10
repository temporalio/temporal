package failpoint_test

import (
	"testing"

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
					map[string]any{"key": specKey.Name(), "activationProbability": 0.5, "fireProbability": 1},
					map[string]any{"key": "spec.*", "scope": map[string]any{"tenant": "acme"}, "fireProbability": 1},
				},
			},
			want: failpoint.RuleSetSpec{
				Seed: new(uint64(42)),
				Rules: []failpoint.RuleSpec{
					{
						Key:                   specKey.Name(),
						ActivationProbability: new(0.5),
						FireProbability:       new(1.0),
					},
					{
						Key:             "spec.*",
						Scope:           map[string]string{"tenant": "acme"},
						FireProbability: new(1.0),
					},
				},
			},
		},
		{
			name: "names are case-insensitive",
			raw: map[string]any{
				"SEED":  1,
				"Rules": []any{map[string]any{"KEY": "spec.*", "ActivationProbability": 0.5, "FIREPROBABILITY": 0}},
			},
			want: failpoint.RuleSetSpec{
				Seed: new(uint64(1)),
				Rules: []failpoint.RuleSpec{{
					Key:                   "spec.*",
					ActivationProbability: new(0.5),
					FireProbability:       new(0.0),
				}},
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
			name: "old probability field is rejected",
			raw: map[string]any{
				"rules": []any{map[string]any{
					"key":                   specKey.Name(),
					"activationProbability": 1,
					"fireProbability":       1,
					"probability":           1,
				}},
			},
			wantErr: true,
		},
		{
			name:    "string fire probability",
			raw:     map[string]any{"rules": []any{map[string]any{"key": "a", "fireProbability": "high"}}},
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

func (s *specSuite) TestDecodeReportsDeterministicErrors() {
	raw := map[string]any{"rules": []any{map[string]any{
		"key":   specKey.Name(),
		"scope": map[string]any{"tenant": 1, "region": false},
	}}}
	_, firstErr := failpoint.DecodeRules(raw)
	s.ErrorContains(firstErr, "/rules/0/scope/region")
	for range 19 {
		_, err := failpoint.DecodeRules(raw)
		s.Error(err)
		s.Equal(firstErr.Error(), err.Error())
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
			name: "no scope",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				ActivationProbability: one,
				FireProbability:       one,
			}},
			want: failpoint.RuleSet{
				Seed: fallbackSeed,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 failpoint.AnyScope,
						ActivationProbability: 1,
						FireProbability:       1,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "empty scope",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			want: failpoint.RuleSet{
				Seed: fallbackSeed,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 failpoint.AnyScope,
						ActivationProbability: 1,
						FireProbability:       1,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "one dimension",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"region": "eu"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			want: failpoint.RuleSet{
				Seed: fallbackSeed,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 region.Matches("eu"),
						ActivationProbability: 1,
						FireProbability:       1,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "two dimensions with aliases in a different order",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"account": "acme", "region": "eu"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			dimensions: map[string]failpoint.Dimension{"account": tenant, "region": region},
			want: failpoint.RuleSet{
				Seed: fallbackSeed,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 region.Matches("eu").And(tenant.Matches("acme")),
						ActivationProbability: 1,
						FireProbability:       1,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "probabilities are kept",
			rules: []failpoint.RuleSpec{
				{
					Key:                   "spec.*",
					ActivationProbability: new(0.5),
					FireProbability:       new(0.25),
				},
			},
			want: failpoint.RuleSet{
				Seed: fallbackSeed,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 failpoint.AnyScope,
						ActivationProbability: 0.5,
						FireProbability:       0.25,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "the spec's seed wins over the fallback",
			seed: new(uint64(0)),
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				ActivationProbability: one,
				FireProbability:       one,
			}},
			want: failpoint.RuleSet{
				Seed: 0,
				Rules: []failpoint.Rule{
					{
						Key:                   "spec.*",
						Scope:                 failpoint.AnyScope,
						ActivationProbability: 1,
						FireProbability:       1,
						Faults:                []failpoint.Fault{{}},
					},
				},
			},
		},
		{
			name: "unknown dimension",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"zone": "z"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			wantErr: `unknown scope dimension "zone"; known dimensions: region, tenant`,
		},
		{
			name: "no dimensions",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"tenant": "acme"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			dimensions: map[string]failpoint.Dimension{},
			wantErr:    `unknown scope dimension "tenant"`,
		},
		{
			name: "empty value",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"tenant": ""},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			wantErr: "empty value",
		},
		{
			name: "two names of one dimension",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"tenant": "acme", "account": "globex"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			dimensions: map[string]failpoint.Dimension{"tenant": tenant, "account": tenant},
			wantErr:    `scope dimension "tenant" repeats the dimension of another entry`,
		},
		{
			name: "name for the zero dimension",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.*",
				Scope:                 map[string]string{"account": "acme"},
				ActivationProbability: one,
				FireProbability:       one,
			}},
			dimensions: map[string]failpoint.Dimension{"account": {}},
			wantErr:    `scope dimension "account" maps to the zero dimension`,
		},
		{
			name: "names the rule that failed",
			rules: []failpoint.RuleSpec{
				{
					Key:                   "spec.*",
					ActivationProbability: one,
					FireProbability:       one,
				},
				{
					Key:                   "spec.*",
					Scope:                 map[string]string{"zone": "z"},
					ActivationProbability: one,
					FireProbability:       one,
				},
			},
			wantErr: `invalid failpoint rule 1 ("spec.*")`,
		},
		{
			name: "undeclared key",
			rules: []failpoint.RuleSpec{{
				Key:                   "spec.undeclared",
				ActivationProbability: one,
				FireProbability:       one,
			}},
			wantErr: "invalid failpoint rules",
		},
		{
			name: "empty key",
			rules: []failpoint.RuleSpec{{
				ActivationProbability: one,
				FireProbability:       one,
			}},
			wantErr: "invalid failpoint rules",
		},
		{
			name: "fire probability above one",
			rules: []failpoint.RuleSpec{{
				Key:                   specKey.Name(),
				ActivationProbability: one,
				FireProbability:       new(1.5),
			}},
			wantErr: "fireProbability 1.5 is not in [0, 1]",
		},
		{
			name: "negative activation probability",
			rules: []failpoint.RuleSpec{{
				Key:                   specKey.Name(),
				ActivationProbability: new(-0.5),
				FireProbability:       one,
			}},
			wantErr: "activationProbability -0.5 is not in [0, 1]",
		},
		{
			name: "activation probability is required",
			rules: []failpoint.RuleSpec{{
				Key:             specKey.Name(),
				FireProbability: one,
			}},
			wantErr: "activationProbability is required",
		},
		{
			name: "fire probability is required",
			rules: []failpoint.RuleSpec{{
				Key:                   specKey.Name(),
				ActivationProbability: one,
			}},
			wantErr: "fireProbability is required",
		},
		{
			name: "duplicate rule",
			rules: []failpoint.RuleSpec{{
				Key:                   specKey.Name(),
				ActivationProbability: one,
				FireProbability:       one,
			}, {
				Key:                   specKey.Name(),
				ActivationProbability: one,
				FireProbability:       one,
			}},
			wantErr: "invalid failpoint rules",
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			dims := tc.dimensions
			if dims == nil {
				dims = dimensions
			}
			got, err := failpoint.RuleSetSpec{Seed: tc.seed, Rules: tc.rules}.Resolve(dims, fallbackSeed)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(tc.want, got)
		})
	}
}

func (s *specSuite) TestResolveFiveDimensions() {
	scope := map[string]string{"tenant": "acme", "region": "eu", "cluster": "c1", "method": "Get", "zone": "z1"}
	dimensions := make(map[string]failpoint.Dimension, len(scope))
	for name := range scope {
		dimensions[name] = failpoint.NewDimension(name)
	}
	one := new(1.0)
	spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key:                   "spec.*",
		Scope:                 scope,
		ActivationProbability: one,
		FireProbability:       one,
	}}}

	got, err := spec.Resolve(dimensions, 7)
	s.NoError(err)
	s.Equal("cluster=c1 and method=Get and region=eu and tenant=acme and zone=z1", got.Rules[0].Scope.String())
}

// trailingText is a value that marshals to a JSON document followed by garbage, which no
// decoder of data should accept.
type trailingText string

func (j trailingText) MarshalJSON() ([]byte, error) { return []byte(string(j) + " x"), nil }
