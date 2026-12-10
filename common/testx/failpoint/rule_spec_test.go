package failpoint_test

import (
	"encoding/json/v2"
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

// TestUnmarshalRuleSpecNull is not part of TestDecode because it needs a populated destination, which
// DecodeRules never gives it.
func (s *specSuite) TestUnmarshalRuleSpecNull() {
	var spec failpoint.RuleSpec
	s.NoError(json.Unmarshal([]byte(`{"key":"spec.test","activationProbability":1,"fireProbability":1,"scope":{"tenant":"acme"},"errors":null,"faults":[{}]}`), &spec))
	s.NoError(json.Unmarshal([]byte(`null`), &spec))
	s.Equal(failpoint.RuleSpec{}, spec)
}

func (s *specSuite) TestDecode() {
	typed := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{Key: "undeclared.key"}}}
	for _, tc := range []struct {
		name string
		raw  any
		want failpoint.RuleSetSpec
		// wantErr is whether DecodeRules rejects raw, and wantErrContains is part of its message.
		wantErr         bool
		wantErrContains string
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
		{
			name: "scope entries that are not strings",
			raw: map[string]any{"rules": []any{map[string]any{
				"key":   specKey.Name(),
				"scope": map[string]any{"tenant": 1, "region": false},
			}}},
			wantErr:         true,
			wantErrContains: "/rules/0/scope/region",
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			got, err := failpoint.DecodeRules(tc.raw)
			if tc.wantErr {
				s.ErrorContains(err, "invalid failpoint rules")
				s.ErrorContains(err, tc.wantErrContains)
				// The same input gives the same error every time, whatever the map order.
				for range 19 {
					_, again := failpoint.DecodeRules(tc.raw)
					s.EqualError(again, err.Error())
				}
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

// TestResolveFaults covers the shorthands of a rule that name errors and the faults list.
func (s *specSuite) TestResolveFaults() {
	const fireProbability = 0.5
	for _, tc := range []struct {
		name    string
		key     string
		fields  map[string]any
		want    []failpoint.Fault
		wantErr string
	}{
		{
			name: "errors sorted by name, with a zero weight",
			fields: map[string]any{
				"errors": map[string]any{"errrule.Boom": 0.25, "errrule.Bang": 0},
			},
			want: []failpoint.Fault{
				{Weight: 0, Errors: []error{errBang}},
				{Weight: 0.25, Errors: []error{errBoom}},
			},
		},
		{
			name: "weights can sum to more than one",
			fields: map[string]any{
				"errors": map[string]any{"errrule.Boom": 3, "errrule.Bang": 1},
			},
			want: []failpoint.Fault{
				{Weight: 1, Errors: []error{errBang}},
				{Weight: 3, Errors: []error{errBoom}},
			},
		},
		{
			name: "null weight in errors",
			fields: map[string]any{
				"errors": map[string]any{"errrule.Boom": nil},
			},
			wantErr: `error "errrule.Boom" requires a numeric weight`,
		},
		{
			name: "negative weight in errors",
			fields: map[string]any{
				"errors": map[string]any{"errrule.Boom": -1},
			},
			wantErr: "faults[0].weight -1 must be finite and not negative",
		},
		{
			name: "unknown name in errors",
			fields: map[string]any{
				"errors": map[string]any{"errrule.Unknown": 1},
			},
			wantErr: `unknown error "errrule.Unknown"; known errors:`,
		},
		{
			name:    "empty errors",
			fields:  map[string]any{"errors": map[string]any{}},
			wantErr: "errors must not be empty",
		},
		{
			name:    "null errors",
			fields:  map[string]any{"errors": nil},
			wantErr: "errors must not be null",
		},
		{
			name: "an error name",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 0.5, "error": "errrule.Boom"}},
			},
			want: []failpoint.Fault{{Weight: 0.5, Errors: []error{errBoom}}},
		},
		{
			name: "a list of error names",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 2, "error": []any{"errrule.Boom", "errrule.Bang"}}},
			},
			want: []failpoint.Fault{{Weight: 2, Errors: []error{errBoom, errBang}}},
		},
		{
			name: "a bare fault for a switch",
			key:  specKey.Name(),
			fields: map[string]any{
				"faults": []any{map[string]any{}},
			},
			want: []failpoint.Fault{{Weight: 1}},
		},
		{
			name: "a bare fault for a fault key",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 0.5}},
			},
			wantErr: `"errrule.a" is not a switch`,
		},
		{
			name: "several faults in draw order",
			fields: map[string]any{
				"faults": []any{
					map[string]any{"weight": 2, "error": "errrule.Boom"},
					map[string]any{"weight": 0, "error": "errrule.Bang"},
				},
			},
			want: []failpoint.Fault{
				{Weight: 2, Errors: []error{errBoom}},
				{Weight: 0, Errors: []error{errBang}},
			},
		},
		{
			name: "an omitted fault weight defaults to one",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": "errrule.Boom"}},
			},
			want: []failpoint.Fault{{Weight: 1, Errors: []error{errBoom}}},
		},
		{
			name: "a null fault weight defaults to one",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": nil, "error": "errrule.Boom"}},
			},
			want: []failpoint.Fault{{Weight: 1, Errors: []error{errBoom}}},
		},
		{
			name: "a null in the error list",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": []any{"errrule.Boom", nil}}},
			},
			wantErr: "error 1 must not be null",
		},
		{
			name: "a null error",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": nil}},
			},
			wantErr: "error must not be null",
		},
		{
			name: "an error that is a number",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": 3}},
			},
			wantErr: "error must be a name or a list of names",
		},
		{
			name: "an empty error list",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": []any{}}},
			},
			wantErr: "error must not be an empty list",
		},
		{
			name: "a duplicate in the error list",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": []any{"errrule.Boom", "errrule.Boom"}}},
			},
			wantErr: `error "errrule.Boom" is listed twice`,
		},
		{
			name: "an unknown error",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": "errrule.Unknown"}},
			},
			wantErr: `unknown error "errrule.Unknown"; known errors:`,
		},
		{
			name: "an unknown error in a list",
			fields: map[string]any{
				"faults": []any{map[string]any{"error": []any{"errrule.Boom", "errrule.Unknown"}}},
			},
			wantErr: `unknown error "errrule.Unknown"`,
		},
		{
			name:    "an empty list of faults",
			fields:  map[string]any{"faults": []any{}},
			wantErr: "faults must not be empty",
		},
		{
			name:    "null faults",
			fields:  map[string]any{"faults": nil},
			wantErr: "faults must not be null",
		},
		{
			name:    "a null in the fault list",
			key:     specKey.Name(),
			fields:  map[string]any{"faults": []any{nil}},
			wantErr: "fault must not be null",
		},
		{
			name: "faults with errors",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 1}},
				"errors": map[string]any{"errrule.Boom": 1},
			},
			wantErr: "errors is not allowed with faults",
		},
		{
			name: "a delay and an error",
			fields: map[string]any{
				"faults": []any{map[string]any{
					"weight": 2,
					"delay":  map[string]any{"max": "2s"},
					"error":  "errrule.Boom",
				}},
			},
			want: []failpoint.Fault{{
				Weight: 2,
				Delay:  &failpoint.Delay{Max: 2 * time.Second},
				Errors: []error{errBoom},
			}},
		},
		{
			name: "a null delay in a fault",
			fields: map[string]any{
				"faults": []any{map[string]any{"delay": nil, "error": "errrule.Boom"}},
			},
			wantErr: "fault 0: delay must not be null",
		},
		{
			name: "a fault delay without a maximum",
			fields: map[string]any{
				"faults": []any{map[string]any{"delay": map[string]any{"min": "1s"}}},
			},
			wantErr: "fault 0: delay.max is required",
		},
		{
			name: "faults with a rule-level delay",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 1}},
				"delay":  map[string]any{"max": "1s"},
			},
			wantErr: "delay is not allowed with faults",
		},
		{
			name: "a fault with an unknown field",
			fields: map[string]any{
				"faults": []any{map[string]any{"weight": 1, "pause": "1s"}},
			},
			wantErr: "unknown object member name",
		},
		{
			name: "a fault with an old probability field",
			fields: map[string]any{
				"faults": []any{map[string]any{"probability": 1, "error": "errrule.Boom"}},
			},
			wantErr: "unknown object member name",
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			key := tc.key
			if key == "" {
				key = errorRuleKey.Name()
			}
			tc.fields["key"] = key
			tc.fields["activationProbability"] = 1
			tc.fields["fireProbability"] = fireProbability
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{tc.fields}})
			var set failpoint.RuleSet
			if err == nil {
				set, err = spec.Resolve(nil, 1)
			}
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(failpoint.RuleSet{
				Seed: 1,
				Rules: []failpoint.Rule{{
					Key:                   failpoint.KeyPattern(key),
					ActivationProbability: 1,
					FireProbability:       fireProbability,
					Faults:                tc.want,
				}},
			}, set)
		})
	}
}

func (s *specSuite) TestErrorRulesRequireFireProbability() {
	for _, tc := range []struct {
		name   string
		fields map[string]any
	}{
		{
			name:   "errors shorthand with missing fire probability",
			fields: map[string]any{"errors": map[string]any{"errrule.Boom": 1}},
		},
		{
			name: "explicit faults with null fire probability",
			fields: map[string]any{
				"faults":          []any{map[string]any{"error": "errrule.Boom"}},
				"FireProbability": nil,
			},
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			tc.fields["key"] = errorRuleKey.Name()
			tc.fields["activationProbability"] = 1
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{tc.fields}})
			s.NoError(err)
			_, err = spec.Resolve(nil, 1)
			s.ErrorContains(err, "fireProbability is required")
		})
	}
}

func (s *specSuite) TestResolvedRuleReturnsDeclaredError() {
	spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{map[string]any{
		"key":                   errorRuleKey.Name(),
		"activationProbability": 1,
		"fireProbability":       1,
		"errors":                map[string]any{"errrule.Boom": 1},
	}}})
	s.NoError(err)
	set, err := spec.Resolve(nil, 1)
	s.NoError(err)
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(set))
	s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))
}

func (s *specSuite) TestDelayRuleFromData() {
	for _, tc := range []struct {
		name       string
		delay      map[string]any
		additional map[string]any
		wantMin    time.Duration
		wantErr    string
	}{
		{
			name:    "explicit minimum",
			delay:   map[string]any{"min": "1s", "max": "10s"},
			wantMin: time.Second,
		},
		{
			name:  "default minimum",
			delay: map[string]any{"max": "10s"},
		},
		{
			name:  "null minimum defaults to zero",
			delay: map[string]any{"min": nil, "max": "10s"},
		},
		{
			name:       "null delay",
			additional: map[string]any{"delay": nil},
			wantErr:    "delay must not be null",
		},
		{
			name:    "missing maximum",
			delay:   map[string]any{"min": "1s"},
			wantErr: "delay.max is required",
		},
		{
			name:    "null maximum",
			delay:   map[string]any{"max": nil},
			wantErr: "delay.max is required",
		},
		{
			name:    "invalid minimum duration",
			delay:   map[string]any{"min": "soon", "max": "10s"},
			wantErr: "delay.min: time: invalid duration",
		},
		{
			name:    "invalid maximum duration",
			delay:   map[string]any{"max": "soon"},
			wantErr: "delay.max: time: invalid duration",
		},
		{
			name:    "numeric duration",
			delay:   map[string]any{"max": 10},
			wantErr: "/rules/0/delay/max",
		},
		{
			name:    "zero maximum",
			delay:   map[string]any{"max": "0s"},
			wantErr: "faults[0].delay: maximum must be positive",
		},
		{
			name:       "null fire probability",
			delay:      map[string]any{"max": "10s"},
			additional: map[string]any{"fireProbability": nil},
			wantErr:    "fireProbability is required",
		},
		{
			name:       "mixed with errors",
			delay:      map[string]any{"max": "10s"},
			additional: map[string]any{"errors": map[string]any{"errrule.Boom": 1}},
			wantErr:    "errors are not allowed with delay",
		},
		{
			name:       "mixed with null errors",
			delay:      map[string]any{"max": "10s"},
			additional: map[string]any{"errors": nil},
			wantErr:    "errors are not allowed with delay",
		},
	} {
		s.Run(tc.name, func(s *specSuite) {
			const fireProbability = 0.5
			rule := map[string]any{
				"key":                   errorRuleKey.Name(),
				"activationProbability": 1,
				"fireProbability":       fireProbability,
				"delay":                 tc.delay,
			}
			maps.Copy(rule, tc.additional)
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{rule}})
			var set failpoint.RuleSet
			if err == nil {
				set, err = spec.Resolve(nil, 42)
			}
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(failpoint.RuleSet{
				Seed: 42,
				Rules: []failpoint.Rule{{
					Key:                   failpoint.KeyPattern(errorRuleKey.Name()),
					ActivationProbability: 1,
					FireProbability:       fireProbability,
					Faults: []failpoint.Fault{{
						Delay: &failpoint.Delay{Min: tc.wantMin, Max: 10 * time.Second},
					}},
				}},
			}, set)
		})
	}
}
