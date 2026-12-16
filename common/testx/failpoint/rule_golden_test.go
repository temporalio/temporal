package failpoint_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"go.temporal.io/testx/failpoint"
)

var errGoldenZap = failpoint.DeclareError("errgolden.Zap", errors.New("zap"))

// TestGoldenDecisions pins the decisions that rules make for fixed seeds. A seed replays a run, so
// these digests must not change when the engine does.
func (s *rulesSuite) TestGoldenDecisions() {
	const executions = 300

	tripped := func(on bool) string {
		if on {
			return "1"
		}
		return "0"
	}
	failed := func(err error) string {
		switch err {
		case nil:
			return "-"
		case errBoom:
			return "B"
		case errBang:
			return "G"
		case errGoldenZap:
			return "Z"
		default:
			return "?"
		}
	}
	// trip returns the decisions of executions of a switch under a scope.
	trip := func(key failpoint.Switch, registry *failpoint.Registry, scope ...failpoint.ScopeValue) string {
		var out strings.Builder
		for range executions {
			out.WriteString(tripped(key.Trip(registry, scope...)))
		}
		return out.String()
	}
	fail := func(key failpoint.FaultKey, registry *failpoint.Registry, scope ...failpoint.ScopeValue) string {
		var out strings.Builder
		for range executions {
			out.WriteString(failed(key.Fail(context.Background(), registry, scope...)))
		}
		return out.String()
	}

	// The multi-fault digests changed when the fault pick got its own salt.
	for _, tc := range []struct {
		name string
		set  failpoint.RuleSet
		run  func(*failpoint.Registry) string
		want string
	}{
		{
			name: "switch at 0.5",
			set: failpoint.RuleSet{
				Seed: 1,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       0.5,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "aba21c42cddf5ffe",
		},
		{
			name: "switch at 0.1",
			set: failpoint.RuleSet{
				Seed: 42,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       0.1,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "826bae77d04b22ea",
		},
		{
			name: "switch at 0.9",
			set: failpoint.RuleSet{
				Seed: 7,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       0.9,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "f6a3bfe9332ef587",
		},
		{
			name: "switch at 1",
			set: failpoint.RuleSet{
				Seed: 3,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       1,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "6f631ea1d7c68b37",
		},
		{
			name: "switch at 0",
			set: failpoint.RuleSet{
				Seed: 3,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       0,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "b384feb94474000a",
		},
		{
			name: "a pattern with activation 0.5 over two switches",
			set: failpoint.RuleSet{
				Seed: 3,
				Rules: []failpoint.Rule{{
					Key:                   "*",
					ActivationProbability: 0.5,
					FireProbability:       0.3,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r) + "|" + trip(scopeSwitch, r)
			},
			want: "720f3cfcc070ea91",
		},
		{
			name: "an active pattern over two switches",
			set: failpoint.RuleSet{
				Seed: 4,
				Rules: []failpoint.Rule{{
					Key:                   "*",
					ActivationProbability: 0.5,
					FireProbability:       0.3,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r) + "|" + trip(scopeSwitch, r)
			},
			want: "d9fa8d8b78b43692",
		},
		{
			name: "a switch with a counter per scope",
			set: failpoint.RuleSet{
				Seed: 9,
				Rules: []failpoint.Rule{{
					Key:                   "scope.a",
					ActivationProbability: 1,
					FireProbability:       0.4,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(scopeSwitch, r, tenant.Is("acme")) + "|" + trip(scopeSwitch, r, tenant.Is("globex")) + "|" + trip(scopeSwitch, r)
			},
			want: "ab8b20c9aad1bc3c",
		},
		{
			name: "errors at 0.4 and 0.3",
			set: failpoint.RuleSet{
				Seed: 5,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       0.4 + 0.3,
					Faults: []failpoint.Fault{
						fault(0.4, errBoom),
						fault(0.3, errBang),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "c967ebccd2724eaf",
		},
		{
			name: "errors that add up to 1",
			set: failpoint.RuleSet{
				Seed: 11,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       0.5 + 0.5,
					Faults: []failpoint.Fault{
						fault(0.5, errBoom),
						fault(0.5, errBang),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "6c180de376299174",
		},
		{
			name: "one error always fires",
			set: failpoint.RuleSet{
				Seed: 2,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       1,
					Faults: []failpoint.Fault{
						fault(0, errBang),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "0cd41decb22780cf",
		},
		{
			name: "errors that add up to 1 with rounding",
			set: failpoint.RuleSet{
				Seed: 4,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       0.1 + 0.2 + 0.7,
					Faults: []failpoint.Fault{
						fault(0.1, errBoom),
						fault(0.2, errBang),
						fault(0.7, errGoldenZap),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "8167e46f5a2e9c5c",
		},
		{
			name: "small weights",
			set: failpoint.RuleSet{
				Seed: 8,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       0.01 + 0.02,
					Faults: []failpoint.Fault{
						fault(0.01, errBoom),
						fault(0.02, errBang),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "b980401e9cdade26",
		},
		{
			name: "errors with activation 0.5 and a counter per scope",
			set: failpoint.RuleSet{
				Seed: 6,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 0.5,
					FireProbability:       0.5 + 0.25,
					Faults: []failpoint.Fault{
						fault(0.5, errBoom),
						fault(0.25, errBang),
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r, tenant.Is("acme")) + "|" + fail(errorRuleKey, r, tenant.Is("globex"))
			},
			want: "05b12e584f0f5de8",
		},
		{
			name: "faults with a list of errors",
			set: failpoint.RuleSet{
				Seed: 12,
				Rules: []failpoint.Rule{{
					Key:                   "errrule.a",
					ActivationProbability: 1,
					FireProbability:       0.3 + 0.2,
					Faults: []failpoint.Fault{
						{
							Weight: 0.3,
							Errors: []error{errBoom, errBang, errGoldenZap},
						},
						{
							Weight: 0.2,
							Errors: []error{errBang},
						},
					},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return fail(errorRuleKey, r)
			},
			want: "f395040eab53364a",
		},
		{
			name: "faults of a switch",
			set: failpoint.RuleSet{
				Seed: 13,
				Rules: []failpoint.Rule{{
					Key:                   "test.switch",
					ActivationProbability: 1,
					FireProbability:       0.35,
					Faults:                []failpoint.Fault{{}},
				}},
			},
			run: func(r *failpoint.Registry) string {
				return trip(testSwitch, r)
			},
			want: "232ea3ec2eaaa544",
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(tc.set))
			sum := sha256.Sum256([]byte(tc.run(registry)))
			s.Equal(tc.want, hex.EncodeToString(sum[:8]), "decisions changed")
		})
	}
}
