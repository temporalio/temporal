package failpoint_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

var (
	errorRuleKey   = failpoint.NewFaultKey("errrule.a", "A fault key for rule tests.")
	exactOnlyFault = failpoint.NewFaultKey("errrule.exactonly", "An ExactOnly fault key for rule tests.", failpoint.ExactOnly)
	errBoom        = failpoint.DeclareError("errrule.Boom", errors.New("boom"))
	errBang        = failpoint.DeclareError("errrule.Bang", errors.New("bang"))
)

type errorWithPayload struct{ payload any }

func (errorWithPayload) Error() string { return "error with payload" }

type zeroLengthArrayError [0]struct{ Data []byte }

func (zeroLengthArrayError) Error() string { return "zero-length array error" }

type floatError float64

func (floatError) Error() string { return "float error" }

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
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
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

		s.NoError(registry.SetRules(failpoint.RuleSet{
			Seed: 1,
			Rules: []failpoint.Rule{{
				Key:                   "*",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
			}},
		}))
		s.False(registry.ClearRules(set), "the rules differ")
		s.True(testSwitch.Trip(registry))
	})

	s.Run("does nothing for a registry without rules", func(s *rulesSuite) {
		s.False(failpoint.NewRegistry().ClearRules(set))
	})
}

func fault(weight float64, errs ...error) failpoint.Fault {
	return failpoint.Fault{
		Weight: weight,
		Errors: errs,
	}
}

func (s *rulesSuite) TestRuleValidation() {
	set := func(rules ...failpoint.Rule) failpoint.RuleSet {
		return failpoint.RuleSet{Seed: 1, Rules: rules}
	}
	scoped := func(key failpoint.KeyPattern, scope failpoint.Matcher) failpoint.Rule {
		return failpoint.Rule{
			Key:                   key,
			Scope:                 scope,
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{fault(0)},
		}
	}
	byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
	tenantAndRegion := byTenant.And(byRegion)
	switchFaults := []failpoint.Fault{{}}
	boom := []failpoint.Fault{fault(0, errBoom)}
	switchPattern := failpoint.Rule{
		Key:             "*",
		FireProbability: 0,
		Faults:          switchFaults,
	}
	errorPattern := failpoint.Rule{
		Key:                   "*",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0, errBoom)},
	}
	exactFault := failpoint.Rule{
		Key:                   "errrule.a",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0, errBoom)},
	}
	faultSet := func(faults ...failpoint.Fault) failpoint.RuleSet {
		rule := exactFault
		rule.Faults = faults
		return set(rule)
	}
	delay := &failpoint.Delay{Max: time.Second}
	exactDelay := delayRule("errrule.a", delay)

	duplicateErrors := make([]error, 20000)
	for i := range duplicateErrors {
		duplicateErrors[i] = errors.New("an error")
	}
	duplicateErrors[len(duplicateErrors)-1] = duplicateErrors[0]

	for _, tc := range []struct {
		name    string
		set     failpoint.RuleSet
		wantErr string
	}{
		{
			name: "switch pattern",
			set: set(failpoint.Rule{
				Key:             "test.*",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
		},
		{
			name: "pattern that matches no key",
			set: set(failpoint.Rule{
				Key:             "nothing.*",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
		},
		{
			name: "declared switch key",
			set: set(failpoint.Rule{
				Key:             "test.switch",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
		},
		{
			name: "declared fault key",
			set:  set(exactFault),
		},
		{
			name: "ExactOnly fault key",
			set: set(failpoint.Rule{
				Key:                   "errrule.exactonly",
				ActivationProbability: 1,
				FireProbability:       0.5,
				Faults:                boom,
			}),
		},
		{
			name: "switch rule for a fault key",
			set: set(failpoint.Rule{
				Key:             "test.fault",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
			wantErr: `rules[0] (key "test.fault"): key "test.fault" is not a switch`,
		},
		{
			name: "error rule for a switch key",
			set: set(failpoint.Rule{
				Key:                   "test.switch",
				ActivationProbability: 1,
				FireProbability:       0.5,
				Faults:                boom,
			}),
			wantErr: `rules[0] (key "test.switch"): key "test.switch" is not a fault key`,
		},
		{
			name:    "a delay on a switch key",
			set:     set(delayRule("test.switch", delay)),
			wantErr: `key "test.switch" is not a fault key`,
		},
		{
			name: "a delay on an ExactOnly fault key",
			set:  set(delayRule("errrule.exactonly", delay)),
		},
		{
			name: "undeclared switch key",
			set: set(failpoint.Rule{
				Key:             "test.swich",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
			wantErr: `rules[0] (key "test.swich"): key "test.swich" is not declared; declared keys: `,
		},
		{
			name: "undeclared fault key",
			set: set(failpoint.Rule{
				Key:                   "errrule.undeclared",
				ActivationProbability: 1,
				FireProbability:       0.5,
				Faults:                boom,
			}),
			wantErr: `rules[0] (key "errrule.undeclared"): key "errrule.undeclared" is not declared; declared keys: `,
		},
		{
			name: "the error lists the declared keys",
			set: set(failpoint.Rule{
				Key:             "unknown",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
			wantErr: "test.only, test.switch",
		},
		{
			name:    "empty key",
			set:     set(failpoint.Rule{}),
			wantErr: "rules[0]: key must not be empty",
		},
		{
			name: "activation above 1",
			set: set(failpoint.Rule{
				Key:                   "*",
				ActivationProbability: 1.5,
				FireProbability:       0,
				Faults:                switchFaults,
			}),
			wantErr: `rules[0] (key "*"): activationProbability 1.5 is not in [0, 1]`,
		},
		{
			name: "no faults",
			set: set(failpoint.Rule{
				Key:                   "*",
				ActivationProbability: 1,
			}),
			wantErr: `rules[0] (key "*"): faults must not be empty`,
		},
		{
			name: "negative fire probability",
			set: set(failpoint.Rule{
				Key:                   "*",
				ActivationProbability: 1,
				FireProbability:       -0.1,
				Faults:                switchFaults,
			}),
			wantErr: `rules[0] (key "*"): fireProbability -0.1 is not in [0, 1]`,
		},
		{
			name: "fire probability above 1",
			set: set(failpoint.Rule{
				Key:                   "*",
				ActivationProbability: 1,
				FireProbability:       1.1,
				Faults:                switchFaults,
			}),
			wantErr: `rules[0] (key "*"): fireProbability 1.1 is not in [0, 1]`,
		},
		{
			name: "NaN fire probability",
			set: set(failpoint.Rule{
				Key:                   "*",
				ActivationProbability: 1,
				FireProbability:       math.NaN(),
				Faults:                switchFaults,
			}),
			wantErr: `rules[0] (key "*"): fireProbability NaN is not in [0, 1]`,
		},
		{
			name:    "negative weight",
			set:     faultSet(fault(-0.1, errBoom)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].weight -0.1 must be finite and not negative`,
		},
		{
			name:    "NaN weight",
			set:     faultSet(fault(math.NaN(), errBoom)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].weight NaN must be finite and not negative`,
		},
		{
			name: "infinite weight in a later rule and fault",
			set: set(switchPattern, failpoint.Rule{
				Key:                   "errrule.a",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{fault(0.1, errBang), fault(math.Inf(1), errBoom)},
			}),
			wantErr: `rules[1] (key "errrule.a"): faults[1].weight +Inf must be finite and not negative`,
		},
		{
			name: "weights can exceed 1",
			set:  faultSet(fault(1.5, errBoom), fault(2, errBang)),
		},
		{
			name:    "sum of weights overflows",
			set:     faultSet(fault(math.MaxFloat64, errBoom), fault(math.MaxFloat64, errBang)),
			wantErr: `rules[0] (key "errrule.a"): faults total weight must be finite`,
		},
		{
			name: "largest finite total weight",
			set:  faultSet(fault(math.MaxFloat64/2, errBoom), fault(math.MaxFloat64/2, errBang)),
		},
		{
			name: "the same error in two faults",
			set:  faultSet(fault(0.25, errBoom), fault(0.25, errBoom)),
		},
		{
			name: "several errors in one fault",
			set:  faultSet(fault(1, errBoom, errBang)),
		},
		{
			name:    "a bare fault with an error fault",
			set:     faultSet(fault(0.2), fault(0.2, errBoom)),
			wantErr: `rules[0] (key "errrule.a"): faults[1] mixes faults that trip a switch with faults that delay or return errors`,
		},
		{
			name: "a delay with an error",
			set: faultSet(failpoint.Fault{
				Delay:  delay,
				Errors: []error{errBoom},
			}),
		},
		{
			name: "delay and error faults in the same rule",
			set:  faultSet(failpoint.Fault{Delay: delay}, fault(2, errBoom)),
		},
		{
			name:    "a delay fault with a bare fault",
			set:     faultSet(fault(1), failpoint.Fault{Delay: delay}),
			wantErr: "mixes faults that trip a switch with faults that delay or return errors",
		},
		{
			name:    "a delay with a negative minimum",
			set:     set(delayRule("*", &failpoint.Delay{Min: -1, Max: 1})),
			wantErr: "faults[0].delay: minimum must be nonnegative",
		},
		{
			name:    "a delay with a zero maximum",
			set:     set(delayRule("*", &failpoint.Delay{})),
			wantErr: "faults[0].delay: maximum must be positive",
		},
		{
			name:    "a delay with a reversed range",
			set:     set(delayRule("*", &failpoint.Delay{Min: 2, Max: 1})),
			wantErr: "faults[0].delay: maximum must be at least the minimum",
		},
		{
			name:    "nil error",
			set:     faultSet(fault(1, nil)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is a nil error`,
		},
		{
			name:    "nil error after valid errors",
			set:     faultSet(fault(1, errBoom, errBang, nil)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[2] is a nil error`,
		},
		{
			name:    "typed-nil error",
			set:     faultSet(fault(1, (*errorWithPayload)(nil))),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is a typed-nil error of type *failpoint_test.errorWithPayload`,
		},
		{
			name:    "incomparable interface field",
			set:     faultSet(fault(1, errorWithPayload{payload: []int{1}})),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is not comparable`,
		},
		{
			name:    "incomparable zero-length array",
			set:     faultSet(fault(1, zeroLengthArrayError{})),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is not comparable`,
		},
		{
			name:    "incomparable array in an interface field",
			set:     faultSet(fault(1, errorWithPayload{payload: zeroLengthArrayError{}})),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is not comparable`,
		},
		{
			name:    "error unequal to itself",
			set:     faultSet(fault(1, floatError(math.NaN()))),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[0] is unequal to itself`,
		},
		{
			name:    "duplicate error within one fault",
			set:     faultSet(fault(1, errBoom, errBoom)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[1] duplicates faults[0].errors[0]`,
		},
		{
			name:    "duplicate error at the end of a long list",
			set:     faultSet(fault(1, duplicateErrors...)),
			wantErr: `rules[0] (key "errrule.a"): faults[0].errors[19999] duplicates faults[0].errors[0]`,
		},
		{
			name: "duplicate switch rules",
			set: set(
				failpoint.Rule{
					Key:             "a.*",
					FireProbability: 0,
					Faults:          switchFaults,
				},
				failpoint.Rule{
					Key:             "a.*",
					FireProbability: 0,
					Faults:          switchFaults,
				},
			),
			wantErr: `rules[1]: duplicates rules[0] for key "a.*" with scope any scope and the same kind`,
		},
		{
			name: "same key with different scopes",
			set: set(
				failpoint.Rule{
					Key:             "a.*",
					Scope:           byTenant,
					FireProbability: 0,
					Faults:          switchFaults,
				},
				failpoint.Rule{
					Key:             "a.*",
					FireProbability: 0,
					Faults:          switchFaults,
				},
			),
		},
		{
			name:    "exact key after pattern",
			set:     set(scoped("test.*", failpoint.AnyScope), scoped("test.switch", failpoint.AnyScope)),
			wantErr: `rules[1]: key "test.switch" with scope any scope is never reached because rules[0] (key "test.*", scope any scope) decides first`,
		},
		{
			name:    "pattern after broader pattern",
			set:     set(scoped("*", failpoint.AnyScope), scoped("test.*", failpoint.AnyScope)),
			wantErr: `rules[1]: key "test.*" with scope any scope is never reached because rules[0]`,
		},
		{
			name:    "same scope",
			set:     set(scoped("test.*", tenantAndRegion), scoped("test.switch", byRegion.And(byTenant))),
			wantErr: `rules[1]: key "test.switch" with scope region=eu and tenant=acme is never reached because rules[0]`,
		},
		{
			name:    "earlier scope is a subset",
			set:     set(scoped("test.*", byTenant), scoped("test.switch", tenantAndRegion)),
			wantErr: `rules[1]: key "test.switch" with scope region=eu and tenant=acme is never reached because rules[0]`,
		},
		{
			name: "earlier scope is a superset",
			set:  set(scoped("test.*", tenantAndRegion), scoped("test.switch", byTenant)),
		},
		{
			name: "same tenant with different regions",
			set:  set(scoped("test.*", tenantAndRegion), scoped("test.switch", byTenant.And(region.Matches("us")))),
		},
		{
			name:    "any scope before a scope",
			set:     set(scoped("test.*", failpoint.AnyScope), scoped("test.switch", tenantAndRegion)),
			wantErr: `rules[1]: key "test.switch" with scope region=eu and tenant=acme is never reached because rules[0]`,
		},
		{
			name: "exact key before pattern",
			set:  set(scoped("test.switch", failpoint.AnyScope), scoped("test.*", failpoint.AnyScope)),
		},
		{
			name: "scope before any scope",
			set:  set(scoped("test.*", byTenant), scoped("test.switch", failpoint.AnyScope)),
		},
		{
			name: "other scope",
			set:  set(scoped("test.*", byTenant), scoped("test.switch", tenant.Matches("globex"))),
		},
		{
			name: "other keys",
			set:  set(scoped("other.*", failpoint.AnyScope), scoped("test.switch", failpoint.AnyScope)),
		},
		{
			name: "switch pattern before exact fault",
			set:  set(switchPattern, exactFault),
		},
		{
			name: "error pattern before exact switch",
			set: set(errorPattern, failpoint.Rule{
				Key:             "test.switch",
				FireProbability: 0,
				Faults:          switchFaults,
			}),
		},
		{
			name:    "error pattern before exact fault",
			set:     set(errorPattern, exactFault),
			wantErr: `rules[1]: key "errrule.a" with scope any scope is never reached because rules[0]`,
		},
		{
			name:    "a delay rule twice",
			set:     set(exactDelay, exactDelay),
			wantErr: `rules[1]: duplicates rules[0] for key "errrule.a"`,
		},
		{
			name:    "a delay pattern before an exact delay",
			set:     set(delayRule("errrule.*", delay), exactDelay),
			wantErr: `rules[1]: key "errrule.a" with scope any scope is never reached because rules[0]`,
		},
		{
			name:    "an error pattern before an exact delay",
			set:     set(errorPattern, exactDelay),
			wantErr: `rules[1]: key "errrule.a" with scope any scope is never reached because rules[0]`,
		},
		{
			name:    "a delay pattern before an exact error",
			set:     set(delayRule("errrule.*", delay), exactFault),
			wantErr: `rules[1]: key "errrule.a" with scope any scope is never reached because rules[0]`,
		},
		{
			name: "duplicate error rules",
			set: set(
				errorPattern,
				failpoint.Rule{
					Key:                   "*",
					ActivationProbability: 1,
					FireProbability:       1,
					Faults:                []failpoint.Fault{fault(0, errBang)},
				},
			),
			wantErr: `rules[1]: duplicates rules[0] for key "*" with scope any scope and the same kind`,
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			err := failpoint.NewRegistry().SetRules(tc.set)
			if tc.wantErr == "" {
				s.NoError(err)
				return
			}
			s.ErrorContains(err, tc.wantErr)
		})
	}
}

func (s *rulesSuite) TestRuleEqual() {
	boom, bang := fault(0.5, errBoom), fault(0.5, errBang)
	rule := failpoint.Rule{
		Key:                   "errrule.a",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{boom, bang},
	}
	withFaults := func(faults ...failpoint.Fault) failpoint.Rule {
		other := rule
		other.Faults = faults
		return other
	}
	differentFire := rule
	differentFire.FireProbability = 0.5
	weighted := withFaults(fault(0.4, errBoom), fault(0.3, errBang))
	incomparable := withFaults(fault(1, errorWithPayload{payload: zeroLengthArrayError{}}))
	for _, tc := range []struct {
		name        string
		left, right failpoint.Rule
		want        bool
	}{
		{"equal faults", rule, withFaults(boom, bang), true},
		{"different order with equal weights", rule, withFaults(bang, boom), false},
		{"different fire probability", rule, differentFire, false},
		{"different weight", rule, withFaults(fault(0.25, errBoom), bang), false},
		{"same message from a different error", rule, withFaults(fault(0.5, errors.New("boom")), bang), false},
		{"no faults", rule, withFaults(), false},
		{"incomparable error", incomparable, incomparable, false},
		{"same rule", weighted, weighted, true},
		{"different order with unequal weights", weighted, withFaults(weighted.Faults[1], weighted.Faults[0]), false},
		{"different error list", weighted, withFaults(fault(0.4, errBoom, errBang), weighted.Faults[1]), false},
		{
			name: "a delay against none",
			left: rule,
			right: withFaults(failpoint.Fault{
				Weight: boom.Weight,
				Delay:  &failpoint.Delay{Max: time.Second},
				Errors: boom.Errors,
			}, bang),
		},
		{
			name:  "equal delays",
			left:  delayRule("*", &failpoint.Delay{Max: time.Second}),
			right: delayRule("*", &failpoint.Delay{Max: time.Second}),
			want:  true,
		},
		{
			name:  "different delays",
			left:  delayRule("*", &failpoint.Delay{Max: time.Second}),
			right: delayRule("*", &failpoint.Delay{Max: 2 * time.Second}),
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Equal(tc.want, tc.left.Equal(tc.right))
		})
	}
}

func (s *rulesSuite) TestDraws() {
	s.Run("the fire sequence is a function of the seed", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "seq.*",
			ActivationProbability: 1,
			FireProbability:       0.5,
			Faults:                []failpoint.Fault{{}},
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

	// For this seed the first draw of the key is the last number of the draw grid, which a probability
	// just below 1 must not trip.
	s.Run("one fault just below the top of the draw grid", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			FireProbability:       1 - 0x1p-53,
			Faults:                []failpoint.Fault{fault(0)},
		}
		registry := s.newRulesRegistry(18062595791057884922, rule)
		s.False(testSwitch.Trip(registry))
	})

	s.Run("activation is decided once per key and rule", func(s *rulesSuite) {
		registry := s.newRulesRegistry(7, failpoint.Rule{
			Key:                   "act.*",
			ActivationProbability: 0.5,
			FireProbability:       1,
			Faults:                []failpoint.Fault{{}},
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

func (s *rulesSuite) TestWeightedErrorDraws() {
	rule := failpoint.Rule{
		Key:                   "errrule.a",
		ActivationProbability: 1,
		FireProbability:       0.4 + 0.3,
		Faults:                []failpoint.Fault{fault(0.4, errBoom), fault(0.3, errBang)},
	}
	reversed := rule
	reversed.Faults = []failpoint.Fault{rule.Faults[1], rule.Faults[0]}
	for _, tc := range []struct {
		name string
		rule failpoint.Rule
		want string
	}{
		{
			name: "weighted errors",
			rule: rule,
			want: "BG-BGGG-GB--GGBBG-BBB-BGGBB-B-BB",
		},
		{
			name: "reversed choices",
			rule: reversed,
			want: "GB-GBBB-BG--BBGGB-GGG-BBBGG-B-GG",
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			registry := s.newRulesRegistry(3, tc.rule)
			first := s.faultSequence(registry, 8)
			equal := tc.rule
			equal.Faults = slices.Clone(equal.Faults)
			other := failpoint.Rule{
				Key:                   "other.*",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
			}
			s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 3, Rules: []failpoint.Rule{other, equal}}))
			s.Equal(tc.want, first+s.faultSequence(registry, 24))

			reordered := tc.rule
			reordered.Faults = slices.Clone(tc.rule.Faults)
			slices.Reverse(reordered.Faults)
			s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 3, Rules: []failpoint.Rule{other, reordered}}))
			fresh := s.newRulesRegistry(3, reordered)
			s.Equal(s.faultSequence(fresh, 32), s.faultSequence(registry, 32))
		})
	}
}

func (s *rulesSuite) TestFaultDraws() {
	const (
		grid             = uint64(1 << 53)
		midpointDrawSeed = 16966684795725752059
		maximumDrawSeed  = 12247796105604890312

		// These seeds place the first error-pick draw at the named point on the grid.
		firstPick          = 3001225152459230287
		beforeMidpointPick = 7000973299855715223
		middlePick         = 4233541839695891448
		lastPick           = 6384264797211621206
	)
	last := errors.New("last weighted error")
	type drawCase struct {
		name            string
		seed            uint64
		drawSalt        uint64
		wantDraw        uint64
		fireProbability float64
		faults          []failpoint.Fault
		want            error
	}
	cases := []drawCase{
		{
			name:            "fault pick just below the first cutoff",
			seed:            midpointDrawSeed ^ failpoint.FaultPickSalt,
			drawSalt:        failpoint.FaultPickSalt,
			wantDraw:        grid / 2,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0.5+0x1p-53, errBoom),
				fault(0.5-0x1p-53, errBang),
			},
			want: errBoom,
		},
		{
			name:            "running sum rounds down",
			seed:            midpointDrawSeed ^ failpoint.FaultPickSalt,
			drawSalt:        failpoint.FaultPickSalt,
			wantDraw:        grid / 2,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0.5, errBoom),
				fault(0x1p-54, errBang),
				fault(0.5, last),
			},
			want: errBang,
		},
		{
			name:            "running correction rounds down",
			seed:            midpointDrawSeed ^ failpoint.FaultPickSalt,
			drawSalt:        failpoint.FaultPickSalt,
			wantDraw:        grid / 2,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0.5-0x1p-54, errBoom),
				fault(0x1p-110, errors.New("tiny weighted error")),
				fault(0x1p-55, errors.New("small weighted error")),
				fault(0x1p-57-0x1p-110, errors.New("complementary weighted error")),
				fault(0x1p-55, errBang),
				fault(0.5, last),
			},
			want: errBang,
		},
		{
			name:            "exact total of one",
			seed:            maximumDrawSeed ^ failpoint.FaultPickSalt,
			drawSalt:        failpoint.FaultPickSalt,
			wantDraw:        grid - 1,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0.5, errBoom),
				fault(0x1p-54, errBang),
				fault(0x1p-54, errors.New("small weighted error")),
				fault(0.5-0x1p-53, last),
			},
			want: last,
		},
		{
			name:            "maximum draw belongs to an earlier fault",
			seed:            maximumDrawSeed ^ failpoint.FaultPickSalt,
			drawSalt:        failpoint.FaultPickSalt,
			wantDraw:        grid - 1,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0.5, errBoom),
				fault(0x1p-54, errBang),
				fault(0x1p-55, errors.New("small weighted error")),
				fault(0.5-0x1p-53, last),
				fault(0x1p-55, errors.New("final weighted error")),
			},
			want: last,
		},
		{
			name:            "fire probability 1 includes the largest fire draw",
			seed:            maximumDrawSeed,
			wantDraw:        grid - 1,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(1, last),
				fault(3, last),
			},
			want: last,
		},
		// A fire probability of 1 minus 2^-53 does not reach the last draw.
		{
			name:            "a fire probability just below 1 leaves the largest draw to no error",
			seed:            maximumDrawSeed,
			wantDraw:        grid - 1,
			fireProbability: 1 - 0x1p-53,
			faults: []failpoint.Fault{
				fault(1, last),
				fault(3, last),
			},
		},
		{
			name:            "just before the error pick midpoint",
			seed:            beforeMidpointPick,
			drawSalt:        failpoint.ErrorPickSalt,
			wantDraw:        grid/2 - 1,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0, errBoom, errBang),
			},
			want: errBoom,
		},
		{
			name:            "at the error pick midpoint",
			seed:            middlePick,
			drawSalt:        failpoint.ErrorPickSalt,
			wantDraw:        grid / 2,
			fireProbability: 1,
			faults: []failpoint.Fault{
				fault(0, errBoom, errBang),
			},
			want: errBang,
		},
	}

	// The product of a draw and the number of errors does not fit in 64 bits above 2048 errors.
	errs := make([]error, 100000)
	for i := range errs {
		errs[i] = errors.New("an error")
	}
	for _, n := range []int{1, 2, 3, 2048, 2049, 4096, len(errs)} {
		faults := []failpoint.Fault{fault(0, errs[:n]...)}
		cases = append(cases,
			drawCase{
				name:            fmt.Sprintf("the first of %d errors", n),
				seed:            firstPick,
				drawSalt:        failpoint.ErrorPickSalt,
				wantDraw:        0,
				fireProbability: 1,
				faults:          faults,
				want:            errs[0],
			},
			drawCase{
				name:            fmt.Sprintf("the last of %d errors", n),
				seed:            lastPick,
				drawSalt:        failpoint.ErrorPickSalt,
				wantDraw:        grid - 1,
				fireProbability: 1,
				faults:          faults,
				want:            errs[n-1],
			},
		)
	}

	for _, tc := range cases {
		s.Run(tc.name, func(s *rulesSuite) {
			rule := failpoint.Rule{
				Key:                   "errrule.a",
				ActivationProbability: 1,
				FireProbability:       tc.fireProbability,
				Faults:                tc.faults,
			}
			s.Equal(tc.wantDraw, failpoint.Draw(tc.seed^tc.drawSalt, errorRuleKey.Name(), 1))
			registry := s.newRulesRegistry(tc.seed, rule)
			got := errorRuleKey.Fail(s.Context(), registry)
			if tc.want == nil {
				s.NoError(got)
				return
			}
			s.Same(tc.want, got)
		})
	}
}

func (s *rulesSuite) TestFaultDistributions() {
	s.Run("errors of one fault have equal odds", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "errrule.a",
			ActivationProbability: 1,
			FireProbability:       1,
			Faults: []failpoint.Fault{
				fault(0, errBoom, errBang, errGoldenZap),
			},
		}
		const executions = 3000
		sequence := s.faultSequence(s.newRulesRegistry(7, rule), executions)

		s.Equal(sequence, s.faultSequence(s.newRulesRegistry(7, rule), executions), "the same seed picks the same errors")
		s.NotEqual(sequence, s.faultSequence(s.newRulesRegistry(8, rule), executions), "another seed picks other errors")
		for _, letter := range "BGZ" {
			// One third each, within a wide margin of the 1000 that equal odds give.
			s.InDelta(executions/3, strings.Count(sequence, string(letter)), 150, "errors with equal odds: %c", letter)
		}
		s.Zero(strings.Count(sequence, "-"), "a rule with fire probability 1 always fires")

		reordered := rule
		reordered.Faults = []failpoint.Fault{fault(0, errBang, errBoom, errGoldenZap)}
		s.NotEqual(sequence, s.faultSequence(s.newRulesRegistry(7, reordered), executions), "the order of the errors is part of the rule")
	})

	const executions = 5000
	type counts struct {
		boom, bang, missed int
	}
	for _, tc := range []struct {
		name            string
		fireProbability float64
		weights         [2]float64
		want            counts
	}{
		{
			name:            "faults fire in proportion to their weights",
			fireProbability: 0.375,
			weights:         [2]float64{2, 1},
			want: counts{
				boom:   1256,
				bang:   623,
				missed: 3121,
			},
		},
		{
			name:            "zero weight counts as one",
			fireProbability: 1,
			weights:         [2]float64{0, 3},
			want: counts{
				boom: 1222,
				bang: 3778,
			},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			rule := failpoint.Rule{
				Key:                   "errrule.a",
				ActivationProbability: 1,
				FireProbability:       tc.fireProbability,
				Faults: []failpoint.Fault{
					fault(tc.weights[0], errBoom),
					fault(tc.weights[1], errBang),
				},
			}
			sequence := s.faultSequence(s.newRulesRegistry(4, rule), executions)
			s.Equal(tc.want, counts{
				boom:   strings.Count(sequence, "B"),
				bang:   strings.Count(sequence, "G"),
				missed: strings.Count(sequence, "-"),
			})
		})
	}
}

func (s *rulesSuite) TestIndependentFaultDraws() {
	const seed, executions = 4, 5000
	rule := failpoint.Rule{
		Key:                   "errrule.a",
		ActivationProbability: 1,
		FireProbability:       0.2,
		Faults: []failpoint.Fault{
			fault(2, errBoom),
			fault(1, errBang),
		},
	}
	before := s.faultSequence(s.newRulesRegistry(seed, rule), executions)
	s.Contains(before, "B")
	s.Contains(before, "G")

	for _, tc := range []struct {
		name            string
		fireProbability float64
		faults          []failpoint.Fault
		check           func(s *rulesSuite, after string)
	}{
		{
			name:            "raising fire probability adds fires and preserves assignments",
			fireProbability: 0.4,
			faults:          rule.Faults,
			check: func(s *rulesSuite, after string) {
				for i := range before {
					if before[i] != '-' {
						s.Equal(before[i], after[i], "execution %d", i+1)
					}
				}
				s.Less(strings.Count(after, "-"), strings.Count(before, "-"))
			},
		},
		{
			name:            "changing weights changes assignments and preserves fires",
			fireProbability: rule.FireProbability,
			faults: []failpoint.Fault{
				fault(1, errBoom),
				fault(2, errBang),
			},
			check: func(s *rulesSuite, after string) {
				for i := range before {
					s.Equal(before[i] != '-', after[i] != '-', "execution %d", i+1)
				}
				s.NotEqual(before, after)
			},
		},
		{
			name:            "splitting the last band preserves the earlier band",
			fireProbability: rule.FireProbability,
			// Splitting the last fault's weight keeps the first fault's share fixed.
			faults: []failpoint.Fault{
				fault(2, errBoom),
				fault(0.5, errBang),
				fault(0.5, errGoldenZap),
			},
			check: func(s *rulesSuite, after string) {
				s.Contains(after, "Z")
				s.Equal(before, strings.ReplaceAll(after, "Z", "G"))
			},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			changed := rule
			changed.FireProbability = tc.fireProbability
			changed.Faults = tc.faults
			tc.check(s, s.faultSequence(s.newRulesRegistry(seed, changed), executions))
		})
	}
}

// faultSequence returns what the rule decides for executions of the fault key, as one letter each.
func (s *rulesSuite) faultSequence(registry *failpoint.Registry, executions int) string {
	s.T().Helper()
	ctx := s.Context()
	var out strings.Builder
	for range executions {
		switch err := errorRuleKey.Fail(ctx, registry); err {
		case nil:
			out.WriteByte('-')
		case errBoom:
			out.WriteByte('B')
		case errBang:
			out.WriteByte('G')
		case errGoldenZap:
			out.WriteByte('Z')
		default:
			s.FailNow("unexpected error", "%v", err)
		}
	}
	return out.String()
}

func (s *rulesSuite) TestSwitchRegistrationOverridesRules() {
	registry := s.newRulesRegistry(1, failpoint.Rule{
		Key:                   "test.switch",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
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
}

func (s *rulesSuite) TestRuleKindFilteringAndRegistrationPrecedence() {
	alwaysSwitch := failpoint.Rule{
		Key:                   "*",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0)},
	}
	alwaysError := failpoint.Rule{
		Key:                   "*",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0, errBoom)},
	}
	exactSwitch := failpoint.Rule{
		Key:                   "test.only",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0)},
	}
	exactError := failpoint.Rule{
		Key:                   "errrule.exactonly",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0, errBang)},
	}

	first := failpoint.Rule{
		Key:             "errrule.a",
		Scope:           tenant.Matches("acme").And(region.Matches("eu")),
		FireProbability: 1,
		Faults:          []failpoint.Fault{fault(0, errBoom)},
	}
	later := failpoint.Rule{
		Key:                   "errrule.a",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(0, errBang)},
	}
	type outcome struct {
		switchOn     bool
		err          error
		exactOnlyOn  bool
		exactOnlyErr error
	}
	for _, tc := range []struct {
		name     string
		rules    []failpoint.Rule
		register bool
		enabled  bool
		scope    failpoint.Scope
		want     outcome
	}{
		{name: "switch rule only", rules: []failpoint.Rule{alwaysSwitch}, want: outcome{switchOn: true}},
		{name: "error rule only", rules: []failpoint.Rule{alwaysError}, want: outcome{err: errBoom}},
		{name: "switch rule before error rule", rules: []failpoint.Rule{alwaysSwitch, alwaysError}, want: outcome{switchOn: true, err: errBoom}},
		{name: "error rule before switch rule", rules: []failpoint.Rule{alwaysError, alwaysSwitch}, want: outcome{switchOn: true, err: errBoom}},
		{name: "disabled registrations apply", rules: []failpoint.Rule{alwaysSwitch, alwaysError}, register: true, scope: failpoint.Scope{tenant.Is("acme")}},
		{
			name: "enabled registrations apply", rules: []failpoint.Rule{{
				Key:             "*",
				FireProbability: 0,
				Faults:          []failpoint.Fault{{}},
			}, alwaysError},
			register: true, enabled: true, scope: failpoint.Scope{tenant.Is("acme")}, want: outcome{switchOn: true, err: errBang},
		},
		{
			name: "registrations in another scope", rules: []failpoint.Rule{alwaysSwitch, alwaysError},
			register: true, scope: failpoint.Scope{tenant.Is("globex")}, want: outcome{switchOn: true, err: errBoom},
		},
		{
			name: "the first matching error rule decides even if inactive", rules: []failpoint.Rule{first, later},
			scope: failpoint.Scope{tenant.Is("acme"), region.Is("eu")},
		},
		{
			name: "an error rule for another scope does not decide", rules: []failpoint.Rule{first, later},
			scope: failpoint.Scope{tenant.Is("acme")}, want: outcome{err: errBang},
		},
		{
			name: "a named ExactOnly key fires after a pattern", rules: []failpoint.Rule{alwaysSwitch, alwaysError, exactSwitch, exactError},
			want: outcome{switchOn: true, err: errBoom, exactOnlyOn: true, exactOnlyErr: errBang},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			registry := s.newRulesRegistry(1, tc.rules...)
			if tc.register {
				switchFP, faultFP := failpoint.New(testSwitch), failpoint.New(errorRuleKey)
				if tc.enabled {
					switchFP.On()
					faultFP.Return(errBang)
				}
				registry.Set(switchFP, tenant.Matches("acme"))
				registry.Set(faultFP, tenant.Matches("acme"))
			}
			ctx := s.Context()
			s.Equal(tc.want, outcome{
				switchOn:     testSwitch.Trip(registry, tc.scope...),
				err:          errorRuleKey.FailWith(ctx, registry, nil, tc.scope...),
				exactOnlyOn:  exactOnlySwitch.Trip(registry, tc.scope...),
				exactOnlyErr: exactOnlyFault.Fail(ctx, registry, tc.scope...),
			})
			s.False(failpoint.Switch{}.Trip(registry, tc.scope...))
			s.NoError(failpoint.FaultKey{}.Fail(ctx, registry, tc.scope...))
			s.False(failpoint.UndeclaredSwitch(errorRuleKey.Name()).Trip(registry, tc.scope...))
		})
	}
}

func (s *rulesSuite) TestScope() {
	rule := failpoint.Rule{
		Key:                   "scope.*",
		ActivationProbability: 1,
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{}},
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
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
			},
			failpoint.Rule{
				Key:                   "scope.*",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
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
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
			},
			failpoint.Rule{
				Key:                   "scope.*",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{}},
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
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{}},
	}
	other := failpoint.Rule{
		Key:                   "other.*",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
	}
	key := failpoint.UndeclaredSwitch("keep.a")
	whole := sequence(s.newRulesRegistry(9, rule), key, 24)

	s.Run("an invalid list changes nothing", func(s *rulesSuite) {
		registry := s.newRulesRegistry(1, failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{{}},
		})
		s.Error(registry.SetRules(failpoint.RuleSet{
			Seed: 1,
			Rules: []failpoint.Rule{{
				Key:             "test.swich",
				FireProbability: 0,
				Faults:          []failpoint.Fault{{}},
			}},
		}))
		s.True(testSwitch.Trip(registry))
	})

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
		changed.FireProbability = 0.75
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 9, Rules: []failpoint.Rule{changed}}))
		s.Equal(sequence(s.newRulesRegistry(9, changed), key, 14), sequence(registry, key, 14))
	})

	s.Run("changing a matcher moves the rule to the new scope", func(s *rulesSuite) {
		scoped := rule
		scoped.FireProbability = 1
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

	s.Run("reloading an equal rule keeps the counters", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			FireProbability:       0.4,
			Faults:                []failpoint.Fault{fault(0)},
		}
		equal := rule
		equal.Faults = slices.Clone(rule.Faults)

		registry := s.newRulesRegistry(2, rule)
		first := sequence(registry, testSwitch, 100)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 2, Rules: []failpoint.Rule{equal}}))
		want := sequence(s.newRulesRegistry(2, rule), testSwitch, 200)
		s.Equal(want, first+sequence(registry, testSwitch, 100), "the reload continued the execution counter instead of restarting it")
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

// A caller that edits the slices of a rule after SetRules changes nothing that is installed, and
// installing the edited rule again replaces the rule that it no longer equals.
func (s *rulesSuite) TestSetRulesCopiesFaults() {
	s.Run("a fault of the list", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "errrule.a",
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{fault(0, errBoom)},
		}
		registry := s.newRulesRegistry(1, rule)
		rule.Faults[0] = failpoint.Fault{Errors: []error{errBang}}
		s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))

		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		s.Same(errBang, errorRuleKey.Fail(s.Context(), registry))
	})
	s.Run("an error of a fault", func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "errrule.a",
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{fault(0, errBoom)},
		}
		registry := s.newRulesRegistry(1, rule)
		rule.Faults[0].Errors[0] = errBang
		s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))

		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		s.Same(errBang, errorRuleKey.Fail(s.Context(), registry))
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
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{}},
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
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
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
	require.NoError(t, registry.SetRules(failpoint.RuleSet{
		Seed: 1,
		Rules: []failpoint.Rule{
			{
				Key:                   "alloc.hit.*",
				ActivationProbability: 1,
				FireProbability:       0.5,
				Faults:                []failpoint.Fault{{}},
			},
		},
	}))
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
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{}},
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
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{}},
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

// Two switch faults decide as one fault with the same fire probability.
func (s *rulesSuite) TestSwitchFireDrawsIgnoreFaultWeights() {
	rule := func(faults ...failpoint.Fault) failpoint.Rule {
		return failpoint.Rule{
			Key:                   "test.switch",
			ActivationProbability: 1,
			FireProbability:       0.5,
			Faults:                faults,
		}
	}
	multiple := sequence(s.newRulesRegistry(7, rule(fault(2), fault(3))), testSwitch, 200)
	single := sequence(s.newRulesRegistry(7, rule(fault(0))), testSwitch, 200)
	s.Equal(single, multiple)
}

func delayRule(key failpoint.KeyPattern, delay *failpoint.Delay) failpoint.Rule {
	return failpoint.Rule{
		Key:                   key,
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{Delay: delay}},
	}
}

func (s *rulesSuite) TestDelayDraws() {
	s.Synctest(func(s *rulesSuite) {
		rule := failpoint.Rule{
			Key:                   "*",
			ActivationProbability: 1,
			FireProbability:       0.5,
			Faults: []failpoint.Fault{{
				Delay: &failpoint.Delay{Min: time.Nanosecond, Max: 3 * time.Nanosecond},
			}},
		}
		run := func(registry *failpoint.Registry, key failpoint.FaultKey, n int, scope ...failpoint.ScopeValue) []time.Duration {
			results := make([]time.Duration, n)
			for i := range results {
				start := time.Now()
				s.NoError(key.Fail(s.Context(), registry, scope...))
				results[i] = time.Since(start)
				s.LessOrEqual(results[i], 3*time.Nanosecond)
			}
			return results
		}
		registry := s.newRulesRegistry(42, rule)
		want := run(registry, errorRuleKey, 64)
		for _, d := range []time.Duration{0, 1, 2, 3} {
			s.Contains(want, d)
		}
		s.Equal(want, run(registry, errorRuleKey, 64, tenant.Is("acme")))
		s.NotEqual(want, run(registry, testFault, 64))
		s.NotEqual(want, run(s.newRulesRegistry(43, rule), errorRuleKey, 64))

		registry = s.newRulesRegistry(42, rule)
		got := run(registry, errorRuleKey, 16)
		rule.Faults = []failpoint.Fault{{Delay: new(*rule.Faults[0].Delay)}}
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 42, Rules: []failpoint.Rule{rule}}))
		s.Equal(want, append(got, run(registry, errorRuleKey, 48)...))

		rule.ActivationProbability = 0
		s.Equal(make([]time.Duration, 16), run(s.newRulesRegistry(42, rule), errorRuleKey, 16))
	})
}

func (s *rulesSuite) TestSetRulesCopiesDelay() {
	s.Synctest(func(s *rulesSuite) {
		span := &failpoint.Delay{Min: time.Second, Max: time.Second}
		rule := delayRule("*", span)
		registry := s.newRulesRegistry(1, rule)
		*span = failpoint.Delay{Min: 2 * time.Second, Max: 2 * time.Second}

		start := time.Now()
		s.NoError(errorRuleKey.Fail(s.Context(), registry))
		s.Equal(time.Second, time.Since(start))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		start = time.Now()
		s.NoError(errorRuleKey.Fail(s.Context(), registry))
		s.Equal(2*time.Second, time.Since(start))
	})
}

func (s *rulesSuite) TestDelayFaultHoldsThenReturnsItsError() {
	s.Synctest(func(s *rulesSuite) {
		const delay = 20 * time.Millisecond
		rule := failpoint.Rule{
			Key:                   failpoint.KeyPattern(errorRuleKey.Name()),
			ActivationProbability: 1,
			FireProbability:       1,
			Faults: []failpoint.Fault{{
				Delay:  &failpoint.Delay{Min: delay, Max: delay},
				Errors: []error{errBoom},
			}},
		}
		registry := s.newRulesRegistry(1, rule)

		start := time.Now()
		s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))
		s.Equal(delay, time.Since(start))

		ctx, cancel := context.WithCancel(s.Context())
		cancel()
		s.ErrorIs(errorRuleKey.Fail(ctx, registry), context.Canceled)
	})
}

func (s *rulesSuite) TestRuleDelayRelease() {
	rule := delayRule(failpoint.KeyPattern(errorRuleKey.Name()), &failpoint.Delay{Min: time.Hour, Max: time.Hour})
	rule.Faults[0].Errors = []error{errBoom}
	set := failpoint.RuleSet{
		Seed:  1,
		Rules: []failpoint.Rule{rule},
	}
	for _, tc := range []struct {
		name       string
		update     func(*rulesSuite, *failpoint.Registry)
		keepsDelay bool
	}{
		{
			name: "set empty rules",
			update: func(s *rulesSuite, registry *failpoint.Registry) {
				s.NoError(registry.SetRules(failpoint.RuleSet{}))
			},
		},
		{
			name: "clear rules",
			update: func(s *rulesSuite, registry *failpoint.Registry) {
				s.True(registry.ClearRules(set))
			},
		},
		{
			name: "replace the rule",
			update: func(s *rulesSuite, registry *failpoint.Registry) {
				replacement := rule
				replacement.FireProbability = 0.5
				s.NoError(registry.SetRules(failpoint.RuleSet{
					Seed:  set.Seed,
					Rules: []failpoint.Rule{replacement},
				}))
			},
		},
		{
			name: "reapply equal rules",
			update: func(s *rulesSuite, registry *failpoint.Registry) {
				s.NoError(registry.SetRules(set))
			},
			keepsDelay: true,
		},
		{
			name: "keep the rule in a different set",
			update: func(s *rulesSuite, registry *failpoint.Registry) {
				other := delayRule(failpoint.KeyPattern(exactOnlyFault.Name()), rule.Faults[0].Delay)
				s.NoError(registry.SetRules(failpoint.RuleSet{
					Seed:  set.Seed,
					Rules: []failpoint.Rule{other, rule},
				}))
			},
			keepsDelay: true,
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Synctest(func(s *rulesSuite) {
				registry := s.newRulesRegistry(set.Seed, set.Rules...)
				ctx, cancel := context.WithCancel(s.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- errorRuleKey.Fail(ctx, registry) }()
				synctest.Wait()
				s.Empty(done)

				tc.update(s, registry)
				synctest.Wait()
				var wantErr error
				if tc.keepsDelay {
					s.Empty(done)
					cancel()
					synctest.Wait()
					wantErr = context.Canceled
				}
				s.Len(done, 1, "execution released without advancing time")
				s.ErrorIs(s.Rcv(done), wantErr)
			})
		})
	}
}

func (s *rulesSuite) TestDelayRuleKindAndPrecedence() {
	const delay = time.Second
	alwaysSwitch := failpoint.Rule{
		Key:                   "*",
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
	}
	alwaysDelay := delayRule("*", &failpoint.Delay{Min: delay, Max: delay})
	type outcome struct {
		switchOn bool
		delay    time.Duration
	}
	for _, tc := range []struct {
		name     string
		rules    []failpoint.Rule
		register bool
		want     outcome
	}{
		{
			name:  "delay rule only",
			rules: []failpoint.Rule{alwaysDelay},
			want:  outcome{delay: delay},
		},
		{
			name:  "switch rule before delay rule",
			rules: []failpoint.Rule{alwaysSwitch, alwaysDelay},
			want:  outcome{switchOn: true, delay: delay},
		},
		{
			name:  "delay rule before switch rule",
			rules: []failpoint.Rule{alwaysDelay, alwaysSwitch},
			want:  outcome{switchOn: true, delay: delay},
		},
		{
			name:     "a disabled fault registration overrides the delay rule",
			rules:    []failpoint.Rule{alwaysDelay},
			register: true,
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Synctest(func(s *rulesSuite) {
				registry := s.newRulesRegistry(1, tc.rules...)
				if tc.register {
					registry.Set(failpoint.New(errorRuleKey), tenant.Matches("acme"))
				}
				scope := failpoint.Scope{tenant.Is("acme")}
				switchOn := testSwitch.Trip(registry, scope...)
				start := time.Now()
				s.NoError(errorRuleKey.Fail(s.Context(), registry, scope...))
				s.Equal(tc.want, outcome{switchOn: switchOn, delay: time.Since(start)})
				start = time.Now()
				s.NoError(exactOnlyFault.Fail(s.Context(), registry, scope...))
				s.NoError(failpoint.FaultKey{}.Fail(s.Context(), registry, scope...))
				s.Zero(time.Since(start))
			})
		})
	}
}
