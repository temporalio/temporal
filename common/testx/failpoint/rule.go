package failpoint

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
)

var validRulePattern = regexp.MustCompile(`^[a-z0-9_.*]+$`)

// RuleSet is the rules of a registry and the seed of their draws. A seed only means something
// together with its rules.
type RuleSet struct {
	Seed  uint64
	Rules []Rule
}

func (s RuleSet) validate() error {
	rules := s.Rules
	for i, rule := range rules {
		if err := rule.validate(); err != nil {
			if rule.Key == "" {
				return fmt.Errorf("rules[%d]: %w", i, err)
			}
			return fmt.Errorf("rules[%d] (key %q): %w", i, rule.Key, err)
		}
		for j, earlier := range rules[:i] {
			if earlier.Key == rule.Key && earlier.Scope.Equal(rule.Scope) && earlier.kind() == rule.kind() {
				return fmt.Errorf("rules[%d]: duplicates rules[%d] for key %q with scope %s and the same kind", i, j, rule.Key, rule.Scope)
			}
			if earlier.shadows(rule) {
				return fmt.Errorf("rules[%d]: key %q with scope %s is never reached because rules[%d] (key %q, scope %s) decides first",
					i, rule.Key, rule.Scope, j, earlier.Key, earlier.Scope)
			}
		}
	}
	return nil
}

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule. Each execution of an activated key draws against FireProbability and the weights of
// its faults. The draws depend only on the seed, the key name and the execution number, so a seed
// replays the same decisions, if the executions of a key arrive in the same order. The number counts
// the executions of the key under the rule over all scopes that the rule matches.
// A Rule contains a Matcher, so it cannot be compared with == or used as a map key.
// Use Rule.Equal to compare rules.
type Rule struct {
	// Key selects the keys the rule applies to: switches, or fault keys if the faults delay or return
	// errors. A pattern never matches a key declared ExactOnly; only a rule that names the key exactly
	// fires it.
	Key KeyPattern
	// Scope selects the executions the rule applies to. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// FireProbability is the probability, in [0, 1], that an execution of an activated key fires.
	// It is decided on every execution.
	FireProbability float64
	// Faults are what the rule does to a fired execution. A rule has at least one fault, and the
	// same draw that decides whether the execution fires selects one in proportion to its weight.
	Faults []Fault
}

func (r Rule) validate() error {
	if r.Key == "" {
		return errors.New("key must not be empty")
	}
	if !validProbability(r.ActivationProbability) {
		return fmt.Errorf("activationProbability %v is not in [0, 1]", r.ActivationProbability)
	}
	if !validProbability(r.FireProbability) {
		return fmt.Errorf("fireProbability %v is not in [0, 1]", r.FireProbability)
	}
	if len(r.Faults) == 0 {
		return errors.New("faults must not be empty")
	}
	for i, fault := range r.Faults {
		if err := fault.validate(i); err != nil {
			return err
		}
		if fault.kind() != r.kind() {
			return fmt.Errorf("faults[%d] mixes faults that trip a switch with faults that delay or return errors", i)
		}
	}
	if total, _ := totalWeight(faultWeights(r.Faults)).Float64(); math.IsInf(total, 1) {
		return errors.New("faults total weight must be finite")
	}
	if r.Key.exact() {
		return validateExactKey(string(r.Key), r.kind())
	}
	if !validRulePattern.MatchString(string(r.Key)) {
		return errors.New("key patterns must use only lowercase letters, digits, underscores, dots, and '*'")
	}
	return nil
}

// kind is the kind of the keys that the rule applies to. It is the kind of its faults, which are all of
// one kind in a valid rule.
func (r Rule) kind() keyKind {
	return r.Faults[0].kind()
}

// Equal reports whether the rules have the same key, scope, probabilities, and faults in the same
// order. Incomparable errors are unequal.
func (r Rule) Equal(other Rule) bool {
	return r.Key == other.Key && r.Scope.Equal(other.Scope) &&
		r.ActivationProbability == other.ActivationProbability && r.FireProbability == other.FireProbability &&
		slices.EqualFunc(r.Faults, other.Faults, Fault.equal)
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case.
func (r Rule) shadows(later Rule) bool {
	if !r.Key.exact() && later.Key.exact() {
		if info, declared, _, _ := lookupKey(string(later.Key)); declared && info.exactOnly {
			return false
		}
	}
	return r.kind() == later.kind() && r.Key.matches(string(later.Key)) && r.Scope.subsetOf(later.Scope)
}

// Fault is one thing that a rule can do to an execution of a key, and its relative odds among
// the rule's faults.
type Fault struct {
	// Weight is the relative odds of this fault among the faults of the rule. Zero counts as one.
	// A weight must be finite and nonnegative.
	Weight float64
	// Delay holds the call before it goes on, or before it returns an error. The zero Delay is no delay.
	// A rules update that replaces or removes the rule releases a held call, which then goes on without
	// the fault: FaultKey.Fail returns nil, not the errors of the fault.
	Delay Delay
	// Errors are what the fault returns, one of them with equal odds on each execution. Each must be
	// non-nil, comparable, equal to itself, and unique within the fault. A fault without errors and
	// without Delay trips a switch, and all the faults of a rule are of one kind.
	Errors []error
}

func (f Fault) validate(index int) error {
	if !(0 <= f.Weight && f.Weight <= math.MaxFloat64) {
		return fmt.Errorf("faults[%d].weight %v must be finite and not negative", index, f.Weight)
	}
	if d := f.Delay; d != (Delay{}) {
		switch {
		case d.Min < 0:
			return fmt.Errorf("faults[%d].delay: minimum must be nonnegative", index)
		case d.Max <= 0:
			return fmt.Errorf("faults[%d].delay: maximum must be positive", index)
		case d.Max < d.Min:
			return fmt.Errorf("faults[%d].delay: maximum must be at least the minimum", index)
		}
	}
	seen := make(map[error]int, len(f.Errors))
	for i, err := range f.Errors {
		if problem := errorValueProblem(err); problem != "" {
			return fmt.Errorf("faults[%d].errors[%d] %s", index, i, problem)
		}
		if earlier, ok := seen[err]; ok {
			return fmt.Errorf("faults[%d].errors[%d] duplicates faults[%d].errors[%d]", index, i, index, earlier)
		}
		seen[err] = i
	}
	return nil
}

func (f Fault) kind() keyKind {
	if len(f.Errors) > 0 || f.Delay != (Delay{}) {
		return kindFault
	}
	return kindSwitch
}

func (f Fault) equal(other Fault) bool {
	return f.Weight == other.Weight && f.Delay == other.Delay && slices.EqualFunc(f.Errors, other.Errors, func(a, b error) bool {
		return isComparableValue(reflect.ValueOf(a)) && isComparableValue(reflect.ValueOf(b)) && a == b
	})
}

// Delay is how long a fault holds a call. It is sampled uniformly from Min to Max, both included,
// at nanosecond resolution. Max must be positive and at least Min, unless the Delay is the zero value,
// which holds nothing.
type Delay struct {
	Min, Max time.Duration
}

func faultWeights(faults []Fault) []float64 {
	weights := make([]float64, len(faults))
	for i, fault := range faults {
		weights[i] = fault.Weight
	}
	return weights
}

// validProbability is true for a probability in [0, 1], and false for NaN.
func validProbability(p float64) bool {
	return 0 <= p && p <= 1
}

func validateExactKey(name string, kind keyKind) error {
	info, declared, names, caseMatch := lookupKey(name)
	if !declared {
		if caseMatch != "" {
			return fmt.Errorf("key %q must be lowercase and dot-separated (%s); did you mean `%s`?", name, declaredNamePattern, caseMatch)
		}
		if !validDeclaredName.MatchString(name) {
			return fmt.Errorf("key %q must be lowercase and dot-separated (%s)", name, declaredNamePattern)
		}
		return fmt.Errorf("key %q is not declared; declared keys: %s", name, strings.Join(names, ", "))
	}
	if info.kind == kindWrapper {
		return fmt.Errorf("key %q names a wrapper; use %q or %q", name, name+".before", name+".after")
	}
	if info.kind != kind {
		if kind == kindFault {
			return fmt.Errorf("key %q is not a fault key", name)
		}
		return fmt.Errorf("key %q is not a switch", name)
	}
	return nil
}

// errorValueProblem says why err cannot be the error of a rule, or returns "" if it can: it must be
// non-nil, comparable, and equal to itself, because rules are compared and an error is found by its
// identity.
func errorValueProblem(err error) string {
	if err == nil {
		return "is a nil error"
	}
	value := reflect.ValueOf(err)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		if value.IsNil() {
			return fmt.Sprintf("is a typed-nil error of type %T", err)
		}
	default:
	}
	if !isComparableValue(value) {
		return "is not comparable"
	}
	if same := err; same != err {
		return "is unequal to itself"
	}
	return ""
}

// Check both static types and values held by interface fields. An array type must be comparable
// even when it has no elements.
func isComparableValue(value reflect.Value) bool {
	if !value.IsValid() {
		return true
	}
	if !value.Type().Comparable() {
		return false
	}
	switch value.Kind() {
	case reflect.Interface:
		return isComparableValue(value.Elem())
	case reflect.Array:
		for i := range value.Len() {
			if !isComparableValue(value.Index(i)) {
				return false
			}
		}
	case reflect.Struct:
		for _, field := range value.Fields() {
			if !isComparableValue(field) {
				return false
			}
		}
	default:
	}
	return true
}

// clone returns a copy of the set that shares no slice with it.
func (s RuleSet) clone() RuleSet {
	rules := make([]Rule, len(s.Rules))
	for i, rule := range s.Rules {
		rule.Faults = slices.Clone(rule.Faults)
		for j := range rule.Faults {
			rule.Faults[j].Errors = slices.Clone(rule.Faults[j].Errors)
		}
		rules[i] = rule
	}
	if s.Rules == nil {
		rules = nil
	}
	return RuleSet{Seed: s.Seed, Rules: rules}
}
