package failpoint

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
)

type keyName string

// KeyPattern selects keys by name. "*" matches any text, including none, anywhere in the name;
// there is no other syntax. A pattern without "*" names one key exactly. Key names cannot contain
// "*", so every key name is also the pattern that selects only that key.
type KeyPattern string

func (p KeyPattern) exact() bool {
	return !strings.Contains(string(p), "*")
}

func (p KeyPattern) matches(name keyName) bool {
	parts := strings.Split(string(p), "*")
	text := string(name)
	if len(parts) == 1 {
		return string(p) == text
	}
	if !strings.HasPrefix(text, parts[0]) {
		return false
	}
	text = text[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(text, part)
		if i < 0 {
			return false
		}
		text = text[i+len(part):]
	}
	return strings.HasSuffix(text, last)
}

// RuleSet is the rules of a registry and the seed of their draws. A seed only means something
// together with its rules.
type RuleSet struct {
	Seed  uint64
	Rules []Rule
}

func (s RuleSet) validate() error {
	rules := s.Rules
	type id struct {
		key       KeyPattern
		scope     Matcher
		valueType reflect.Type
	}
	seen := make(map[id]bool, len(rules))
	for n, rule := range rules {
		if err := rule.validate(); err != nil {
			return err
		}
		i := id{rule.Key, rule.Scope, rule.valueType()}
		if seen[i] {
			return fmt.Errorf("duplicate failpoint rule for key %q with scope %s and the same kind", rule.Key, rule.Scope)
		}
		seen[i] = true
		for _, earlier := range rules[:n] {
			if earlier.shadows(rule) {
				return fmt.Errorf("failpoint rule for key %q and scope %s is never reached: the earlier rule for key %q and scope %s decides first",
					rule.Key, rule.Scope, earlier.Key, earlier.Scope)
			}
		}
	}
	return nil
}

func validateExactKey(name string, valueType reflect.Type) error {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		if info.valueType() != valueType {
			if info.isFault {
				return fmt.Errorf("failpoint rule key %q is a fault key. A rule without Errors or Delay requires a switch", name)
			}
			return fmt.Errorf("failpoint rule key %q is a switch. A rule with Errors or Delay requires a fault key", name)
		}
		if info.noChaos {
			return fmt.Errorf("failpoint rule key %q is declared NoChaos; rules never fire it", name)
		}
		return nil
	}
	return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s",
		name, strings.Join(slices.Sorted(maps.Keys(declaredKeys)), ", "))
}

// ErrorChoice is an error that a rule can return, and how likely it is.
type ErrorChoice struct {
	// Err is returned as it is. It must be non-nil and comparable, and a rule must not list it twice.
	Err error
	// Probability is the chance of returning Err when an activated key executes.
	Probability float64
}

// DelayRange is an inclusive range sampled uniformly at nanosecond resolution.
type DelayRange struct {
	Min, Max time.Duration
}

// Rule activates each matching key once and then draws on each execution of an activated key.
// The seed, key name, and execution number determine the draws.
//
// Rules with Errors or Delay fire fault keys. Other rules fire switches.
type Rule struct {
	// Key patterns skip NoChaos keys. Naming one explicitly is an error.
	Key KeyPattern
	// Scope matches executions reporting every pair. Its zero value matches every execution.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the per-execution fire chance for a switch or delay rule. It must be zero
	// when Errors is set.
	Probability float64
	// Errors lists choices in draw order. Each execution draws once against their cumulative
	// probabilities. Unassigned probability yields no error.
	Errors []ErrorChoice
	// Delay makes this a delay rule. It cannot be combined with Errors.
	Delay *DelayRange
}

func (r Rule) valueType() reflect.Type {
	if len(r.Errors) > 0 || r.Delay != nil {
		return errorType
	}
	return nil
}

func (r Rule) validate() error {
	if r.Key == "" {
		return errors.New("failpoint rule key must not be empty")
	}
	if r.Key.exact() {
		if err := validateExactKey(string(r.Key), r.valueType()); err != nil {
			return err
		}
	}
	for _, p := range []float64{r.ActivationProbability, r.Probability} {
		if math.IsNaN(p) || p < 0 || p > 1 {
			return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", p, r.Key)
		}
	}
	switch {
	case r.Delay != nil:
		return r.validateDelay()
	case len(r.Errors) > 0:
		return r.validateErrors()
	default:
		return nil
	}
}

func (r Rule) validateDelay() error {
	switch {
	case len(r.Errors) > 0:
		return fmt.Errorf("failpoint rule for key %q cannot combine Delay with Errors", r.Key)
	case r.Delay.Min < 0:
		return fmt.Errorf("failpoint rule delay for key %q: minimum must be nonnegative", r.Key)
	case r.Delay.Max <= 0:
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be positive", r.Key)
	case r.Delay.Max < r.Delay.Min:
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be at least the minimum", r.Key)
	default:
		return nil
	}
}

// maxErrorSum tolerates the rounding of probabilities that add up to 1.
const maxErrorSum = 1 + 1e-9

func (r Rule) validateErrors() error {
	if r.Probability != 0 {
		return fmt.Errorf("failpoint rule for key %q has Errors, so its Probability must be 0", r.Key)
	}
	sum := 0.0
	for i, c := range r.Errors {
		if c.Err == nil {
			return fmt.Errorf("failpoint rule for key %q has a nil error", r.Key)
		}
		value := reflect.ValueOf(c.Err)
		switch value.Kind() {
		case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
			if value.IsNil() {
				return fmt.Errorf("failpoint rule for key %q has a typed-nil error of type %T", r.Key, c.Err)
			}
		default:
		}
		// An interface field can make the error value incomparable even if its type is comparable.
		if !isComparableValue(value) {
			return fmt.Errorf("failpoint rule for key %q has an error of type %T with a value that is not comparable", r.Key, c.Err)
		}
		if math.IsNaN(c.Probability) || c.Probability < 0 || c.Probability > 1 {
			return fmt.Errorf("failpoint rule error probability %v for key %q is not in [0, 1]", c.Probability, r.Key)
		}
		for _, earlier := range r.Errors[:i] {
			if earlier.Err == c.Err {
				return fmt.Errorf("failpoint rule for key %q has a duplicate error %q", r.Key, c.Err)
			}
		}
		sum += c.Probability
	}
	if sum > maxErrorSum {
		return fmt.Errorf("failpoint rule error probabilities for key %q add up to %v, more than 1", r.Key, sum)
	}
	return nil
}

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

// Equal compares rules, including delay ranges and the order of their error choices. It compares
// errors by value and considers incomparable errors unequal.
func (r Rule) Equal(o Rule) bool {
	return r.Key == o.Key && r.Scope == o.Scope &&
		r.ActivationProbability == o.ActivationProbability && r.Probability == o.Probability &&
		(r.Delay == o.Delay || (r.Delay != nil && o.Delay != nil && *r.Delay == *o.Delay)) &&
		slices.EqualFunc(r.Errors, o.Errors, func(a, b ErrorChoice) bool {
			return isComparableValue(reflect.ValueOf(a.Err)) && isComparableValue(reflect.ValueOf(b.Err)) && a == b
		})
}

// shadows reports whether r decides every execution that later could, so later is never reached.
// It compares key patterns as text, which finds exact names and some narrower patterns.
func (r Rule) shadows(later Rule) bool {
	return r.valueType() == later.valueType() && r.Key.matches(keyName(later.Key)) && r.Scope.subsetOf(later.Scope)
}
