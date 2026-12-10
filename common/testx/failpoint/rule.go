package failpoint

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// RuleSet is the rules of a registry and the seed of their draws. A seed only means something
// together with its rules.
type RuleSet struct {
	Seed  uint64
	Rules []Rule
}

func (s RuleSet) validate() error {
	rules := s.Rules
	for n, rule := range rules {
		if err := rule.validate(); err != nil {
			return err
		}
		for _, earlier := range rules[:n] {
			if earlier.Key == rule.Key && earlier.Scope.Equal(rule.Scope) {
				return fmt.Errorf("duplicate failpoint rule for key %q and scope", rule.Key)
			}
			if earlier.shadows(rule) {
				return fmt.Errorf("failpoint rule for key %q and scope %s is never reached: the earlier rule for key %q and scope %s decides first",
					rule.Key, rule.Scope, earlier.Key, earlier.Scope)
			}
		}
	}
	return nil
}

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule; then each execution of an activated key draws against Faults. Both draws depend only
// on the seed, the key name and the execution number, so a seed replays the same decisions.
// A Rule contains a Matcher, so it cannot be compared with == or used as a map key.
// Use Rule.Equal to compare rules.
type Rule struct {
	// Key selects the keys the rule applies to. Rules fire switches only. A pattern never matches a
	// key declared ExactOnly; only a rule that names the key exactly fires it.
	Key KeyPattern
	// Scope selects the executions the rule applies to. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Faults are what the rule does to an execution of an activated key. They are the bands of one
	// mixture: each execution draws once and gets the first fault whose cumulative probability the draw
	// falls in, or nothing. A rule has at least one fault.
	Faults []Fault
}

func (r Rule) validate() error {
	if r.Key == "" {
		return errors.New("failpoint rule key must not be empty")
	}
	if r.Key.exact() {
		if err := requireDeclared(string(r.Key)); err != nil {
			return err
		}
	}
	if !validProbability(r.ActivationProbability) {
		return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", r.ActivationProbability, r.Key)
	}
	if len(r.Faults) == 0 {
		return fmt.Errorf("failpoint rule for key %q has no faults", r.Key)
	}
	for _, fault := range r.Faults {
		if !validProbability(fault.Probability) {
			return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", fault.Probability, r.Key)
		}
	}
	if _, tooMuch := cutoffs(probabilities(r.Faults)); tooMuch {
		return fmt.Errorf("failpoint rule probabilities for key %q add up to more than 1", r.Key)
	}
	return nil
}

// Equal reports whether the rules have the same key, scope, activation probability, and faults in the
// same order.
func (r Rule) Equal(other Rule) bool {
	return r.Key == other.Key && r.Scope.Equal(other.Scope) &&
		r.ActivationProbability == other.ActivationProbability && slices.Equal(r.Faults, other.Faults)
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case. A pattern never matches an
// ExactOnly key, so it does not shadow a later rule that names one.
func (r Rule) shadows(later Rule) bool {
	if !r.Key.exact() && later.Key.exact() {
		if info, declared, _ := lookupKey(string(later.Key)); declared && info.exactOnly {
			return false
		}
	}
	return r.Key.matches(string(later.Key)) && r.Scope.subsetOf(later.Scope)
}

// Fault is one thing that a rule can do to an execution of a key, and the probability that an
// execution gets it. The probabilities of the faults of a rule add up to at most 1. A fault trips a
// switch.
type Fault struct {
	Probability float64
}

func probabilities(faults []Fault) []float64 {
	ps := make([]float64, len(faults))
	for i, fault := range faults {
		ps[i] = fault.Probability
	}
	return ps
}

// validProbability is true for a probability in [0, 1], and false for NaN.
func validProbability(p float64) bool { return 0 <= p && p <= 1 }

func requireDeclared(name string) error {
	_, declared, names := lookupKey(name)
	if !declared {
		return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s", name, strings.Join(names, ", "))
	}
	return nil
}
