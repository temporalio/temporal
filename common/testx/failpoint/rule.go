package failpoint

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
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

func (r Rule) validate() error {
	if r.Key == "" {
		return errors.New("failpoint rule key must not be empty")
	}
	if r.Key.exact() {
		if err := requireDeclared(string(r.Key)); err != nil {
			return err
		}
	}
	for _, p := range []float64{r.ActivationProbability, r.Probability} {
		if math.IsNaN(p) || p < 0 || p > 1 {
			return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", p, r.Key)
		}
	}
	return nil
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

func requireDeclared(name string) error {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		if info.noChaos {
			return fmt.Errorf("failpoint rule key %q is declared NoChaos; rules never fire it", name)
		}
		return nil
	}
	return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s",
		name, strings.Join(slices.Sorted(maps.Keys(declaredKeys)), ", "))
}

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule; then each execution of an activated key fires with Probability. Both draws depend
// only on the seed, the key name and the execution number, so a seed replays the same decisions.
// A Rule contains a Matcher, so it cannot be compared with == or used as a map key.
// Use Rule.Equal to compare rules.
type Rule struct {
	// Key selects the keys the rule applies to. Rules fire switches only. A pattern never matches a
	// key declared NoChaos, and a rule that names one is an error.
	Key KeyPattern
	// Scope selects the executions the rule applies to. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the probability, in [0, 1], that an execution of an activated key fires.
	Probability float64
}

// Equal reports whether the rules have the same key, scope, and probabilities.
func (r Rule) Equal(other Rule) bool {
	return r.Key == other.Key && r.Scope.Equal(other.Scope) &&
		r.ActivationProbability == other.ActivationProbability && r.Probability == other.Probability
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case.
func (r Rule) shadows(later Rule) bool {
	return r.Key.matches(keyName(later.Key)) && r.Scope.subsetOf(later.Scope)
}
