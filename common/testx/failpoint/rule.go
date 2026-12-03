package failpoint

import (
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
)

// keyName is the name of a declared key. It is distinct from a KeyPattern, which can select many
// keys, so that the caches of the rules never take a pattern for a name.
type keyName string

// KeyPattern selects keys by name. "*" matches any text, including none, anywhere in the name;
// there is no other syntax. A pattern without "*" names one key exactly. Key names cannot contain
// "*", so every key name is also the pattern that selects only that key.
type KeyPattern string

// exact reports whether the pattern names one key, so it has no "*".
func (p KeyPattern) exact() bool {
	return !strings.Contains(string(p), "*")
}

// matches reports whether name matches the pattern, where "*" matches any text, including none.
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

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule; then each execution of an activated key fires with Probability. Both draws depend
// only on the seed, the key name and the execution number, so a seed replays the same decisions.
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

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case.
func (r Rule) shadows(later Rule) bool {
	return r.Key.matches(keyName(later.Key)) && (r.Scope.any() || r.Scope == later.Scope)
}

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// byName caches the matching rules per key name. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byName syncMap[keyName, []candidate]
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(set RuleSet, prev *ruleList) *ruleList {
	next := &ruleList{seed: set.Seed, rules: make([]*ruleState, len(set.Rules))}
	for i, rule := range set.Rules {
		if kept := prev.find(set.Seed, rule); kept != nil {
			next.rules[i] = kept
			continue
		}
		next.rules[i] = &ruleState{Rule: rule}
	}
	return next
}

// sameAs reports whether the list is the one that newRuleList makes of set.
func (l *ruleList) sameAs(set RuleSet) bool {
	return l != nil && l.seed == set.Seed &&
		slices.EqualFunc(l.rules, set.Rules, func(s *ruleState, rule Rule) bool { return s.Rule == rule })
}

// find returns the state of the rule in the list, if the list has one and draws with seed.
func (l *ruleList) find(seed uint64, rule Rule) *ruleState {
	if l == nil || l.seed != seed {
		return nil
	}
	if i := slices.IndexFunc(l.rules, func(s *ruleState) bool { return s.Rule == rule }); i >= 0 {
		return l.rules[i]
	}
	return nil
}

func (l *ruleList) candidates(name keyName) []candidate {
	if cs, ok := l.byName.load(name); ok {
		return cs
	}
	keysMu.Lock()
	noChaos := declaredKeys[string(name)].noChaos
	keysMu.Unlock()
	var cs []candidate
	for _, rule := range l.rules {
		if !rule.Key.matches(name) || (noChaos && !rule.Key.exact()) {
			continue
		}
		cs = append(cs, candidate{rule: rule, key: rule.keyState(l.seed, name)})
	}
	cs, _ = l.byName.loadOrStore(name, cs)
	return cs
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// keys holds the keyState per key name the rule applies to.
	keys syncMap[keyName, *keyState]
}

func (r *ruleState) keyState(seed uint64, name keyName) *keyState {
	if st, ok := r.keys.load(name); ok {
		return st
	}
	mix := nameMix(string(name))
	st, _ := r.keys.loadOrStore(name, &keyState{activated: draw(seed, mix, 0) < r.ActivationProbability, nameMix: mix})
	return st
}

// nameMix returns the hash of a key name for the draws. Callers that draw repeatedly for one name
// compute it once.
func nameMix(name string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return h.Sum64()
}

// draw returns a number in [0, 1) that depends only on the seed, a key name's hash and n. Draw 0
// decides whether a rule activates the key. Draw n >= 1 decides whether the n-th execution of the
// key fires. The scope selects an execution's counter but is not hashed, so the same seed fires the
// same execution numbers in every scope.
func draw(seed, mix, n uint64) float64 {
	var pcg rand.PCG
	pcg.Seed(seed^mix, n)
	return float64(pcg.Uint64()>>11) / (1 << 53)
}

// candidate is a rule that applies to a key name, with the key's state under that rule.
type candidate struct {
	rule *ruleState
	key  *keyState
}

// fire numbers an execution in the scope and reports whether it fires.
func (c candidate) fire(seed uint64, scope Scope) bool {
	if !c.key.activated {
		return false
	}
	n := c.key.counter(scope).Add(1)
	return draw(seed, c.key.nameMix, n) < c.rule.Probability
}

// maxScopeValues is the number of scope pairs that select a counter. Further pairs are ignored.
// maxScopes caps the counters per key and rule. Past it, new scopes share one counter, so which of
// their executions fire depends on arrival order.
const (
	maxScopeValues = 4
	maxScopes      = 1 << 14
)

// scopeKey identifies a scope's counter. The scope is not hashed into a draw, so it needn't be the
// same across runs; it only has to tell scopes apart within one run.
type scopeKey [maxScopeValues]ScopeValue

// keyState is a key name's state under a rule: its activation and its execution count per scope.
type keyState struct {
	activated bool
	nameMix   uint64
	// counters holds the execution count per scope.
	counters syncMap[scopeKey, *atomic.Uint64]
	// scopes counts the entries in counters.
	scopes atomic.Int64
	// overflow counts the executions in scopes without a counter of their own.
	overflow atomic.Uint64
}

func (k *keyState) counter(scope Scope) *atomic.Uint64 {
	var key scopeKey
	copy(key[:], scope)
	if c, ok := k.counters.load(key); ok {
		return c
	}
	if k.scopes.Load() >= maxScopes {
		return &k.overflow
	}
	c, loaded := k.counters.loadOrStore(key, new(atomic.Uint64))
	if !loaded {
		k.scopes.Add(1)
	}
	return c
}

// validate returns an error if the rules are not valid for SetRules.
func (s RuleSet) validate() error {
	rules := s.Rules
	type id struct {
		key   KeyPattern
		scope Matcher
	}
	seen := make(map[id]bool, len(rules))
	for n, rule := range rules {
		if rule.Key == "" {
			return errors.New("failpoint rule key must not be empty")
		}
		if rule.Key.exact() {
			if err := requireDeclared(string(rule.Key)); err != nil {
				return err
			}
		}
		for _, p := range []float64{rule.ActivationProbability, rule.Probability} {
			if math.IsNaN(p) || p < 0 || p > 1 {
				return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", p, rule.Key)
			}
		}
		i := id{rule.Key, rule.Scope}
		if seen[i] {
			return fmt.Errorf("duplicate failpoint rule for key %q and scope", rule.Key)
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
