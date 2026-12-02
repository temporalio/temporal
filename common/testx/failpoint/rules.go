package failpoint

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// Rule fires the switches whose key it matches at random, in the executions that its scope
// matches. A rule activates a key, for as long as the rule is set, with ActivationProbability, and each execution
// of an activated key then fires with Probability. Both decisions are pure functions of the seed
// of the rule list, the key name and the number of the execution, so the same seed activates and
// fires the same keys and executions.
type Rule struct {
	// Key is the name of one declared key, or a pattern for key names, in which "*" matches any
	// text, including none, anywhere in the name. There is no other syntax. A pattern never
	// matches a key declared NoChaos; an exact name does.
	Key string
	// Scope selects the executions of the rule. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The
	// decision is per key name and rule, and lasts until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the probability, in [0, 1], that an execution of an activated key fires.
	Probability float64
}

func (r Rule) isPattern() bool {
	return strings.Contains(r.Key, "*")
}

func (r Rule) matchesName(name string) bool {
	return matchPattern(r.Key, name)
}

// SetRules replaces the chaos rules of the registry, which the registry consults for a key when no
// failpoint is registered for the key and the scope. The first rule that matches the key and the
// scope decides, even if it did not activate the key, so a rule with an ActivationProbability of 0
// keeps a key out of the rules that follow it. A test's failpoint always wins over a rule.
//
// It returns an error and changes nothing if a rule is invalid: it has an empty key, a
// probability outside [0, 1], a key that is not a pattern and not declared, or the same key and
// scope as another rule. A pattern that matches no key is valid. No rules clears the list.
//
// A rule that is equal to one of the previous list keeps its execution counters, unless the seed
// changes; any other rule starts with fresh counters and fresh activation decisions.
func (r *Registry) SetRules(seed uint64, rules []Rule) error {
	if err := validateRules(rules); err != nil {
		return err
	}
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	prev := r.rules.Load()
	if len(rules) == 0 {
		r.rules.Store(nil)
		return nil
	}
	if prev != nil && prev.seed == seed && slices.EqualFunc(prev.rules, rules, func(a *ruleState, b Rule) bool { return a.Rule == b }) {
		return nil
	}
	next := &ruleList{seed: seed, rules: make([]*ruleState, len(rules))}
	for i, rule := range rules {
		if prev != nil && prev.seed == seed {
			if j := slices.IndexFunc(prev.rules, func(s *ruleState) bool { return s.Rule == rule }); j >= 0 {
				next.rules[i] = prev.rules[j]
				continue
			}
		}
		next.rules[i] = &ruleState{Rule: rule}
	}
	r.rules.Store(next)
	return nil
}

func validateRules(rules []Rule) error {
	type id struct {
		key   string
		scope Matcher
	}
	seen := make(map[id]bool, len(rules))
	for _, rule := range rules {
		if rule.Key == "" {
			return errors.New("failpoint rule key must not be empty")
		}
		if !rule.isPattern() {
			if err := requireDeclared(rule.Key); err != nil {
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
	}
	return nil
}

func requireDeclared(name string) error {
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		return nil
	}
	return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s",
		name, strings.Join(slices.Sorted(maps.Keys(declaredKeys)), ", "))
}

// syncMap is a sync.Map of one key and value type, which is lock-free on a hit and, unlike a map
// guarded by a mutex, needs no lock for the executions of keys that it already holds.
type syncMap[K comparable, V any] struct {
	m sync.Map
}

func (s *syncMap[K, V]) load(key K) (V, bool) {
	v, ok := s.m.Load(key)
	typed, isV := v.(V)
	return typed, ok && isV
}

func (s *syncMap[K, V]) loadOrStore(key K, value V) (V, bool) {
	v, loaded := s.m.LoadOrStore(key, value)
	typed, isV := v.(V)
	return typed, loaded && isV
}

// fireRule reports whether the first rule that matches the key name and the scope fires.
func (r *Registry) fireRule(name string, scope Scope) bool {
	list := r.rules.Load()
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || name == "" {
		return false
	}
	for _, c := range list.candidates(name) {
		if c.rule.Scope.matches(scope) {
			return c.fire(list.seed, scope)
		}
	}
	return false
}

// ruleList is one version of the rules. It is immutable except for the caches and counters.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// byName caches the candidates of each key name. The names are those of the keys
	// that the code executes, which the call sites bound; they are not built from text that a
	// caller chooses, such as the path of an HTTP request.
	byName syncMap[string, []candidate]
}

// ruleState is a rule with its state, which lasts until the rule or the seed changes. A list that
// replaces the list of the rule keeps it if the rule is unchanged.
type ruleState struct {
	Rule
	// names holds the nameState of each key name that the rule applies to.
	names syncMap[string, *nameState]
}

// candidate is a rule that applies to a key name, with the state of the key under the rule.
type candidate struct {
	rule *ruleState
	key  *nameState
}

// nameState is the state of a key name under a rule: its activation and the number of
// its executions in each scope.
type nameState struct {
	activated bool
	nameMix   uint64
	// counters holds the number of executions in each scope.
	counters syncMap[scopeKey, *atomic.Uint64]
	// scopes counts the entries of counters.
	scopes atomic.Int64
	// overflow counts the executions in the scopes that have no counter of their own.
	overflow atomic.Uint64
}

// maxScopeValues is the number of pairs of a scope that select a counter; pairs past it are ignored.
// maxScopes bounds the counters of a key under a rule; once it is reached, executions in further
// scopes share one counter, so which of them fire depends on their order across those scopes.
const (
	maxScopeValues = 4
	maxScopes      = 1 << 14
)

// scopeKey identifies the counter of a scope. The scope is not hashed into a draw, so it does not
// need to be the same across runs: it only has to tell the scopes apart within one.
type scopeKey [maxScopeValues]ScopeValue

func (l *ruleList) candidates(name string) []candidate {
	if cs, ok := l.byName.load(name); ok {
		return cs
	}
	keysMu.Lock()
	noChaos := declaredKeys[name].noChaos
	keysMu.Unlock()
	var cs []candidate
	for _, rule := range l.rules {
		if !rule.matchesName(name) || (noChaos && rule.isPattern()) {
			continue
		}
		cs = append(cs, candidate{rule: rule, key: rule.state(l.seed, name)})
	}
	cs, _ = l.byName.loadOrStore(name, cs)
	return cs
}

func (r *ruleState) state(seed uint64, name string) *nameState {
	if st, ok := r.names.load(name); ok {
		return st
	}
	mix := nameMix(name)
	st, _ := r.names.loadOrStore(name, &nameState{activated: draw(seed, mix, 0) < r.ActivationProbability, nameMix: mix})
	return st
}

// fire numbers an execution in the scope and reports whether it fires.
func (c candidate) fire(seed uint64, scope Scope) bool {
	if !c.key.activated {
		return false
	}
	n := c.key.counter(scope).Add(1)
	return draw(seed, c.key.nameMix, n) < c.rule.Probability
}

func (k *nameState) counter(scope Scope) *atomic.Uint64 {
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
