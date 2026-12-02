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

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule; then each execution of an activated key fires with Probability. Both draws depend
// only on the seed, the key name and the execution number, so a seed replays the same decisions.
type Rule struct {
	// Key is a declared key name or a pattern. In a pattern, "*" matches any text, including none,
	// anywhere in the name; there is no other syntax. Rules fire switches only. A pattern never
	// matches a key declared NoChaos, and a rule that names one is an error.
	Key string
	// Scope selects the executions the rule applies to. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the probability, in [0, 1], that an execution of an activated key fires.
	Probability float64
}

func (r Rule) isPattern() bool {
	return strings.Contains(r.Key, "*")
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case.
func (r Rule) shadows(later Rule) bool {
	return matchPattern(r.Key, later.Key) && (r.Scope.any() || r.Scope == later.Scope)
}

func (r Rule) matchesName(name string) bool {
	return matchPattern(r.Key, name)
}

// matchPattern reports whether name matches pattern, where "*" matches any text, including none.
func matchPattern(pattern, name string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == name
	}
	if !strings.HasPrefix(name, parts[0]) {
		return false
	}
	name = name[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(name, part)
		if i < 0 {
			return false
		}
		name = name[i+len(part):]
	}
	return strings.HasSuffix(name, last)
}

// SetRules replaces the registry's rules. The registry consults them for a key only when no
// failpoint is registered for that key and scope, so a test's failpoint always wins over a rule.
//
// The first rule that matches the key and the scope decides, even if it did not activate the key. A
// rule with an ActivationProbability of 0 therefore keeps a key out of the rules after it.
//
// SetRules returns an error for a rule that an earlier rule always decides first, such as an exact
// key after a pattern that matches it, since it could never fire.
//
// SetRules changes nothing and returns an error if a rule is invalid: an empty key, a probability
// outside [0, 1], a key that is neither a pattern nor declared, or the same key and scope as
// another rule. A pattern that matches no key is valid. No rules clears the list.
//
// A rule equal to one in the previous list keeps its execution counters, unless the seed changes.
// Any other rule starts with fresh counters and fresh activation decisions.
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
	for n, rule := range rules {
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

// syncMap is a typed sync.Map. A hit is lock-free, so executions of keys it already holds need no
// lock, unlike with a map guarded by a mutex.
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

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// byName caches the matching rules per key name. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byName syncMap[string, []candidate]
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// names holds the nameState per key name the rule applies to.
	names syncMap[string, *nameState]
}

// candidate is a rule that applies to a key name, with the key's state under that rule.
type candidate struct {
	rule *ruleState
	key  *nameState
}

// nameState is a key name's state under a rule: its activation and its execution count per scope.
type nameState struct {
	activated bool
	nameMix   uint64
	// counters holds the execution count per scope.
	counters syncMap[scopeKey, *atomic.Uint64]
	// scopes counts the entries in counters.
	scopes atomic.Int64
	// overflow counts the executions in scopes without a counter of their own.
	overflow atomic.Uint64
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
