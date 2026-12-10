package failpoint

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// byKey caches the matching rules per key. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byKey syncMap[registryKey, []candidate]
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
		// The state owns its faults, so that a caller that edits its slice later changes nothing.
		rule.Faults = slices.Clone(rule.Faults)
		state := &ruleState{Rule: rule}
		state.cutoffs, _ = cutoffs(probabilities(rule.Faults))
		next.rules[i] = state
	}
	return next
}

func (l *ruleList) sameAs(set RuleSet) bool {
	return l != nil && l.seed == set.Seed &&
		slices.EqualFunc(l.rules, set.Rules, func(s *ruleState, rule Rule) bool { return s.Equal(rule) })
}

func (l *ruleList) find(seed uint64, rule Rule) *ruleState {
	if l == nil || l.seed != seed {
		return nil
	}
	if i := slices.IndexFunc(l.rules, func(s *ruleState) bool { return s.Equal(rule) }); i >= 0 {
		return l.rules[i]
	}
	return nil
}

func (l *ruleList) candidates(key registryKey) []candidate {
	if cs, ok := l.byKey.load(key); ok {
		return cs
	}
	name := keyName(key.name)
	keysMu.Lock()
	noChaos := declaredKeys[key.name].noChaos
	keysMu.Unlock()
	var cs []candidate
	for _, rule := range l.rules {
		if !rule.Key.matches(name) || (noChaos && !rule.Key.exact()) {
			continue
		}
		cs = append(cs, candidate{rule: rule, key: rule.keyState(l.seed, name)})
	}
	cs, _ = l.byKey.loadOrStore(key, cs)
	return cs
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// cutoffs are the cutoffs of the faults, in the same order.
	cutoffs []uint64
	// keys holds the keyState per key name the rule applies to.
	keys syncMap[keyName, *keyState]
}

func (r *ruleState) keyState(seed uint64, name keyName) *keyState {
	if st, ok := r.keys.load(name); ok {
		return st
	}
	mix := nameMix(string(name))
	st, _ := r.keys.loadOrStore(name, &keyState{activated: float64(draw(seed, mix, 0))/drawRange < r.ActivationProbability, nameMix: mix})
	return st
}

type candidate struct {
	rule *ruleState
	key  *keyState
}

func (c candidate) fire(seed uint64, scope Scope) bool {
	if !c.key.activated {
		return false
	}
	n := c.key.counter(scope).Add(1)
	_, fired := c.rule.faultAt(draw(seed, c.key.nameMix, n))
	return fired
}

// faultAt returns the index of the fault that the draw falls in, if there is one.
func (r *ruleState) faultAt(d uint64) (int, bool) {
	for i, cutoff := range r.cutoffs {
		if d < cutoff {
			return i, true
		}
	}
	return 0, false
}

// The first maxScopeValues scope pairs, sorted by dimension name and then by value, select a counter.
// Further pairs are ignored.
// maxScopes caps the counters per key and rule. Past it, new scopes share one counter, so which of
// their executions fire depends on arrival order.
const (
	maxScopeValues = 4
	maxScopes      = 1 << 14
)

// scopeKey identifies a scope's counter. The scope is not hashed into a draw, so it needn't be the
// same across runs; it only has to tell scopes apart within one run.
type scopeKey [maxScopeValues]ScopeValue

type keyState struct {
	activated   bool
	nameMix     uint64
	counters    syncMap[scopeKey, *atomic.Uint64]
	admissionMu sync.Mutex
	scopes      int
	overflow    atomic.Uint64
}

func (k *keyState) counter(scope Scope) *atomic.Uint64 {
	var key scopeKey
	if len(scope) > len(key) {
		sorted := slices.Clone(scope)
		slices.SortFunc(sorted, compareScopeValues)
		copy(key[:], sorted)
	} else {
		n := copy(key[:], scope)
		for i := 1; i < n; i++ {
			value := key[i]
			j := i
			for j > 0 && compareScopeValues(value, key[j-1]) < 0 {
				key[j] = key[j-1]
				j--
			}
			key[j] = value
		}
	}
	if c, ok := k.counters.load(key); ok {
		return c
	}
	k.admissionMu.Lock()
	defer k.admissionMu.Unlock()
	if c, ok := k.counters.load(key); ok {
		return c
	}
	if k.scopes >= maxScopes {
		return &k.overflow
	}
	c := new(atomic.Uint64)
	k.counters.store(key, c)
	k.scopes++
	return c
}

func compareScopeValues(a, b ScopeValue) int {
	if order := cmp.Compare(a.dimension.name, b.dimension.name); order != 0 {
		return order
	}
	return cmp.Compare(a.value, b.value)
}
