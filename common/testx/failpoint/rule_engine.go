package failpoint

import (
	"hash/fnv"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	reg   *Registry
	seed  uint64
	rules []*ruleState
	// byName caches the matching rules per key name. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byName syncMap[keyName, []candidate]
	// missMu serializes the first execution of each name, which reports its activations before
	// any execution can use them.
	missMu sync.Mutex
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(reg *Registry, set RuleSet, prev *ruleList) *ruleList {
	next := &ruleList{reg: reg, seed: set.Seed, rules: make([]*ruleState, len(set.Rules))}
	for i, rule := range set.Rules {
		if kept := prev.find(set.Seed, rule); kept != nil {
			next.rules[i] = kept
			continue
		}
		rule.Errors = slices.Clone(rule.Errors)
		if rule.Delay != nil {
			rule.Delay = new(*rule.Delay)
		}
		next.rules[i] = &ruleState{Rule: rule}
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

func (l *ruleList) candidates(name keyName) []candidate {
	if cs, ok := l.byName.load(name); ok {
		return cs
	}
	l.missMu.Lock()
	defer l.missMu.Unlock()
	if cs, ok := l.byName.load(name); ok {
		return cs
	}
	keysMu.Lock()
	info := declaredKeys[string(name)]
	keysMu.Unlock()
	var cs []candidate
	for _, rule := range l.rules {
		if rule.keyKind() != info.kind || !rule.Key.matches(name) || (info.noChaos && !rule.Key.exact()) {
			continue
		}
		st, created := rule.keyState(l.seed, name)
		if created {
			l.reg.emitActivation(string(name), rule.Rule, st.activated)
		}
		cs = append(cs, candidate{rule: rule, key: st})
	}
	l.byName.loadOrStore(name, cs)
	return cs
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// keys holds the keyState per key name the rule applies to.
	keys syncMap[keyName, *keyState]
}

func (r *ruleState) keyState(seed uint64, name keyName) (st *keyState, created bool) {
	if st, ok := r.keys.load(name); ok {
		return st, false
	}
	mix := nameMix(string(name))
	st, loaded := r.keys.loadOrStore(name, &keyState{activated: draw(seed, mix, 0) < r.ActivationProbability, nameMix: mix})
	return st, !loaded
}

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
	pcg := seededDraw(seed, mix, n)
	return float64(pcg.Uint64()>>11) / (1 << 53)
}

func seededDraw(seed, mix, n uint64) rand.PCG {
	var pcg rand.PCG
	pcg.Seed(seed^mix, n)
	return pcg
}

func sampleDelay(span DelayRange, seed, mix, n uint64) time.Duration {
	const delaySalt = 0x9e3779b97f4a7c15
	pcg := seededDraw(seed^delaySalt, mix, n)
	return span.Min + time.Duration(rand.New(&pcg).Uint64N(uint64(span.Max-span.Min)+1))
}

type candidate struct {
	rule *ruleState
	key  *keyState
}

type ruleResult struct {
	fired bool
	err   error
	delay time.Duration
}

func (c candidate) fire(list *ruleList, name string, scope Scope) ruleResult {
	if !c.key.activated {
		return ruleResult{}
	}
	n := c.key.counter(scope).Add(1)
	seed := list.seed
	d := draw(seed, c.key.nameMix, n)
	var result ruleResult
	switch {
	case c.rule.Delay != nil:
		if d < c.rule.Probability {
			result = ruleResult{fired: true, delay: sampleDelay(*c.rule.Delay, seed, c.key.nameMix, n)}
		}
	case len(c.rule.Errors) > 0:
		sum := 0.0
		for _, choice := range c.rule.Errors {
			sum += choice.Probability
			if d < sum {
				result = ruleResult{fired: true, err: choice.Err}
				break
			}
		}
	default:
		result.fired = d < c.rule.Probability
	}
	if result.fired {
		list.reg.emitFire(name, scope, n, &c.rule.Rule, ActionOn)
	}
	return result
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

type keyState struct {
	activated bool
	nameMix   uint64
	counters  syncMap[scopeKey, *atomic.Uint64]
	scopes    atomic.Int64
	overflow  atomic.Uint64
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
