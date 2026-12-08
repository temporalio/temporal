package failpoint

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ruleList is one version of the rules. Only its caches, counters, and release signals change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// Get the emitter before passing a scope so variadic scopes can stay on the stack.
	emit func() *observerList
	// byKey caches the matching rules per key. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byKey syncMap[registryKey, []candidate]
	// missMu ensures activations are queued before any execution can use the candidates.
	missMu sync.Mutex
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(set RuleSet, prev *ruleList, emit func() *observerList) *ruleList {
	next := &ruleList{seed: set.Seed, rules: make([]*ruleState, len(set.Rules)), emit: emit}
	for i, rule := range set.Rules {
		if kept := prev.find(set.Seed, rule); kept != nil {
			next.rules[i] = kept
			continue
		}
		next.rules[i] = newRuleState(rule)
	}
	return next
}

func (l *ruleList) sameAs(set RuleSet) bool {
	return l != nil && l.seed == set.Seed &&
		slices.EqualFunc(l.rules, set.Rules, (*ruleState).equal)
}

func (l *ruleList) find(seed uint64, rule Rule) *ruleState {
	if l == nil || l.seed != seed {
		return nil
	}
	if i := slices.IndexFunc(l.rules, func(s *ruleState) bool { return s.equal(rule) }); i >= 0 {
		return l.rules[i]
	}
	return nil
}

// decide returns the result of the first rule that matches the key and the scope. That rule decides
// even if it did not activate the key or the draw missed its faults: no later rule gets a say.
func (l *ruleList) decide(ctx context.Context, key registryKey, scope Scope) ruleResult {
	for _, c := range l.candidates(ctx, key) {
		if c.rule.matchesScope(scope) {
			return c.fire(ctx, l, key.name, scope)
		}
	}
	return ruleResult{}
}

func (l *ruleList) candidates(ctx context.Context, key registryKey) []candidate {
	if cs, ok := l.byKey.load(key); ok {
		return cs
	}
	keysMu.Lock()
	info, declared := declaredKeys[key.name]
	keysMu.Unlock()
	// A key that was declared as another kind is not the key that rules of this kind apply to.
	if declared && info.kind != key.kind {
		return nil
	}
	l.missMu.Lock()
	defer l.missMu.Unlock()
	if cs, ok := l.byKey.load(key); ok {
		return cs
	}
	var cs []candidate
	for _, rule := range l.rules {
		if !rule.matchesKey(key, declared && info.exactOnly) {
			continue
		}
		st, created := rule.keyState(l.seed, key.name)
		if created {
			l.emit().enqueue(ctx, Event{Kind: EventActivation, Name: key.name, Active: st.activated}, nil, &rule.rule)
		}
		cs = append(cs, candidate{rule: rule, key: st})
	}
	l.byKey.loadOrStore(key, cs)
	return cs
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	rule Rule
	// fireCutoff is the cutoff of the fire draw: an execution fires if its draw is below it.
	fireCutoff uint64
	// pickCutoffs are the cumulative cutoffs of the weights of the faults, in the same order: the pick
	// draw of a fired execution belongs to the first fault whose cutoff exceeds it.
	pickCutoffs []uint64
	// keys holds the keyState per key name the rule applies to.
	keys     syncMap[string, *keyState]
	released chan struct{}
}

func newRuleState(rule Rule) *ruleState {
	// The state owns its faults, so that a caller that edits its slice later changes nothing.
	rule.Faults = slices.Clone(rule.Faults)
	for i := range rule.Faults {
		rule.Faults[i].Errors = slices.Clone(rule.Faults[i].Errors)
		if rule.Faults[i].Delay != nil {
			rule.Faults[i].Delay = new(*rule.Faults[i].Delay)
		}
	}
	return &ruleState{
		rule:        rule,
		fireCutoff:  cutoffs(rule.FireProbability, []float64{1})[0],
		pickCutoffs: cutoffs(1, faultWeights(rule.Faults)),
		released:    make(chan struct{}),
	}
}

func (r *ruleState) equal(rule Rule) bool {
	return r.rule.Equal(rule)
}

func (r *ruleState) kind() keyKind {
	return r.rule.kind()
}

func (r *ruleState) matchesKey(key registryKey, exactOnly bool) bool {
	// A pattern never matches an ExactOnly key.
	return r.kind() == key.kind && r.rule.Key.matches(key.name) && (!exactOnly || r.rule.Key.exact())
}

func (r *ruleState) matchesScope(scope Scope) bool {
	return r.rule.Scope.matches(scope)
}

// keyState returns the state of the key, and whether this call created it.
func (r *ruleState) keyState(seed uint64, name string) (*keyState, bool) {
	if st, ok := r.keys.load(name); ok {
		return st, false
	}
	mix := nameMix(name)
	st, loaded := r.keys.loadOrStore(name, &keyState{activated: float64(draw(seed, mix, 0))/drawRange < r.rule.ActivationProbability, nameMix: mix})
	return st, !loaded
}

// faultFor returns the fault that a pick draw falls in.
func (r *ruleState) faultFor(d uint64) Fault {
	for i, cutoff := range r.pickCutoffs {
		if d < cutoff {
			return r.rule.Faults[i]
		}
	}
	return r.rule.Faults[len(r.rule.Faults)-1]
}

type candidate struct {
	rule *ruleState
	key  *keyState
}

// ruleResult is what a rule decides for an execution: whether it fired and, for a fault key, how long
// it holds the call and what error it returns.
type ruleResult struct {
	fired    bool
	err      error
	delay    time.Duration
	released chan struct{}
}

func (c candidate) fire(ctx context.Context, list *ruleList, name string, scope Scope) ruleResult {
	seed := list.seed
	if !c.key.activated {
		return ruleResult{}
	}
	n := c.key.next(scope, c.rule.rule.Scope)
	if draw(seed, c.key.nameMix, n) >= c.rule.fireCutoff {
		return ruleResult{}
	}
	fault := c.rule.rule.Faults[0]
	if len(c.rule.rule.Faults) > 1 {
		fault = c.rule.faultFor(draw(seed^faultPickSalt, c.key.nameMix, n))
	}
	result := ruleResult{fired: true, err: pickError(fault.Errors, seed, c.key.nameMix, n)}
	action := ActionOn
	switch {
	case result.err != nil:
		action = ActionError
	case fault.Delay != nil:
		action = ActionDelay
	}
	if fault.Delay != nil {
		result.delay = sampleDelay(*fault.Delay, seed, c.key.nameMix, n)
		result.released = c.rule.released
	}
	list.emit().enqueue(ctx, Event{
		Kind:      EventFire,
		Name:      name,
		Execution: n,
		Action:    action,
		Err:       result.err,
		Delay:     result.delay,
	}, scope, &c.rule.rule)
	return result
}

// The first maxScopeValues eligible scope pairs, sorted by dimension name and then by value,
// select a counter. Further pairs are ignored.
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

// next returns the number of the next execution of the key under the scope.
func (k *keyState) next(scope Scope, matcher Matcher) uint64 {
	return k.counter(scopeKeyOf(scope, matcher)).Add(1)
}

// scopeKeyOf returns the counter key for a scope. A value marked OnlyCountWhenMatched is eligible
// when the rule names its dimension. The same eligible pairs select the same counter in any order.
func scopeKeyOf(scope Scope, matcher Matcher) scopeKey {
	var key scopeKey
	values := key[:0]
	for _, v := range scope {
		if v.onlyCountWhenMatched {
			if !slices.ContainsFunc(matcher.conditions, func(condition ScopeValue) bool {
				return condition.dimension == v.dimension
			}) {
				continue
			}
			v.onlyCountWhenMatched = false
		}
		values = append(values, v)
	}
	slices.SortFunc(values, compareScopeValues)
	copy(key[:], values)
	return key
}

func (k *keyState) counter(key scopeKey) *atomic.Uint64 {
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
