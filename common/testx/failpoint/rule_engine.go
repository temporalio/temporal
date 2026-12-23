package failpoint

import (
	"context"
	"slices"
	"sync/atomic"
	"time"
)

// ruleList is one version of the rules. Only its caches, counters, and release signals change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// handlers returns the handlers that are current when an event is sent, so handlers added after the
	// rules were applied still receive it.
	handlers func() *handlerList
	// byKey caches the matching rules per key. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byKey syncMap[registryKey, []*ruleState]
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(set RuleSet, prev *ruleList, handlers func() *handlerList) *ruleList {
	next := &ruleList{seed: set.Seed, rules: make([]*ruleState, len(set.Rules)), handlers: handlers}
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
	for _, rule := range l.candidates(key) {
		if rule.matchesScope(scope) {
			result := rule.fire(ctx, l, key.name)
			result.matched = true
			return result
		}
	}
	return ruleResult{}
}

func (l *ruleList) candidates(key registryKey) []*ruleState {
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
	var cs []*ruleState
	for _, rule := range l.rules {
		if rule.matchesKey(key, declared && info.exactOnly) {
			cs = append(cs, rule)
		}
	}
	cs, _ = l.byKey.loadOrStore(key, cs)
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

// ruleResult is what a rule decides for an execution: whether it matched and fired and, for a fault key, how long
// it holds the call and what error it returns.
type ruleResult struct {
	matched  bool
	fired    bool
	err      error
	delay    time.Duration
	released chan struct{}
}

func (r *ruleState) fire(ctx context.Context, list *ruleList, name string) ruleResult {
	seed := list.seed
	key, created := r.keyState(seed, name)
	if created {
		list.handlers().sendActivation(ctx, Activation{KeyName: name, RulePattern: string(r.rule.Key), Active: key.activated})
	}
	if !key.activated {
		return ruleResult{}
	}
	n := key.next()
	if draw(seed, key.nameMix, n) >= r.fireCutoff {
		return ruleResult{}
	}
	fault := r.rule.Faults[0]
	if len(r.rule.Faults) > 1 {
		fault = r.faultFor(draw(seed^faultPickSalt, key.nameMix, n))
	}
	result := ruleResult{fired: true, err: pickError(fault.Errors, seed, key.nameMix, n)}
	// A rule fire is a return of true or of an error, or a pause for a delay.
	action := ActionReturn
	if fault.Delay != (Delay{}) {
		action = ActionPause
		result.delay = sampleDelay(fault.Delay, seed, key.nameMix, n)
		result.released = r.released
	}
	list.handlers().sendFire(ctx, Fire{
		KeyName:         name,
		RulePattern:     string(r.rule.Key),
		ExecutionNumber: n,
		Action:          action,
		Err:             result.err,
		Delay:           result.delay,
	})
	return result
}

type keyState struct {
	activated bool
	nameMix   uint64
	// executions counts the executions of the key under the rule, over all scopes that the rule
	// matches. The count is the number of an execution in its draws, so a seed replays the same
	// decisions only if the executions of a key arrive in the same order.
	executions atomic.Uint64
}

// next returns the number of the next execution of the key.
func (k *keyState) next() uint64 {
	return k.executions.Add(1)
}
