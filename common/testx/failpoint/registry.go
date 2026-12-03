package failpoint

import (
	"slices"
	"sync"
	"sync/atomic"
)

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher   Matcher
	failpoint *SwitchFailpoint
}

// Registry manages failpoint instances.
// It provides thread-safe operations to register and query failpoints.
type Registry struct {
	mu sync.RWMutex
	// failpoints holds the registrations of each key name. A name has few registrations, so lookup
	// walks them.
	failpoints map[string][]registration
	// mayFire is true while a failpoint is registered. It is updated under mu, and read without it
	// by Get and lookup, so a lookup in an empty registry doesn't take the lock.
	mayFire atomic.Bool

	rulesMu sync.Mutex
	// rules holds the rules that SetRules set, nil when there are none. Executions read it without
	// a lock; SetRules replaces it whole.
	rules atomic.Pointer[ruleList]

	deriversMu sync.Mutex
	// derivers holds the scope derivers, nil while there are none. addDeriver replaces it as a
	// whole, under deriversMu.
	derivers atomic.Pointer[[]*deriver]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{
		failpoints: make(map[string][]registration),
	}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get(key Switch, matcher Matcher) *SwitchFailpoint {
	if !r.mayFire.Load() {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, reg := range r.failpoints[key.name] {
		if reg.matcher == matcher {
			return reg.failpoint
		}
	}
	return nil
}

// deriver is a hook of addDeriver. It is a pointer so that removing it finds it again.
type deriver struct {
	derive func(Scope) Scope
}

// addDeriver adds a hook that is called with each scope to derive. It returns a function that
// removes it, which is safe to call more than once.
func (r *Registry) addDeriver(derive func(Scope) Scope) (remove func()) {
	c := &deriver{derive: derive}
	r.deriversMu.Lock()
	defer r.deriversMu.Unlock()
	var next []*deriver
	if cur := r.derivers.Load(); cur != nil {
		next = slices.Clone(*cur)
	}
	next = append(next, c)
	r.derivers.Store(&next)
	return func() {
		r.deriversMu.Lock()
		defer r.deriversMu.Unlock()
		cur := r.derivers.Load()
		if cur == nil {
			return
		}
		var rest []*deriver
		for _, o := range *cur {
			if o != c {
				rest = append(rest, o)
			}
		}
		if len(rest) == 0 {
			r.derivers.Store(nil)
			return
		}
		r.derivers.Store(&rest)
	}
}

// AddScopeDerivers adds derivers that add the pairs of an execution's scope that its call site did
// not know, so that a failpoint or rule whose matcher is on another dimension can match. They run
// in the order given, each on the result of the previous one. It returns a function that removes
// them, which is safe to call more than once. It panics for a deriver without a Lookup or with the
// same dimension for From and To, and for one that adds the pair that an earlier deriver reads,
// which that deriver could then not use. Two derivers that are each other's reverse are allowed.
//
// The derivers run only when a matcher needs a dimension that the scope lacks, and without a lock
// of the registry, so a Lookup must be fast and must not block. Rules count an execution in the
// scope of its call site, not the derived one.
func (r *Registry) AddScopeDerivers(derivers ...Deriver) (remove func()) {
	for i, d := range derivers {
		if d.Lookup == nil || d.From == d.To || d.From == (Dimension{}) {
			//nolint:forbidigo // an invalid deriver is a programming error
			panic("failpoint: a deriver needs a Lookup and two different dimensions")
		}
		for _, earlier := range derivers[:i] {
			if d.To == earlier.From && d.From != earlier.To {
				//nolint:forbidigo // derivers in the wrong order are a programming error
				panic("failpoint: a deriver must come before the derivers that read the pair it adds")
			}
		}
	}
	return r.addDeriver(func(scope Scope) Scope {
		for _, d := range derivers {
			scope = d.Derive(scope)
		}
		return scope
	})
}

// deriveFunc returns the function that applies the hooks, nil if there are none.
func (r *Registry) deriveFunc() func(Scope) Scope {
	list := r.derivers.Load()
	if list == nil {
		return nil
	}
	return func(scope Scope) Scope {
		for _, c := range *list {
			scope = c.derive(scope)
		}
		return scope
	}
}

// lookup returns the failpoint that applies to the execution of name in scope. It takes a
// registration whose matcher matches the scope before one that matches any scope, even if the
// failpoint of the first is off. If canDerive, it also reports whether a registration that
// precedes the result has a matcher on a dimension that the scope lacks, so deriving the scope
// could change the result.
func (r *Registry) lookup(name string, scope Scope, canDerive bool) (_ *SwitchFailpoint, incomplete bool) {
	if !r.mayFire.Load() {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	regs := r.failpoints[name]
	var fallback *SwitchFailpoint
	for _, reg := range regs {
		switch {
		case reg.matcher.any():
			fallback = reg.failpoint
		case reg.matcher.matches(scope):
			return reg.failpoint, incomplete
		default:
			incomplete = incomplete || (canDerive && reg.matcher.missingFrom(scope))
		}
	}
	return fallback, incomplete
}

// noteMisses tells the failpoints registered for name that an execution in scope was not one that
// any of them applies to. Only the failpoints that asked to record it remember it.
func (r *Registry) noteMisses(name string, scope Scope) {
	if !r.mayFire.Load() {
		return
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, reg := range r.failpoints[name] {
		reg.failpoint.noteMiss(scope)
	}
}

// trip reports whether the switch name fires in the execution with scope.
func (r *Registry) trip(name string, scope Scope) bool {
	derive := r.deriveFunc()
	matchScope, derived := scope, false
	fp, incomplete := r.lookup(name, matchScope, derive != nil)
	if incomplete {
		// The hook runs without the lock of lookup. It gets a copy, so that the scope of the
		// call site doesn't escape on the path that doesn't derive.
		matchScope, derived = derive(slices.Clone(scope)), true
		fp, _ = r.lookup(name, matchScope, false)
	}
	if fp != nil {
		return fp.fire()
	}
	// No registration applies, even after the scope was derived: tell the ones that record why
	// they did not fire.
	r.noteMisses(name, scope)
	return r.fireRule(name, scope, matchScope, derived, derive)
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. It panics if fp is nil or its key has an empty name.
func (r *Registry) Set(fp *SwitchFailpoint, matcher Matcher) {
	if fp == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	name := fp.key.name
	if name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	regs := r.failpoints[name]
	for i := range regs {
		if regs[i].matcher == matcher {
			regs[i].failpoint = fp
			return
		}
	}
	r.failpoints[name] = append(regs, registration{matcher: matcher, failpoint: fp})
	r.mayFire.Store(true)
}

// Delete removes the failpoint registered for key and matcher.
func (r *Registry) Delete(key Switch, matcher Matcher) {
	r.mu.Lock()
	defer r.mu.Unlock()
	regs := r.failpoints[key.name]
	for i := range regs {
		if regs[i].matcher == matcher {
			regs = append(regs[:i:i], regs[i+1:]...)
			break
		}
	}
	if len(regs) == 0 {
		delete(r.failpoints, key.name)
	} else {
		r.failpoints[key.name] = regs
	}
	r.mayFire.Store(len(r.failpoints) > 0)
}

// SetRules replaces the registry's rules and their seed. The registry consults the rules for a key
// only when no failpoint is registered for that key and scope, so a test's failpoint always wins
// over a rule.
//
// The first rule that matches the key and the scope decides, even if it did not activate the key. A
// rule with an ActivationProbability of 0 therefore keeps a key out of the rules after it.
//
// SetRules returns an error for a rule that an earlier rule always decides first, such as an exact
// key after a pattern that matches it, since it could never fire.
//
// SetRules changes nothing and returns an error if a rule is invalid: an empty key, a probability
// outside [0, 1], a key that is neither a pattern nor declared, or the same key and scope as
// another rule. A pattern that matches no key is valid. An empty RuleSet clears the rules.
//
// A rule equal to one in the previous list keeps its execution counters, unless the seed changes.
// Any other rule starts with fresh counters and fresh activation decisions.
func (r *Registry) SetRules(set RuleSet) error {
	if err := set.validate(); err != nil {
		return err
	}
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	prev := r.rules.Load()
	switch {
	case len(set.Rules) == 0:
		r.rules.Store(nil)
	case !prev.sameAs(set):
		r.rules.Store(newRuleList(set, prev))
	}
	return nil
}

// ClearRules removes the rules if they are still those of set, and reports whether it did. An owner
// of rules uses it to remove its own, and leaves the rules that someone replaced them with.
func (r *Registry) ClearRules(set RuleSet) bool {
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	if !r.rules.Load().sameAs(set) {
		return false
	}
	r.rules.Store(nil)
	return true
}

// fireRule reports whether the first rule that matches the key name and the scope fires. The rules
// match matchScope, which is scope if the execution was not derived; the first rule with a matcher
// on a dimension that matchScope lacks derives it. The counter is selected by scope, whatever the
// derivation adds.
func (r *Registry) fireRule(name string, scope, matchScope Scope, derived bool, derive func(Scope) Scope) bool {
	list := r.rules.Load()
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || name == "" {
		return false
	}
	for _, c := range list.candidates(keyName(name)) {
		if !derived && derive != nil && c.rule.Scope.missingFrom(matchScope) {
			matchScope, derived = derive(slices.Clone(scope)), true
		}
		if c.rule.Scope.matches(matchScope) {
			return c.fire(list.seed, scope)
		}
	}
	return false
}
