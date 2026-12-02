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

// lookup returns the failpoint that applies to the execution of name in scope. It takes a
// registration whose matcher matches the scope before one that matches any scope, even if the
// failpoint of the first is off.
func (r *Registry) lookup(name string, scope Scope) *SwitchFailpoint {
	if !r.mayFire.Load() {
		return nil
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
			return reg.failpoint
		default:
		}
	}
	if fallback == nil {
		// No registration applies: tell the ones that record why they did not fire.
		for _, reg := range regs {
			reg.failpoint.noteMiss(scope)
		}
	}
	return fallback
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
	seed, rules := set.Seed, set.Rules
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
