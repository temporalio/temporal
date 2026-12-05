package failpoint

import (
	"maps"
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
// It supports concurrent registration and queries using immutable snapshots of registrations.
type Registry struct {
	writeMu sync.Mutex
	// failpoints holds the registrations of each key name and is nil when empty. A name has few
	// registrations, so lookup walks them.
	failpoints atomic.Pointer[map[string][]registration]

	rulesMu sync.Mutex
	// rules holds the rules that SetRules set, nil when there are none. Executions read it without
	// a lock; SetRules replaces it whole.
	rules atomic.Pointer[ruleList]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get(key Switch, matcher Matcher) *SwitchFailpoint {
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	for _, reg := range (*snapshot)[key.name] {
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
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	regs := (*snapshot)[name]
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
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	var next map[string][]registration
	if snapshot := r.failpoints.Load(); snapshot != nil {
		next = maps.Clone(*snapshot)
	} else {
		next = make(map[string][]registration)
	}
	regs := next[name]
	replaced := false
	for i, reg := range regs {
		if reg.matcher == matcher {
			regs = slices.Clone(regs)
			regs[i].failpoint = fp
			replaced = true
			break
		}
	}
	if !replaced {
		regs = append(slices.Clip(regs), registration{matcher: matcher, failpoint: fp})
	}
	next[name] = regs
	r.failpoints.Store(&next)
}

// Delete removes the failpoint registered for key and matcher.
func (r *Registry) Delete(key Switch, matcher Matcher) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return
	}
	regs := (*snapshot)[key.name]
	for i, reg := range regs {
		if reg.matcher != matcher {
			continue
		}
		next := maps.Clone(*snapshot)
		if len(regs) == 1 {
			delete(next, key.name)
		} else {
			next[key.name] = slices.Delete(slices.Clone(regs), i, i+1)
		}
		if len(next) == 0 {
			r.failpoints.Store(nil)
		} else {
			r.failpoints.Store(&next)
		}
		return
	}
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
	default:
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

// fireRule reports whether the first rule that matches the key name and the scope fires.
func (r *Registry) fireRule(name string, scope Scope) bool {
	list := r.rules.Load()
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || name == "" {
		return false
	}
	for _, c := range list.candidates(keyName(name)) {
		if c.rule.Scope.matches(scope) {
			return c.fire(list.seed, scope)
		}
	}
	return false
}
