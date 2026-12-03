package failpoint

import (
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher Matcher
	entry   entry
	// facade is the failpoint as the test sees it, which Get returns.
	facade any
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

	// configured is set once a failpoint or a rule was set, and then stays set.
	configured atomic.Bool
	// executed holds the names of the keys that were executed. It is read without a lock, and
	// only written on the first execution of a name, so no execution contends on it.
	executed syncMap[string, struct{}]

	observersMu sync.Mutex
	// observers is nil without observers; Observe replaces it as a whole, under observersMu.
	observers atomic.Pointer[[]*observer]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{
		failpoints: make(map[string][]registration),
	}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get[F failpointFacade](key KeyOf[F], matcher Matcher) F {
	var none F
	if !r.mayFire.Load() {
		return none
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, reg := range r.failpoints[key.Name()] {
		if reg.matcher == matcher {
			// A failpoint of another type, registered under the name of the key, is not the
			// key's.
			if typed, ok := reg.facade.(F); ok {
				return typed
			}
			return none
		}
	}
	return none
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
func (r *Registry) lookup(name string, scope Scope, canDerive bool) (_ entry, incomplete bool) {
	if !r.mayFire.Load() {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var fallback entry
	for _, reg := range r.failpoints[name] {
		switch {
		case reg.matcher.any():
			fallback = reg.entry
		case reg.matcher.matches(scope):
			return reg.entry, incomplete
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
		reg.entry.misses().noteMiss(scope)
	}
}

// resolve returns the failpoint that applies to the execution of name in scope, which the caller
// executes. If none applies and rules is true, the first rule that matches decides instead, and
// ruleFired reports whether it fires.
func (r *Registry) resolve(name string, scope Scope, rules bool) (fp entry, ruleFired bool) {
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
		return fp, false
	}
	// No registration applies, even after the scope was derived: tell the ones that record why
	// they did not fire.
	r.noteMisses(name, scope)
	if !rules {
		return nil, false
	}
	return nil, r.fireRule(name, scope, matchScope, derived, derive)
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. A replaced failpoint is disabled, which releases the executions that it
// blocks or pauses. It panics if fp is nil or its key has an empty name.
func (r *Registry) Set[F failpointFacade](fp F, matcher Matcher) {
	// A typed nil pointer is a nil failpoint too.
	if v := reflect.ValueOf(fp); !v.IsValid() || v.IsNil() {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	e := engineOf(fp)
	if e == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	name := e.keyName()
	if name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	var replaced entry
	r.mu.Lock()
	regs := r.failpoints[name]
	replacing := false
	for i := range regs {
		if regs[i].matcher == matcher {
			replaced, regs[i].entry, regs[i].facade = regs[i].entry, e, fp
			replacing = true
			break
		}
	}
	if !replacing {
		r.failpoints[name] = append(regs, registration{matcher: matcher, entry: e, facade: fp})
		r.mayFire.Store(true)
		r.configured.Store(true)
	}
	r.mu.Unlock()
	if replaced != nil && replaced != e {
		replaced.Disable()
	}
}

// Delete removes the failpoint registered for key and matcher, if any, and disables it, which
// releases the executions that it blocks or pauses.
func (r *Registry) Delete(key AnyKey, matcher Matcher) {
	var removed entry
	r.mu.Lock()
	regs := r.failpoints[key.Name()]
	for i := range regs {
		if regs[i].matcher == matcher {
			removed = regs[i].entry
			regs = append(regs[:i:i], regs[i+1:]...)
			break
		}
	}
	if len(regs) == 0 {
		delete(r.failpoints, key.Name())
	} else {
		r.failpoints[key.Name()] = regs
	}
	r.mayFire.Store(len(r.failpoints) > 0)
	r.mu.Unlock()
	if removed != nil {
		removed.Disable()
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
	if len(set.Rules) > 0 {
		r.configured.Store(true)
	}
	switch {
	case len(set.Rules) == 0:
		r.rules.Store(nil)
	case !prev.sameAs(set):
		r.rules.Store(newRuleList(r, set, prev))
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
			return c.fire(list, name, scope)
		}
	}
	return false
}

// markExecuted records that the key name was executed.
func (r *Registry) markExecuted(name string) {
	if _, ok := r.executed.load(name); !ok {
		r.executed.loadOrStore(name, struct{}{})
	}
}

// NeverExecuted returns the declared keys that no Trip or Execute call executed on the registry, sorted by
// name. A key executed under a rule or failpoint of any scope counts, whether it fired or not, and
// so does an execution that no failpoint or rule applied to.
func (r *Registry) NeverExecuted() []KeyInfo {
	var never []KeyInfo
	for _, k := range Keys() {
		if _, ok := r.executed.load(k.Name); !ok {
			never = append(never, k)
		}
	}
	return never
}

// Configured reports whether a failpoint or a rule was ever set, which tells a harness whether a
// report of NeverExecuted is worth its readers' attention.
func (r *Registry) Configured() bool {
	return r.configured.Load()
}
