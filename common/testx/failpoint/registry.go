package failpoint

import (
	"maps"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher Matcher
	entry   entry
	facade  any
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

	// configured is set once a declared failpoint or a nonempty rule set is installed, and then stays set.
	configured atomic.Bool
	// Only the first execution of a name writes to this map, keeping repeated executions lock-free.
	executed syncMap[string, struct{}]

	observersMu sync.Mutex
	// observers is nil without observers; Observe replaces it as a whole, under observersMu.
	observers atomic.Pointer[[]*observer]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get[F failpointFacade](key KeyOf[F], matcher Matcher) F {
	var none F
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return none
	}
	for _, reg := range (*snapshot)[key.Name()] {
		if reg.matcher == matcher {
			if typed, ok := reg.facade.(F); ok {
				return typed
			}
			return none
		}
	}
	return none
}

// lookup prefers the most specific match, then the earliest registration, even if disabled.
// It records the execution before checking registrations.
func (r *Registry) lookup(name string, scope Scope) entry {
	if _, ok := r.executed.load(name); !ok {
		r.executed.loadOrStore(name, struct{}{})
	}
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	regs := (*snapshot)[name]
	var best entry
	bestSpecificity := -1
	for _, reg := range regs {
		if specificity := reg.matcher.specificity(); specificity > bestSpecificity && reg.matcher.matches(scope) {
			best, bestSpecificity = reg.entry, specificity
		}
	}
	if best == nil {
		// No registration applies: tell the ones that record why they did not fire.
		for _, reg := range regs {
			reg.entry.misses().noteMiss(scope)
		}
	}
	return best
}

// resolve gives matching registrations precedence, even when they are off. If none applies,
// the first rule that matches the key and scope decides instead.
func (r *Registry) resolve(name string, scope Scope) (entry, ruleResult) {
	if fp := r.lookup(name, scope); fp != nil {
		return fp, ruleResult{}
	}
	return nil, r.fireRule(name, scope)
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
	r.writeMu.Lock()
	var next map[string][]registration
	if snapshot := r.failpoints.Load(); snapshot != nil {
		next = maps.Clone(*snapshot)
	} else {
		next = make(map[string][]registration)
	}
	regs := next[name]
	var replaced entry
	replacing := false
	for i, reg := range regs {
		if reg.matcher == matcher {
			replaced = reg.entry
			regs = slices.Clone(regs)
			regs[i].entry, regs[i].facade = e, fp
			replacing = true
			break
		}
	}
	if !replacing {
		regs = append(slices.Clip(regs), registration{matcher: matcher, entry: e, facade: fp})
	}
	next[name] = regs
	r.failpoints.Store(&next)
	if !r.configured.Load() && isDeclared(name) {
		r.configured.Store(true)
	}
	r.writeMu.Unlock()
	if replaced != nil && replaced != e {
		replaced.Disable()
	}
}

// Delete removes the failpoint registered for key and matcher, if any, and disables it, which
// releases the executions that it blocks or pauses.
func (r *Registry) Delete(key AnyKey, matcher Matcher) {
	r.delete(key.Name(), matcher, nil)
}

// CompareAndDelete removes and disables fp if it is still registered for its key and matcher.
func (r *Registry) CompareAndDelete[F failpointFacade](fp F, matcher Matcher) bool {
	e := engineOf(fp)
	return e != nil && r.delete(e.keyName(), matcher, e)
}

func (r *Registry) delete(name string, matcher Matcher, expected entry) bool {
	var removed entry
	r.writeMu.Lock()
	if snapshot := r.failpoints.Load(); snapshot != nil {
		regs := (*snapshot)[name]
		for i, reg := range regs {
			if reg.matcher != matcher || (expected != nil && reg.entry != expected) {
				continue
			}
			removed = reg.entry
			next := maps.Clone(*snapshot)
			if len(regs) == 1 {
				delete(next, name)
			} else {
				next[name] = slices.Delete(slices.Clone(regs), i, i+1)
			}
			if len(next) == 0 {
				r.failpoints.Store(nil)
			} else {
				r.failpoints.Store(&next)
			}
			break
		}
	}
	r.writeMu.Unlock()
	if removed != nil {
		removed.Disable()
	}
	return removed != nil
}

// SetRules replaces the registry's rules and their seed. The registry consults the rules for a key
// only when no failpoint is registered for that key and scope, so a test's failpoint always wins
// over a rule.
//
// The first rule that matches the key and the scope decides, even if it did not activate the key. A
// rule with an ActivationProbability of 0 therefore keeps a key out of the rules after it.
//
// SetRules rejects rules shadowed by an earlier rule targeting the same kind of key, such as an
// exact key after a pattern that matches it.
//
// SetRules changes nothing and returns an error if a rule is invalid. Rule keys must be nonempty,
// exact keys must be declared and support the rule's kind, and probabilities must be in [0, 1].
// Rules targeting the same kind of key must have distinct key and scope pairs. A pattern that
// matches no key is valid. An empty RuleSet clears the rules.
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

// fireRule stops at the first match, even if it doesn't fire.
func (r *Registry) fireRule(name string, scope Scope) ruleResult {
	list := r.rules.Load()
	// A zero key has no name, which a pattern would otherwise match.
	if list == nil || name == "" {
		return ruleResult{}
	}
	for _, c := range list.candidates(keyName(name)) {
		if c.rule.Scope.matches(scope) {
			return c.fire(list, name, scope)
		}
	}
	return ruleResult{}
}

// NeverExecuted lists declared keys this registry has never reached, by name. Reaching a key counts even
// when nothing fires.
func (r *Registry) NeverExecuted() []KeyInfo {
	var never []KeyInfo
	for _, k := range Keys() {
		if _, ok := r.executed.load(k.Name); !ok {
			never = append(never, k)
		}
	}
	return never
}

// Configured reports whether a declared failpoint or a nonempty rule set has ever been installed.
func (r *Registry) Configured() bool {
	return r.configured.Load()
}
