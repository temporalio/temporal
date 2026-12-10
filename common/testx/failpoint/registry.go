package failpoint

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

type registryKey struct {
	name string
	kind keyKind
}

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher Matcher
	entry   entry
	handle  Handle
}

// Registry manages failpoint instances.
// It supports concurrent registration and queries using immutable snapshots of registrations.
type Registry struct {
	registryExt

	writeMu sync.Mutex
	// failpoints holds the registrations of each key and is nil when empty. A key has few
	// registrations, so lookup walks them.
	failpoints atomic.Pointer[map[registryKey][]*registration]

	rulesMu sync.Mutex
	// rules holds the rules that SetRules set, nil when there are none. Executions read it without
	// a lock; SetRules replaces it whole.
	rules atomic.Pointer[ruleList]

	everConfigured atomic.Bool
	executed       syncMap[registryKey, struct{}]
	observers      observerHub
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns the zero
// handle if not found.
func (r *Registry) Get[F Handle](key KeyOf[F], matcher Matcher) F {
	var none F
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return none
	}
	for _, reg := range (*snapshot)[key.registryKey()] {
		if !reg.matcher.Equal(matcher) {
			continue
		}
		if fp, ok := reg.handle.(F); ok {
			return fp
		}
		break
	}
	return none
}

// Reached records both of wrapper's keys without looking up a failpoint or rule.
// A nil Registry ignores the call.
func (r *Registry) Reached(wrapper Wrapper) {
	if r == nil {
		return
	}
	r.recordReached(wrapper.Before().registryKey())
	r.recordReached(wrapper.After().registryKey())
}

// ReachedKey records a Switch or FaultKey without looking up a failpoint or rule.
// A nil Registry ignores the call.
func (r *Registry) ReachedKey(key anyKey) {
	if r == nil || key == nil {
		return
	}
	r.recordReached(key.registryKey())
}

func (r *Registry) recordReached(key registryKey) {
	if key.name != "" && (key.kind == kindSwitch || key.kind == kindFault) {
		// After the first execution, recording is a lock-free lookup with no allocation.
		if _, ok := r.executed.load(key); !ok {
			r.executed.loadOrStore(key, struct{}{})
		}
	}
}

// RegistrationState is a snapshot of the action registered for a key and scope.
type RegistrationState struct {
	Scope  map[string]string
	Action Action
	Once   bool
}

// KeyRegistrations describes a declared key and its active or disabled registrations.
type KeyRegistrations struct {
	KeyInfo
	Registrations []RegistrationState
}

// KeyRegistrations returns the declared keys in name order and the registrations for each key.
func (r *Registry) KeyRegistrations() []KeyRegistrations {
	keys := Keys()
	snapshot := r.failpoints.Load()
	result := make([]KeyRegistrations, 0, len(keys))
	for _, key := range keys {
		info := KeyRegistrations{KeyInfo: key}
		if snapshot != nil {
			for _, reg := range (*snapshot)[registryKey{name: key.Name, kind: keyKind(key.Kind)}] {
				action, once := reg.entry.state()
				if key.Kind == KeyKindSwitch && action == ActionReturn {
					action = ActionOn
				}
				var scope map[string]string
				if len(reg.matcher.conditions) > 0 {
					scope = make(map[string]string, len(reg.matcher.conditions))
					for _, condition := range reg.matcher.conditions {
						scope[condition.dimension.name] = condition.value
					}
				}
				info.Registrations = append(info.Registrations, RegistrationState{Scope: scope, Action: action, Once: once})
			}
		}
		result = append(result, info)
	}
	return result
}

// lookup returns the most specific unspent match, breaking ties by registration order, even if it is off.
func (r *Registry) lookup(key registryKey, scope Scope) entry {
	r.recordReached(key)
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	regs := (*snapshot)[key]
	var best entry
	bestSpecificity := -1
	for _, reg := range regs {
		if specificity := reg.matcher.specificity(); specificity > bestSpecificity &&
			reg.matcher.matches(scope) && !reg.entry.isSpent() {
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

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. It disables a replaced failpoint and panics if fp is nil or its key has an
// empty name. The returned function removes and disables this registration if it is still current.
// Setting the same failpoint for the same matcher keeps the existing registration.
func (r *Registry) Set[F Handle](fp F, matcher Matcher) (remove func()) {
	e := fp.asEntry()
	if e == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	key := e.registryKey()
	if key.name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	var current map[registryKey][]*registration
	if snapshot := r.failpoints.Load(); snapshot != nil {
		current = *snapshot
	}
	regs := current[key]
	i := slices.IndexFunc(regs, func(reg *registration) bool { return reg.matcher.Equal(matcher) })
	if i >= 0 && regs[i].entry == e {
		registered := regs[i]
		return func() { r.compareAndDelete(key, matcher, registered) }
	}
	registered := &registration{matcher: matcher, entry: e, handle: fp}
	next := maps.Clone(current)
	if next == nil {
		next = make(map[registryKey][]*registration)
	}
	var replaced entry
	if i >= 0 {
		replaced = regs[i].entry
		regs = slices.Clone(regs)
		regs[i] = registered
	} else {
		regs = append(slices.Clip(regs), registered)
	}
	next[key] = regs
	r.everConfigured.Store(true)
	r.failpoints.Store(&next)
	if replaced != nil {
		replaced.Disable()
	}
	return func() { r.compareAndDelete(key, matcher, registered) }
}

// Delete removes and disables the failpoint registered for key and matcher.
func (r *Registry) Delete(key anyKey, matcher Matcher) {
	r.compareAndDelete(key.registryKey(), matcher, nil)
}

func (r *Registry) compareAndDelete(key registryKey, matcher Matcher, expected *registration) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return
	}
	regs := (*snapshot)[key]
	for i, reg := range regs {
		if !reg.matcher.Equal(matcher) || (expected != nil && reg != expected) {
			continue
		}
		next := maps.Clone(*snapshot)
		if len(regs) == 1 {
			delete(next, key)
		} else {
			next[key] = slices.Delete(slices.Clone(regs), i, i+1)
		}
		if len(next) == 0 {
			r.failpoints.Store(nil)
		} else {
			r.failpoints.Store(&next)
		}
		reg.entry.Disable()
		return
	}
}

// SetRules replaces the registry's rules and their seed. The registry consults the rules for a switch
// only when no switch failpoint applies to its scope, so a test's switch failpoint always wins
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
// Replacing or removing a rule state releases its in-flight delays.
func (r *Registry) SetRules(set RuleSet) error {
	_, err := r.setRules(set)
	return err
}

// SetRulesAndCheckPrevious replaces the rules as SetRules does and reports whether the rules it
// replaced matched previous. Empty rule sets match regardless of seed.
func (r *Registry) SetRulesAndCheckPrevious(set, previous RuleSet) (bool, error) {
	prev, err := r.setRules(set)
	if err != nil {
		return false, err
	}
	return (prev == nil && len(previous.Rules) == 0) || prev.sameAs(previous), nil
}

func (r *Registry) setRules(set RuleSet) (*ruleList, error) {
	if err := set.validate(); err != nil {
		return nil, err
	}
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	prev := r.rules.Load()
	switch {
	case len(set.Rules) == 0:
		r.replaceRules(nil)
	case !prev.sameAs(set):
		r.everConfigured.Store(true)
		r.replaceRules(newRuleList(set, prev, r.observers.snapshot))
	default:
	}
	return prev, nil
}

// ClearRules removes the rules if they are still those of set, and reports whether it did. An owner
// of rules uses it to remove its own, and leaves the rules that someone replaced them with.
func (r *Registry) ClearRules(set RuleSet) bool {
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	if !r.rules.Load().sameAs(set) {
		return false
	}
	r.replaceRules(nil)
	return true
}

// replaceRules publishes next and releases retired rules while the caller holds rulesMu.
func (r *Registry) replaceRules(next *ruleList) {
	prev := r.rules.Swap(next)
	if prev == nil {
		return
	}
	for _, rule := range prev.rules {
		if next == nil || !slices.Contains(next.rules, rule) {
			close(rule.released)
		}
	}
}

// fireRule returns the result of the first rule that matches the key and the scope.
func (r *Registry) fireRule(ctx context.Context, key registryKey, scope Scope) ruleResult {
	list := r.rules.Load()
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || key.name == "" {
		return ruleResult{}
	}
	return list.decide(ctx, key, scope)
}

// NeverExecuted returns declared keys that no call reached on this registry, sorted by name.
// Reaching a key counts even if no failpoint or rule fires. Reached and ReachedKey record keys
// when a call skips the lookup.
func (r *Registry) NeverExecuted() []KeyInfo {
	var never []KeyInfo
	for _, key := range Keys() {
		if _, ok := r.executed.load(registryKey{name: key.Name, kind: keyKind(key.Kind)}); !ok {
			never = append(never, key)
		}
	}
	return never
}

// Configured reports whether the registry has any registrations or rules.
func (r *Registry) Configured() bool {
	return r.failpoints.Load() != nil || r.rules.Load() != nil
}

// EverConfigured reports whether a failpoint or a nonempty rule set has ever been installed,
// even after all registrations and rules have been removed. It returns false for a nil Registry.
func (r *Registry) EverConfigured() bool {
	return r != nil && r.everConfigured.Load()
}
