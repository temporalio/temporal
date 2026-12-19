package failpoint

import (
	"context"
	"errors"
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

type registrySnapshot struct {
	// registrations holds the registrations of each key. A key has few registrations, so lookup walks them.
	registrations map[registryKey][]*registration
	// rules holds the installed rules, nil when there are none.
	rules *ruleList
}

// Registry manages failpoint instances.
// It supports concurrent registration and queries using immutable snapshots of registrations and rules.
type Registry struct {
	registryExt

	ctxSource bool

	writeMu sync.Mutex
	// rulesVersion identifies the current rules installation and is guarded by writeMu.
	rulesVersion uint64
	// state is nil when empty. Executions read it without a lock.
	state atomic.Pointer[registrySnapshot]

	handlers eventHandlers
}

// FromCtx is a marker value passed where a registry is expected, not a function.
// Pass it to a FaultKey, ValueKey, or Switch execution to use the registries attached to its context.
// FromCtx has no effect on wrappers. They need a concrete registry, and failpointlint reports FromCtx.
var FromCtx = &Registry{ctxSource: true}

type registryContextKey struct{}

// WithRegistry attaches r after any registries already attached to ctx.
// It ignores a nil registry and panics if r is FromCtx.
func WithRegistry(ctx context.Context, r *Registry) context.Context {
	if r == nil {
		return ctx
	}
	if r.ctxSource {
		//nolint:forbidigo // attaching the marker instead of a registry is a programming error
		panic("failpoint: cannot attach FromCtx to a context")
	}
	return context.WithValue(ctx, registryContextKey{}, slices.Concat(contextRegistries(ctx), []*Registry{r}))
}

// Registries returns a copy of the registries attached to ctx in attachment order, or nil if none.
func Registries(ctx context.Context) []*Registry {
	return slices.Clone(contextRegistries(ctx))
}

func contextRegistries(ctx context.Context) []*Registry {
	if ctx == nil {
		return nil
	}
	registries, ok := ctx.Value(registryContextKey{}).([]*Registry)
	if !ok {
		return nil
	}
	return registries
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) snapshot() registrySnapshot {
	if state := r.state.Load(); state != nil {
		return *state
	}
	return registrySnapshot{}
}

// publish updates the snapshot while the caller holds writeMu.
func (r *Registry) publish(next registrySnapshot) {
	if len(next.registrations) == 0 {
		if next.rules == nil {
			r.state.Store(nil)
			return
		}
		next.registrations = nil
	}
	r.state.Store(&next)
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns the zero
// handle if not found.
func (r *Registry) Get[F Handle](key KeyOf[F], matcher Matcher) F {
	var none F
	for _, reg := range r.snapshot().registrations[key.registryKey()] {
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

// RegistrationState is a snapshot of the action registered for a key and scope.
type RegistrationState struct {
	Scope  map[string]string
	Action Action
	// Once reports whether the current action was configured to fire once.
	Once bool
	// RemainingFires counts the fires left for a finite action. Zero also represents an unlimited action.
	RemainingFires int
	// Spent reports whether the action reached its fire limit and the registration now falls through.
	Spent bool
}

// KeyRegistrations describes a declared key and its active, disabled, or spent registrations.
type KeyRegistrations struct {
	KeyInfo
	Registrations []RegistrationState
}

// KeyRegistrations returns the declared keys in name order and the registrations for each key.
func (r *Registry) KeyRegistrations() []KeyRegistrations {
	return r.RegistrationsForKeys(Keys())
}

// RegistrationsForKeys snapshots the registrations of the supplied keys in their given order.
func (r *Registry) RegistrationsForKeys(keys []KeyInfo) []KeyRegistrations {
	registrations := r.snapshot().registrations
	result := make([]KeyRegistrations, 0, len(keys))
	for _, key := range keys {
		info := KeyRegistrations{KeyInfo: key}
		for _, reg := range registrations[registryKey{name: key.Name, kind: keyKind(key.Kind)}] {
			state := reg.entry.state()
			if len(reg.matcher.conditions) > 0 {
				state.Scope = make(map[string]string, len(reg.matcher.conditions))
				for _, condition := range reg.matcher.conditions {
					state.Scope[condition.dimension.name] = condition.value
				}
			}
			info.Registrations = append(info.Registrations, state)
		}
		result = append(result, info)
	}
	return result
}

// lookup returns the most specific unspent match that is not in skip, breaking ties by registration
// order, even if it is off.
func (r *Registry) lookup(key registryKey, scope Scope, skip []*registration) *registration {
	regs := r.snapshot().registrations[key]
	var best *registration
	bestSpecificity := -1
	for _, reg := range regs {
		if specificity := reg.matcher.specificity(); specificity > bestSpecificity &&
			reg.matcher.matches(scope) && !reg.entry.isSpent() && !slices.Contains(skip, reg) {
			best, bestSpecificity = reg, specificity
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

func (r *Registry) isCurrent(key registryKey, reg *registration) bool {
	return slices.Contains(r.snapshot().registrations[key], reg)
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. It disables a replaced failpoint and panics if fp is nil or its key has an
// empty name. The returned function removes and disables this registration if it is still current.
// Setting the same failpoint for the same matcher keeps the existing registration.
// Set panics if r is FromCtx.
// Set panics if fp is already registered in r for a different matcher.
func (r *Registry) Set[F Handle](fp F, matcher Matcher) (remove func()) {
	remove, _ = r.set(fp, matcher, func(Handle) bool { return true })
	return remove
}

// SetIf is Set that replaces a failpoint registered for the same key and matcher only if canReplace
// accepts it. It reports false and registers nothing otherwise, and the check and the registration are one
// step, so no other writer slips in between. A nil canReplace accepts none.
func (r *Registry) SetIf[F Handle](fp F, matcher Matcher, canReplace func(existing Handle) bool) (remove func(), ok bool) {
	if canReplace == nil {
		canReplace = func(Handle) bool { return false }
	}
	return r.set(fp, matcher, canReplace)
}

func (r *Registry) set[F Handle](fp F, matcher Matcher, canReplace func(existing Handle) bool) (remove func(), ok bool) {
	if r.ctxSource {
		//nolint:forbidigo // configuring the marker instead of a registry is a programming error
		panic("failpoint: cannot register a failpoint on FromCtx")
	}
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
	next := r.snapshot()
	regs := next.registrations[key]
	i := indexByMatcher(regs, matcher)
	if i >= 0 && regs[i].entry == e {
		registered := regs[i]
		return func() { r.compareAndDelete(key, matcher, registered) }, true
	}
	if i >= 0 && !canReplace(regs[i].handle) {
		return nil, false
	}
	for _, reg := range regs {
		if reg.entry == e {
			//nolint:forbidigo // registering the same handle for two matchers is a programming error
			panic("failpoint: a handle can only be registered for one matcher")
		}
	}
	registered := &registration{matcher: matcher, entry: e, handle: fp}
	next.registrations = maps.Clone(next.registrations)
	if next.registrations == nil {
		next.registrations = make(map[registryKey][]*registration)
	}
	var replaced entry
	if i >= 0 {
		replaced = regs[i].entry
		regs = slices.Clone(regs)
		regs[i] = registered
	} else {
		regs = append(slices.Clip(regs), registered)
	}
	next.registrations[key] = regs
	r.publish(next)
	if replaced != nil {
		replaced.Disable()
	}
	return func() { r.compareAndDelete(key, matcher, registered) }, true
}

// Delete removes and disables the failpoint registered for key and matcher.
func (r *Registry) Delete(key anyKey, matcher Matcher) {
	r.compareAndDelete(key.registryKey(), matcher, nil)
}

// DisableAll removes all registrations and rules and releases their blocked executions.
func (r *Registry) DisableAll() {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.snapshot()
	r.replaceRules(registrySnapshot{rules: snapshot.rules}, nil)
	for _, regs := range snapshot.registrations {
		for _, reg := range regs {
			reg.entry.Disable()
		}
	}
}

func (r *Registry) compareAndDelete(key registryKey, matcher Matcher, expected *registration) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	next := r.snapshot()
	regs := next.registrations[key]
	var i int
	if expected == nil {
		i = indexByMatcher(regs, matcher)
	} else {
		i = slices.Index(regs, expected)
	}
	if i < 0 {
		return
	}
	next.registrations = maps.Clone(next.registrations)
	if len(regs) == 1 {
		delete(next.registrations, key)
	} else {
		next.registrations[key] = slices.Delete(slices.Clone(regs), i, i+1)
	}
	r.publish(next)
	regs[i].entry.Disable()
}

func indexByMatcher(regs []*registration, matcher Matcher) int {
	for i, reg := range regs {
		if reg.matcher.Equal(matcher) {
			return i
		}
	}
	return -1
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
// SetRules changes nothing and returns an error if a rule is invalid: an invalid key name or pattern, a probability
// outside [0, 1], a key that is neither a pattern nor declared, or the same key and scope as
// another rule. A pattern that matches no key is valid. An empty RuleSet clears the rules.
//
// A rule equal to one in the previous list keeps its execution counters, unless the seed changes.
// Any other rule starts with fresh counters and fresh activation decisions.
// Replacing or removing a rule state releases its in-flight delays.
// SetRules returns an error if r is FromCtx.
func (r *Registry) SetRules(set RuleSet) error {
	_, err := r.InstallRules(set)
	return err
}

// InstallRules sets rules as SetRules does and returns a function that removes only this installation.
// Installing identical rules transfers ownership and preserves the rules' state.
func (r *Registry) InstallRules(set RuleSet) (remove func(), err error) {
	if r.ctxSource {
		return nil, errors.New("failpoint: cannot set rules on FromCtx")
	}
	// The registry keeps the rules, so it keeps its own copy: the caller may edit its slices afterwards.
	set = set.clone()
	if err := set.validate(); err != nil {
		return nil, err
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.snapshot()
	next := snapshot.rules
	if len(set.Rules) == 0 {
		next = nil
	} else if !next.sameAs(set) {
		next = newRuleList(set, next, r.handlers.snapshot)
	}
	r.replaceRules(snapshot, next)
	version := r.rulesVersion
	return func() { r.removeRules(version) }, nil
}

// removeRules removes the rules if the installation is still current.
func (r *Registry) removeRules(version uint64) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if r.rulesVersion == version {
		r.replaceRules(r.snapshot(), nil)
	}
}

// replaceRules publishes next and releases retired rules while the caller holds writeMu.
func (r *Registry) replaceRules(snapshot registrySnapshot, next *ruleList) {
	r.rulesVersion++
	prev := snapshot.rules
	snapshot.rules = next
	r.publish(snapshot)
	if prev == nil || prev == next {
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
	list := r.snapshot().rules
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || key.name == "" {
		return ruleResult{}
	}
	return list.decide(ctx, key, scope)
}

// Configured reports whether the registry has any registrations or rules.
func (r *Registry) Configured() bool {
	return r.state.Load() != nil
}
