package failpoint

import (
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

type keyName string

// KeyPattern selects keys by name. "*" matches any text, including none, anywhere in the name;
// there is no other syntax. A pattern without "*" names one key exactly. Key names cannot contain
// "*", so every key name is also the pattern that selects only that key.
type KeyPattern string

func (p KeyPattern) exact() bool {
	return !strings.Contains(string(p), "*")
}

func (p KeyPattern) matches(name keyName) bool {
	parts := strings.Split(string(p), "*")
	text := string(name)
	if len(parts) == 1 {
		return string(p) == text
	}
	if !strings.HasPrefix(text, parts[0]) {
		return false
	}
	text = text[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(text, part)
		if i < 0 {
			return false
		}
		text = text[i+len(part):]
	}
	return strings.HasSuffix(text, last)
}

// RuleSet is the rules of a registry and the seed of their draws. A seed only means something
// together with its rules.
type RuleSet struct {
	Seed  uint64
	Rules []Rule
}

func (s RuleSet) validate() error {
	rules := s.Rules
	type id struct {
		key   KeyPattern
		scope Matcher
		kind  reflect.Type
	}
	seen := make(map[id]bool, len(rules))
	for n, rule := range rules {
		if rule.Key == "" {
			return errors.New("failpoint rule key must not be empty")
		}
		if err := rule.validateDelay(); err != nil {
			return err
		}
		if rule.Key.exact() {
			if err := requireDeclared(string(rule.Key), rule.valueType()); err != nil {
				return err
			}
		}
		for _, p := range []float64{rule.ActivationProbability, rule.Probability} {
			if math.IsNaN(p) || p < 0 || p > 1 {
				return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", p, rule.Key)
			}
		}
		if err := rule.validateErrors(); err != nil {
			return err
		}
		i := id{rule.Key, rule.Scope, rule.valueType()}
		if seen[i] {
			return fmt.Errorf("duplicate failpoint rule for key %q with scope %s and the same kind", rule.Key, rule.Scope)
		}
		seen[i] = true
		for _, earlier := range rules[:n] {
			if earlier.shadows(rule) {
				return fmt.Errorf("failpoint rule for key %q and scope %s is never reached: the earlier rule for key %q and scope %s decides first",
					rule.Key, rule.Scope, earlier.Key, earlier.Scope)
			}
		}
	}
	return nil
}

func requireDeclared(name string, kind reflect.Type) error {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		if info.valueType != kind {
			switch kind {
			case errorType:
				return fmt.Errorf("failpoint rule key %q is not an error key; a rule with Errors fires only error keys", name)
			case durationType:
				return fmt.Errorf("failpoint rule key %q is not a time.Duration key; a rule with Delay fires only time.Duration keys", name)
			default:
				return fmt.Errorf("failpoint rule key %q is not a switch; a rule without Errors or Delay fires only switches", name)
			}
		}
		if info.noChaos {
			return fmt.Errorf("failpoint rule key %q is declared NoChaos; rules never fire it", name)
		}
		return nil
	}
	return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s",
		name, strings.Join(slices.Sorted(maps.Keys(declaredKeys)), ", "))
}

// ErrorChoice is an error that a rule can return, and how likely it is.
type ErrorChoice struct {
	// Err is returned as it is. It must be non-nil and comparable, and a rule must not list it twice.
	Err error
	// Probability is the chance of returning Err when an activated key executes.
	Probability float64
}

// DelayRange is an inclusive range of durations sampled uniformly at nanosecond resolution.
type DelayRange struct {
	Min, Max time.Duration
}

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule. Each execution of an activated key then has a chance to fire. The draws depend
// only on the seed, the key name and the execution number, so a seed replays the same decisions.
//
// Error, delay, and switch rules fire only keys of their respective kind.
type Rule struct {
	// Key patterns skip NoChaos keys. Naming one explicitly is an error.
	Key KeyPattern
	// Scope matches executions reporting every pair. Its zero value matches every execution.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the per-execution fire chance for an activated switch or duration key. It must
	// be zero when Errors is set.
	Probability float64
	// Errors lists choices in draw order. Each execution draws once against their cumulative
	// probabilities. Unassigned probability yields no error.
	Errors []ErrorChoice
	// Delay makes this a duration rule. It cannot be combined with Errors.
	Delay *DelayRange
}

func (r Rule) isError() bool {
	return len(r.Errors) > 0
}

func (r Rule) valueType() reflect.Type {
	switch {
	case r.Delay != nil:
		return durationType
	case r.isError():
		return errorType
	default:
		return nil
	}
}

func (r Rule) validateDelay() error {
	if r.Delay == nil {
		return nil
	}
	if r.isError() {
		return fmt.Errorf("failpoint rule for key %q cannot combine Delay with Errors", r.Key)
	}
	if r.Delay.Min < 0 {
		return fmt.Errorf("failpoint rule delay for key %q: minimum must be nonnegative", r.Key)
	}
	if r.Delay.Max <= 0 {
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be positive", r.Key)
	}
	if r.Delay.Max < r.Delay.Min {
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be at least the minimum", r.Key)
	}
	return nil
}

// maxErrorSum tolerates the rounding of probabilities that add up to 1.
const maxErrorSum = 1 + 1e-9

func (r Rule) validateErrors() error {
	if !r.isError() {
		return nil
	}
	if r.Probability != 0 {
		return fmt.Errorf("failpoint rule for key %q has Errors, so its Probability must be 0", r.Key)
	}
	sum := 0.0
	for i, c := range r.Errors {
		if c.Err == nil {
			return fmt.Errorf("failpoint rule for key %q has a nil error", r.Key)
		}
		value := reflect.ValueOf(c.Err)
		switch value.Kind() {
		case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
			if value.IsNil() {
				return fmt.Errorf("failpoint rule for key %q has a typed-nil error of type %T", r.Key, c.Err)
			}
		default:
		}
		// An interface field can make the error value incomparable even if its type is comparable.
		if !isComparableValue(value) {
			return fmt.Errorf("failpoint rule for key %q has an error of type %T with a value that is not comparable", r.Key, c.Err)
		}
		if math.IsNaN(c.Probability) || c.Probability < 0 || c.Probability > 1 {
			return fmt.Errorf("failpoint rule error probability %v for key %q is not in [0, 1]", c.Probability, r.Key)
		}
		for _, earlier := range r.Errors[:i] {
			if earlier.Err == c.Err {
				return fmt.Errorf("failpoint rule for key %q has a duplicate error %q", r.Key, c.Err)
			}
		}
		sum += c.Probability
	}
	if sum > maxErrorSum {
		return fmt.Errorf("failpoint rule error probabilities for key %q add up to %v, more than 1", r.Key, sum)
	}
	return nil
}

func isComparableValue(value reflect.Value) bool {
	if !value.IsValid() {
		return true
	}
	if !value.Type().Comparable() {
		return false
	}
	switch value.Kind() {
	case reflect.Interface:
		return isComparableValue(value.Elem())
	case reflect.Array:
		for i := range value.Len() {
			if !isComparableValue(value.Index(i)) {
				return false
			}
		}
	case reflect.Struct:
		for _, field := range value.Fields() {
			if !isComparableValue(field) {
				return false
			}
		}
	default:
	}
	return true
}

// Equal reports whether r and o are the same rule. Errors are the same if they are the same value,
// which for the usual pointer errors means the same error, not an equal message. Non-comparable
// errors are considered unequal.
func (r Rule) Equal(o Rule) bool {
	return r.Key == o.Key && r.Scope == o.Scope &&
		r.ActivationProbability == o.ActivationProbability && r.Probability == o.Probability &&
		(r.Delay == o.Delay || (r.Delay != nil && o.Delay != nil && *r.Delay == *o.Delay)) &&
		slices.EqualFunc(r.Errors, o.Errors, func(a, b ErrorChoice) bool {
			return isComparableValue(reflect.ValueOf(a.Err)) && isComparableValue(reflect.ValueOf(b.Err)) && a == b
		})
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// some narrower patterns. Shadowing requires the same rule kind and a scope that covers the later rule.
func (r Rule) shadows(later Rule) bool {
	return r.valueType() == later.valueType() && r.Key.matches(keyName(later.Key)) && r.Scope.subsetOf(later.Scope)
}

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// byName caches the matching rules per key name. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byName syncMap[keyName, []candidate]
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(set RuleSet, prev *ruleList) *ruleList {
	next := &ruleList{seed: set.Seed, rules: make([]*ruleState, len(set.Rules))}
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
	keysMu.Lock()
	info := declaredKeys[string(name)]
	keysMu.Unlock()
	var cs []candidate
	for _, rule := range l.rules {
		if !rule.Key.matches(name) || info.valueType != rule.valueType() || (info.noChaos && !rule.Key.exact()) {
			continue
		}
		cs = append(cs, candidate{rule: rule, key: rule.keyState(l.seed, name)})
	}
	cs, _ = l.byName.loadOrStore(name, cs)
	return cs
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// keys holds the keyState per key name the rule applies to.
	keys syncMap[keyName, *keyState]
}

func (r *ruleState) keyState(seed uint64, name keyName) *keyState {
	if st, ok := r.keys.load(name); ok {
		return st
	}
	mix := nameMix(string(name))
	st, _ := r.keys.loadOrStore(name, &keyState{activated: draw(seed, mix, 0) < r.ActivationProbability, nameMix: mix})
	return st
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

type candidate struct {
	rule *ruleState
	key  *keyState
}

type ruleResult struct {
	fired bool
	err   error
	delay time.Duration
}

func (c candidate) fire(seed uint64, scope Scope) ruleResult {
	if !c.key.activated {
		return ruleResult{}
	}
	n := c.key.counter(scope).Add(1)
	d := draw(seed, c.key.nameMix, n)
	if !c.rule.isError() {
		if d >= c.rule.Probability {
			return ruleResult{}
		}
		result := ruleResult{fired: true}
		if span := c.rule.Delay; span != nil {
			const delaySalt = 0x9e3779b97f4a7c15
			pcg := seededDraw(seed^delaySalt, c.key.nameMix, n)
			result.delay = span.Min + time.Duration(rand.New(&pcg).Uint64N(uint64(span.Max-span.Min)+1))
		}
		return result
	}
	sum := 0.0
	for _, choice := range c.rule.Errors {
		sum += choice.Probability
		if d < sum {
			return ruleResult{fired: true, err: choice.Err}
		}
	}
	return ruleResult{}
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
