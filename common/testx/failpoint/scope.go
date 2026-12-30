package failpoint

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Dimension names one aspect that a call site can tell about an execution, such as the tenant it
// runs for. The package gives dimensions no meaning; the code that declares one does.
type Dimension struct {
	name string
}

// NewDimension returns the dimension with the given name. It panics on an empty name, which would
// make a Matcher that matches every execution.
func NewDimension(name string) Dimension {
	if name == "" {
		//nolint:forbidigo // an empty dimension name is a programming error
		panic("failpoint: empty dimension name")
	}
	return Dimension{name: name}
}

// Name returns the name of the dimension, which scopes and requests use to refer to it.
func (d Dimension) Name() string {
	return d.name
}

// Is returns the value that a call site reports for the dimension. The value can be of any
// string-based type, such as a tenant ID, and is compared as a string.
func (d Dimension) Is[V ~string](value V) ScopeValue {
	return ScopeValue{dimension: d, value: string(value)}
}

// Matches returns a Matcher for executions that report value for the dimension. The value can be
// of any string-based type, and is compared as a string. The zero Dimension matches every scope.
func (d Dimension) Matches[V ~string](value V) Matcher {
	if d == (Dimension{}) {
		return Matcher{}
	}
	return Matcher{conditions: []ScopeValue{d.Is(value)}}
}

// ScopeValue is a value of one dimension.
type ScopeValue struct {
	dimension Dimension
	value     string
}

// String returns the dimension and the value as name=value.
func (v ScopeValue) String() string {
	return v.dimension.name + "=" + v.value
}

// Scope is what a call site knows about an execution.
type Scope = []ScopeValue

type scopeContextKey struct{}

// WithScope returns a context with the given ambient scope values. New values override
// inherited values of the same dimension. If a dimension appears twice, its last value wins.
func WithScope(ctx context.Context, values ...ScopeValue) context.Context {
	if len(values) == 0 {
		return ctx
	}
	return context.WithValue(ctx, scopeContextKey{}, mergeScope(contextScope(ctx), values))
}

// ScopeFrom returns a copy of the ambient scope, sorted by dimension, or nil if none is set.
func ScopeFrom(ctx context.Context) Scope {
	return slices.Clone(contextScope(ctx))
}

func contextScope(ctx context.Context) Scope {
	if ctx == nil {
		return nil
	}
	scope, ok := ctx.Value(scopeContextKey{}).(Scope)
	if !ok {
		return nil
	}
	return scope
}

func scopeWithContext(ctx context.Context, explicit Scope) Scope {
	ambient := contextScope(ctx)
	if len(ambient) == 0 {
		if len(explicit) <= 1 {
			return explicit
		}
		// The common case with distinct dimensions needs no copy.
		for i, value := range explicit {
			if slices.ContainsFunc(explicit[:i], func(prior ScopeValue) bool {
				return prior.dimension == value.dimension
			}) {
				return mergeScope(nil, explicit)
			}
		}
		return explicit
	}
	if len(explicit) == 0 {
		return ambient
	}
	return mergeScope(ambient, explicit)
}

func mergeScope(ambient, explicit Scope) Scope {
	values := slices.Concat(ambient, explicit)
	// Put the last value of each dimension first so compaction keeps it.
	slices.Reverse(values)
	slices.SortStableFunc(values, func(a, b ScopeValue) int {
		return cmp.Compare(a.dimension.name, b.dimension.name)
	})
	return slices.CompactFunc(values, func(a, b ScopeValue) bool {
		return a.dimension == b.dimension
	})
}

// formatScope returns the values of the scope as space-separated name=value pairs.
func formatScope(scope Scope) string {
	if len(scope) == 0 {
		return "no scope"
	}
	parts := make([]string, len(scope))
	for i, v := range scope {
		parts[i] = v.String()
	}
	return strings.Join(parts, " ")
}

// Matcher selects executions that report all its conditions. The zero Matcher selects every execution.
// A Matcher cannot be compared with == or used as a map key. Equal reports whether two matchers have
// the same conditions.
type Matcher struct {
	conditions []ScopeValue // Sorted by dimension name, with one condition per dimension.
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

// Equal reports whether the matchers have the same conditions.
func (m Matcher) Equal(other Matcher) bool {
	return slices.Equal(m.conditions, other.conditions)
}

// And combines two matchers. It panics if the result repeats a dimension. AnyScope.And(m) is m.
func (m Matcher) And(other Matcher) Matcher {
	left, right := m.conditions, other.conditions
	conditions := make([]ScopeValue, 0, len(left)+len(right))
	for len(left) > 0 && len(right) > 0 {
		switch cmp.Compare(left[0].dimension.name, right[0].dimension.name) {
		case -1:
			conditions = append(conditions, left[0])
			left = left[1:]
		case 1:
			conditions = append(conditions, right[0])
			right = right[1:]
		default:
			//nolint:forbidigo // a repeated dimension is a programming error
			panic(fmt.Sprintf("failpoint: a matcher has dimension %q twice", left[0].dimension.name))
		}
	}
	conditions = append(conditions, left...)
	conditions = append(conditions, right...)
	return Matcher{conditions: conditions}
}

// MatchScope builds a matcher from named dimensions and nonempty values. Unknown names and
// multiple names for the same dimension are rejected.
func MatchScope(scope map[string]string, dimensions map[string]Dimension) (Matcher, error) {
	var matcher Matcher
	// Sort the names so the first validation error is deterministic.
	for _, name := range slices.Sorted(maps.Keys(scope)) {
		dimension, ok := dimensions[name]
		if !ok {
			return Matcher{}, fmt.Errorf("unknown scope dimension %q; known dimensions: %s",
				name, strings.Join(slices.Sorted(maps.Keys(dimensions)), ", "))
		}
		if dimension == (Dimension{}) {
			return Matcher{}, fmt.Errorf("scope dimension %q maps to the zero dimension", name)
		}
		value := scope[name]
		if value == "" {
			return Matcher{}, fmt.Errorf("scope dimension %q has an empty value", name)
		}
		if !matcher.addCondition(dimension.Is(value)) {
			return Matcher{}, fmt.Errorf("scope dimension %q repeats the dimension of another entry", name)
		}
	}
	return matcher, nil
}

// addCondition keeps conditions sorted by dimension for value equality. It returns false for a
// duplicate dimension.
func (m *Matcher) addCondition(condition ScopeValue) bool {
	i, exists := slices.BinarySearchFunc(m.conditions, condition, func(a, b ScopeValue) int {
		return cmp.Compare(a.dimension.name, b.dimension.name)
	})
	if exists {
		return false
	}
	m.conditions = slices.Insert(m.conditions, i, condition)
	return true
}

// String returns the name=value conditions, or "any scope" for the zero Matcher.
func (m Matcher) String() string {
	if len(m.conditions) == 0 {
		return "any scope"
	}
	parts := make([]string, len(m.conditions))
	for i, condition := range m.conditions {
		parts[i] = condition.String()
	}
	return strings.Join(parts, " and ")
}

func (m Matcher) specificity() int {
	return len(m.conditions)
}

func (m Matcher) matches(scope Scope) bool {
	for _, condition := range m.conditions {
		if !slices.Contains(scope, condition) {
			return false
		}
	}
	return true
}

func (m Matcher) subsetOf(other Matcher) bool {
	return m.matches(other.conditions)
}
