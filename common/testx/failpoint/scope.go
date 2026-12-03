package failpoint

import (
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

// Is returns the value that a call site reports for the dimension. The value can be of any
// string-based type, such as a namespace ID, and is compared as a string.
func (d Dimension) Is[V ~string](value V) ScopeValue {
	return ScopeValue{dimension: d, value: string(value)}
}

// Matches returns a Matcher for executions that report value for the dimension. The value can be
// of any string-based type, and is compared as a string.
func (d Dimension) Matches[V ~string](value V) Matcher {
	return Matcher{dimension: d, value: string(value)}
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

// Dimension returns the dimension that the value belongs to.
func (v ScopeValue) Dimension() Dimension {
	return v.dimension
}

// Value returns the value of the dimension.
func (v ScopeValue) Value() string {
	return v.value
}

// Scope is what a call site knows about an execution.
type Scope = []ScopeValue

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

// Matcher selects the executions that a failpoint applies to. The zero Matcher selects every
// execution.
type Matcher struct {
	dimension Dimension
	value     string
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

// String returns the dimension and the value as name=value, or "any scope" for the zero Matcher.
func (m Matcher) String() string {
	if m.any() {
		return "any scope"
	}
	return m.dimension.name + "=" + m.value
}

func (m Matcher) any() bool {
	return m.dimension == Dimension{}
}

func (m Matcher) matches(scope Scope) bool {
	if m.any() {
		return true
	}
	for _, v := range scope {
		if v.dimension == m.dimension && v.value == m.value {
			return true
		}
	}
	return false
}

// missingFrom reports whether the matcher is on a dimension that the scope has no value for.
func (m Matcher) missingFrom(scope Scope) bool {
	return !m.any() && !slices.ContainsFunc(scope, func(v ScopeValue) bool { return v.dimension == m.dimension })
}

// Deriver adds the pair of one dimension to a scope that has the pair of another, for two
// dimensions that describe the same thing, such as a namespace by its ID and by its name. Lookup
// gives the value of To for a value of From, and reports false if it has none. Lookup runs on the
// goroutine of the execution, so it must be fast, must not block, and should read from memory.
type Deriver struct {
	From, To Dimension
	Lookup   func(from string) (to string, ok bool)
}

// Derive returns the scope with the pair of To added, if the scope has a pair of From and none of
// To and Lookup knows the value. Otherwise it returns the scope as it is. It may append to scope,
// so the caller passes a copy it can give away.
func (d Deriver) Derive(scope Scope) Scope {
	var from string
	var hasFrom bool
	for _, v := range scope {
		switch v.dimension {
		case d.To:
			return scope
		case d.From:
			from, hasFrom = v.value, true
		default:
		}
	}
	if !hasFrom {
		return scope
	}
	if to, ok := d.Lookup(from); ok {
		scope = append(scope, ScopeValue{dimension: d.To, value: to})
	}
	return scope
}
