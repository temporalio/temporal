package failpoint

import "strings"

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

func (m Matcher) specificity() int {
	if m.any() {
		return 0
	}
	return 1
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
