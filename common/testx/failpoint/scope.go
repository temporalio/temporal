package failpoint

import (
	"cmp"
	"fmt"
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
// of any string-based type and is compared as a string. The zero Dimension matches every scope.
func (d Dimension) Matches[V ~string](value V) Matcher {
	if d == (Dimension{}) {
		return Matcher{}
	}
	return Matcher{pairs: [maxMatcherPairs]ScopeValue{d.Is(value)}, pairCount: 1}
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

const maxMatcherPairs = 4

// Matcher selects executions reporting every dimension value in it. The zero Matcher selects all
// executions. Equal selections compare equal as Go values.
type Matcher struct {
	pairs     [maxMatcherPairs]ScopeValue
	pairCount int
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

// And intersects two matchers. It panics if the result exceeds four pairs or repeats a dimension.
func (m Matcher) And(other Matcher) Matcher {
	if !m.hasRoomFor(other.pairCount) {
		//nolint:forbidigo // too many pairs is a programming error
		panic(fmt.Sprintf("failpoint: a matcher has at most %d pairs, got %d", maxMatcherPairs, m.pairCount+other.pairCount))
	}
	for _, pair := range other.pairs[:other.pairCount] {
		if !m.addPair(pair) {
			//nolint:forbidigo // a repeated dimension is a programming error
			panic(fmt.Sprintf("failpoint: a matcher has dimension %q twice", pair.dimension.name))
		}
	}
	return m
}

func (m Matcher) hasRoomFor(pairs int) bool {
	return pairs <= len(m.pairs)-m.pairCount
}

// addPair keeps pairs sorted by dimension for value equality. It returns false for a repeated
// dimension. The caller checks capacity first.
func (m *Matcher) addPair(pair ScopeValue) bool {
	i, exists := slices.BinarySearchFunc(m.pairs[:m.pairCount], pair, func(a, b ScopeValue) int {
		return cmp.Compare(a.dimension.name, b.dimension.name)
	})
	if exists {
		return false
	}
	copy(m.pairs[i+1:m.pairCount+1], m.pairs[i:m.pairCount])
	m.pairs[i] = pair
	m.pairCount++
	return true
}

// String returns the name=value pairs, or "any scope" for the zero Matcher.
func (m Matcher) String() string {
	if m.pairCount == 0 {
		return "any scope"
	}
	parts := make([]string, m.pairCount)
	for i, pair := range m.pairs[:m.pairCount] {
		parts[i] = pair.String()
	}
	return strings.Join(parts, " and ")
}

func (m Matcher) specificity() int {
	return m.pairCount
}

func (m Matcher) matches(scope Scope) bool {
	for _, pair := range m.pairs[:m.pairCount] {
		if !slices.Contains(scope, pair) {
			return false
		}
	}
	return true
}

func (m Matcher) subsetOf(other Matcher) bool {
	return m.matches(other.pairs[:other.pairCount])
}
