package failpoint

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

// Is returns the value that a call site reports for the dimension.
func (d Dimension) Is(value string) ScopeValue {
	return ScopeValue{dimension: d, value: value}
}

// Matches returns a Matcher for executions that report value for the dimension.
func (d Dimension) Matches(value string) Matcher {
	return Matcher{dimension: d, value: value}
}

// ScopeValue is a value of one dimension.
type ScopeValue struct {
	dimension Dimension
	value     string
}

// Scope is what a call site knows about an execution.
type Scope = []ScopeValue

// Matcher selects the executions that a failpoint applies to. The zero Matcher selects every
// execution.
type Matcher struct {
	dimension Dimension
	value     string
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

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
