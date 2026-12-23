package failpoint

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// declaredErrors holds the errors that rule specs can name, guarded by errorsMu.
var (
	errorsMu       sync.Mutex
	declaredErrors = map[string]error{}
)

// DeclareError makes err nameable by the rules of the data form and returns it unchanged. Declare
// an error at package level, next to the code that owns it, with a name that starts with the owner,
// such as "persistence.timeout". It panics on an invalid name, a name that is already declared,
// and an error that no Rule accepts.
func DeclareError(name string, err error) error {
	if name == "" {
		//nolint:forbidigo // an empty error name is a programming error
		panic("failpoint: empty error name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard is a programming error
		panic(fmt.Sprintf("failpoint: error name %q contains \"*\"", name))
	}
	if !validDeclaredName.MatchString(name) {
		//nolint:forbidigo // an invalid error name is a programming error
		panic(fmt.Sprintf("failpoint: error name %q must be lowercase and dot-separated (%s)", name, declaredNamePattern))
	}
	if problem := errorValueProblem(err); problem != "" {
		//nolint:forbidigo // an error that no rule accepts is a programming error
		panic(fmt.Sprintf("failpoint: error %q %s", name, problem))
	}
	errorsMu.Lock()
	defer errorsMu.Unlock()
	if _, ok := declaredErrors[name]; ok {
		//nolint:forbidigo // a duplicate error is a programming error
		panic(fmt.Sprintf("failpoint: duplicate error %q", name))
	}
	declaredErrors[name] = err
	return err
}

// ErrorName returns the name that err was declared with by DeclareError, or "" if it was not
// declared.
func ErrorName(err error) string {
	if !isComparableValue(reflect.ValueOf(err)) {
		return ""
	}
	errorsMu.Lock()
	defer errorsMu.Unlock()
	for name, declared := range declaredErrors {
		if declared == err {
			return name
		}
	}
	return ""
}

// ResolveError returns the error declared with name, or an error that lists the declared names.
func ResolveError(name string) (declared, lookupErr error) {
	errorsMu.Lock()
	defer errorsMu.Unlock()
	if err, ok := declaredErrors[name]; ok {
		return err, nil
	}
	return nil, fmt.Errorf("unknown error %q; known errors: %s", name, strings.Join(slices.Sorted(maps.Keys(declaredErrors)), ", "))
}
