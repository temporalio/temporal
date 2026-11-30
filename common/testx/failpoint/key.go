package failpoint

import (
	"fmt"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]string{}
)

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is either on
// or off and carries no value.
type Switch struct {
	name string
}

// NewSwitch returns the key for the named switch. The name must be non-empty and can only be
// declared once; NewSwitch panics on an empty or duplicate name so that zero-value keys are always
// invalid and two failpoints cannot share a name by accident. The description says where the
// failpoint fires and what tests use it for, and is required so that every declared key can be
// reported.
func NewSwitch(name, description string) Switch {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if description == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		//nolint:forbidigo // duplicate key is a programming error
		panic(fmt.Sprintf("failpoint: duplicate key %q", name))
	}
	declaredKeys[name] = description
	return Switch{name: name}
}

// Name returns the failpoint name.
func (k Switch) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewSwitch. It
// is empty for an undeclared key.
func (k Switch) Description() string {
	keysMu.Lock()
	defer keysMu.Unlock()
	return declaredKeys[k.name]
}

func (k Switch) String() string {
	return k.name
}

// Trip reports whether the failpoint registered for the key and scope is on. Among the failpoints
// registered for the key, the one with a matcher that matches the scope applies; one without a
// matcher applies when no other matches. Trip-style call sites use it with failpoints configured
// with On.
//
// A nil Registry has no failpoints.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	fp := registry.lookup(k.name, scope)
	return fp != nil && fp.fire()
}
