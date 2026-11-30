package failpoint

import (
	"fmt"
	"strings"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyInfo struct {
	description string
	noChaos     bool
}

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that chaos rules must not fire by pattern. Use it for a key whose firing
// is not legal behavior of the code in production, such as a synchronization point of a test. A
// rule that names the key exactly, and a failpoint that a test registers, still fire it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is either on
// or off and carries no value.
type Switch struct {
	name string
}

// NewSwitch returns the key for the named switch. The name must be non-empty and can only be
// declared once; NewSwitch panics on an empty or duplicate name so that zero-value keys are always
// invalid and two failpoints cannot share a name by accident. The description says where the
// failpoint fires and what tests use it for, and is required so that every declared key can be
// reported. A key can be fired at random by chaos rules unless it is declared NoChaos.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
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
	info := keyInfo{description: description}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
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
	return declaredKeys[k.name].description
}

func (k Switch) String() string {
	return k.name
}

// Trip reports whether the switch is on for the scope. Among the failpoints registered for the
// key, the one with a matcher that matches the scope applies; one without a matcher applies when
// no other matches. If a failpoint applies, it decides, even when it is off. Otherwise the first
// rule that matches the key and the scope decides, see Registry.SetRules.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	if fp := registry.lookup(k.name, scope); fp != nil {
		return fp.fire()
	}
	return registry.fireRule(k.name, scope)
}
