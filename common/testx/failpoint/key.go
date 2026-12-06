package failpoint

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyKind uint8

const (
	kindUnknown keyKind = iota
	kindSwitch
	kindFault
)

type keyInfo struct {
	description string
	kind        keyKind
	noChaos     bool
}

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that rules never fire. Use it for a key whose firing is not legal
// behavior of the production code, such as a test's synchronization point. A pattern skips the key
// and a rule that names it is an error; a failpoint that a test registers still fires it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// KeyOf associates a key with its failpoint type.
type KeyOf[F Handle] interface {
	anyKey
	newFailpoint() F
}

type anyKey interface {
	Name() string
	registryKey() registryKey
}

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is either on
// or off and carries no value.
type Switch struct {
	name string
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, kindSwitch, opts)
	return Switch{name: name}
}

func declare(name, description string, kind keyKind, opts []KeyOption) {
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
	info := keyInfo{description: description, kind: kind}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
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

func (k Switch) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindSwitch}
}

func (k Switch) newFailpoint() *SwitchFailpoint {
	return &SwitchFailpoint{fp: &Failpoint[bool]{key: k.registryKey()}}
}

// Trip reports whether the switch is on for the scope. Among the failpoints registered for the key,
// the one whose matcher matches the scope applies; one without a matcher applies when no other
// matches. A failpoint that applies decides, even when it is off. Otherwise the first rule that
// matches the key and the scope decides; see Registry.SetRules.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	if fp := lookupRegistered[bool](registry, k.registryKey(), scope); fp != nil {
		on, _ := fp.execute(context.Background(), nil)
		return on
	}
	return registry.fireRule(k.name, scope)
}

// FaultKey is the key of a failpoint that can inject an error or hold an execution.
type FaultKey struct {
	name        string
	description string
}

// NewFaultKey declares a fault key with the same name and description requirements as NewSwitch.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	declare(name, description, kindFault, opts)
	return FaultKey{name: name, description: description}
}

// Name returns the failpoint name.
func (k FaultKey) Name() string {
	return k.name
}

// Description returns the declared description.
func (k FaultKey) Description() string {
	return k.description
}

func (k FaultKey) String() string {
	return k.name
}

func (k FaultKey) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindFault}
}

func (k FaultKey) newFailpoint() *Failpoint[error] {
	return &Failpoint[error]{key: k.registryKey()}
}

// Fail returns the configured error, or nil if no error is injected. A block or pause
// interrupted by ctx returns ctx.Err(). A nil Registry has no failpoints.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	return k.FailWith(ctx, registry, nil, scope...)
}

// FailWith is Fail with an argument for callbacks configured by CallWith.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if registry == nil {
		return nil
	}
	if fp := lookupRegistered[error](registry, k.registryKey(), scope); fp != nil {
		value, err := fp.execute(ctx, arg)
		if err != nil {
			return err
		}
		return value
	}
	return nil
}

func lookupRegistered[T any](registry *Registry, key registryKey, scope Scope) *Failpoint[T] {
	if fp, ok := registry.lookup(key, scope).(*Failpoint[T]); ok {
		return fp
	}
	return nil
}
