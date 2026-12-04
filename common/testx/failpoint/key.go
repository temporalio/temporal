package failpoint

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyInfo struct {
	description string
	noChaos     bool
	// valueType is the type of the value of a Key[T], nil for a Switch.
	valueType reflect.Type
}

var (
	errorType    = reflect.TypeFor[error]()
	durationType = reflect.TypeFor[time.Duration]()
)

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that rules never fire. Use it for a key whose firing is not legal
// behavior of the production code, such as a test's synchronization point. A pattern skips the key
// and a rule that names it is an error; a failpoint that a test registers still fires it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// KeyOf associates a key with its failpoint type.
type KeyOf[F any] interface {
	AnyKey
	// NewFailpoint returns a failpoint for the key, which is off.
	NewFailpoint() F
}

// AnyKey is a key of either kind.
type AnyKey interface {
	Name() string
	anyKey()
}

// A description is required so every declaration can be reported.
func declare(name, desc string, valueType reflect.Type, opts []KeyOption) {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
	}
	if desc == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		//nolint:forbidigo // duplicate key is a programming error
		panic(fmt.Sprintf("failpoint: duplicate key %q", name))
	}
	info := keyInfo{description: desc, valueType: valueType}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
}

func declaredDescription(name string) string {
	keysMu.Lock()
	defer keysMu.Unlock()
	return declaredKeys[name].description
}

// Switch is a failpoint key for taking an alternate branch.
type Switch struct {
	key Key[bool]
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, nil, opts)
	return Switch{key: Key[bool]{name: name}}
}

// Name returns the failpoint name.
func (k Switch) Name() string {
	return k.key.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewSwitch. It
// is empty for an undeclared key.
func (k Switch) Description() string {
	return k.key.Description()
}

func (k Switch) String() string {
	return k.key.name
}

func (k Switch) anyKey() {}

// NewFailpoint returns a failpoint for the switch, which is off.
func (k Switch) NewFailpoint() *SwitchFailpoint {
	return &SwitchFailpoint{engine: k.key.NewFailpoint()}
}

// Trip reports whether the switch takes its alternate branch. A matching registration overrides rules,
// even if disabled. Only On trips a registered switch. Otherwise the first matching rule decides.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	fp, result := registry.resolve(k.key.name, scope, true)
	if fp == nil {
		return result.fired
	}
	typed, ok := fp.(*Failpoint[bool])
	if !ok {
		return false
	}
	on, _ := typed.execute(registry, scope)
	return on
}

// Key identifies a failpoint that supplies a value of type T. Rules can fire Key[error] and
// Key[time.Duration].
type Key[T any] struct {
	name string
	// rules is true for declared error and duration keys. It is set once, so no execution needs
	// reflection.
	rules bool
}

// NewKey declares a value key with the same name and description requirements as NewSwitch.
func NewKey[T any](name, desc string, opts ...KeyOption) Key[T] {
	valueType := reflect.TypeFor[T]()
	declare(name, desc, valueType, opts)
	return Key[T]{name: name, rules: valueType == errorType || valueType == durationType}
}

// Name returns the failpoint name.
func (k Key[T]) Name() string {
	return k.name
}

// Description returns the declared description or an empty string for an undeclared key.
func (k Key[T]) Description() string {
	return declaredDescription(k.name)
}

func (k Key[T]) String() string {
	return k.name
}

func (k Key[T]) anyKey() {}

// NewFailpoint returns a failpoint for the key, which is off.
func (k Key[T]) NewFailpoint() *Failpoint[T] {
	return &Failpoint[T]{name: k.name}
}

// Execute selects a registration as Trip does and returns a supplied value and true. Without a
// registration, an error or duration key may return a rule's value. Otherwise it returns the zero
// value and false after any Block or Pause.
//
// A nil Registry has no failpoints.
func (k Key[T]) Execute(registry *Registry, scope ...ScopeValue) (value T, ok bool) {
	if registry == nil {
		return value, false
	}
	fp, result := registry.resolve(k.name, scope, k.rules)
	if fp == nil {
		if !result.fired {
			return value, false
		}
		if result.err != nil {
			value, ok = any(result.err).(T)
		} else {
			value, ok = any(result.delay).(T)
		}
		return value, ok
	}
	typed, isTyped := fp.(*Failpoint[T])
	if !isTyped {
		return value, false
	}
	return typed.execute(registry, scope)
}
