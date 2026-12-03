package failpoint

import (
	"fmt"
	"reflect"
	"slices"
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
	// valueType is the type of the value of a Key[T], nil for a Switch.
	valueType reflect.Type
}

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that rules never fire. Use it for a key whose firing is not legal
// behavior of the production code, such as a test's synchronization point. A pattern skips the key
// and a rule that names it is an error; a failpoint that a test registers still fires it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// KeyClass says whether rules can fire a key by pattern. Only a switch can be fired by a
// rule at all, see KeyInfo.ValueType.
type KeyClass int

const (
	// KeyClassChaos is the class of a key that a pattern can fire.
	KeyClassChaos KeyClass = iota
	// KeyClassNoChaos is the class of a key declared with NoChaos.
	KeyClassNoChaos
)

func (c KeyClass) String() string {
	if c == KeyClassNoChaos {
		return "NoChaos"
	}
	return "Chaos"
}

// KeyInfo describes a declared key.
type KeyInfo struct {
	Name        string
	Description string
	Class       KeyClass
	// ValueType is the type of the value of a Key[T], and nil for a Switch.
	ValueType reflect.Type
	// Switch is the key itself if it is a switch, for a harness that executes every declared
	// switch. It is the zero Switch for a value key.
	Switch Switch
}

func (k keyInfo) info(name string) KeyInfo {
	class := KeyClassChaos
	if k.noChaos {
		class = KeyClassNoChaos
	}
	info := KeyInfo{Name: name, Description: k.description, Class: class, ValueType: k.valueType}
	if k.valueType == nil {
		info.Switch = Switch{key: Key[bool]{name: name}}
	}
	return info
}

// Keys returns the keys that were declared so far, sorted by name.
func Keys() []KeyInfo {
	keysMu.Lock()
	defer keysMu.Unlock()
	keys := make([]KeyInfo, 0, len(declaredKeys))
	for name, info := range declaredKeys {
		keys = append(keys, info.info(name))
	}
	slices.SortFunc(keys, func(a, b KeyInfo) int { return strings.Compare(a.Name, b.Name) })
	return keys
}

// KeyOf is a key whose failpoints have type F: a Switch for a *SwitchFailpoint and a Key[T] for a
// *Failpoint[T]. It lets the registry and the test helpers take either kind and give back
// the failpoint of the right type.
type KeyOf[F any] interface {
	AnyKey
	// NewFailpoint returns a failpoint for the key, which is off.
	NewFailpoint() F
}

// AnyKey is a key of either kind.
type AnyKey interface {
	// Name returns the name of the key.
	Name() string
	anyKey()
}

// declare records the key name, and panics for a name that is not valid. The description says
// where the failpoint fires and what tests use it for, and is required so that every declared key
// can be reported.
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

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is a boolean
// key that is either on or off and carries no other value. Unlike Key[T] it has Trip, and its
// failpoint has On instead of Return.
type Switch struct {
	key Key[bool]
}

// NewSwitch returns the key for the named switch. The name must be non-empty and can only be
// declared once; NewSwitch panics on an empty or duplicate name so that zero-value keys are always
// invalid and two failpoints cannot share a name by accident. The description says where the
// failpoint fires and what tests use it for, and is required so that every declared key can be
// reported. Rules can fire a key at random unless it is declared NoChaos.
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

// Trip reports whether the switch is on for the scope, that is, whether the code takes its
// alternate branch. Among the failpoints registered for the key, the one whose matcher matches the
// scope applies; one without a matcher applies when no other matches. A failpoint that applies
// decides, even when it is off. Otherwise the first rule that matches the key and the scope
// decides; see Registry.SetRules. Only On makes Trip true: a failpoint that calls, pauses or blocks
// runs and then reports false. The scope can be nil.
//
// A nil Registry has no failpoints and no rules. A registry records that the key was executed, see
// Registry.NeverExecuted.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	registry.markExecuted(k.key.name)
	fp, ruleFired := registry.resolve(k.key.name, scope, true)
	if fp == nil {
		return ruleFired
	}
	typed, ok := fp.(*Failpoint[bool])
	if !ok {
		return false
	}
	on, _ := typed.execute(registry, scope, nil)
	return on
}

// Key is the key of a failpoint that gives a call site a value, such as an error to return. T is
// the type of the value. Rules fire only switches, so a value key is only fired by the failpoint
// of a test.
type Key[T any] struct {
	name string
}

// NewKey returns the key for the named value key, as NewSwitch does for a switch: the name must be
// non-empty, unique and without "*", and the description is required. Use Key[error] for a
// failpoint that fails the code at the call site.
func NewKey[T any](name, desc string, opts ...KeyOption) Key[T] {
	declare(name, desc, reflect.TypeFor[T](), opts)
	return Key[T]{name: name}
}

// Name returns the failpoint name.
func (k Key[T]) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewKey. It is
// empty for an undeclared key.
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

// Execute returns the value that the failpoint for the scope sets, and true. It returns the zero
// value and false if no failpoint applies, the failpoint is off, or its action does not set a
// value: Pause and Block hold the execution first. Failpoints are chosen as Switch.Trip chooses
// them, but no rules apply.
//
// A nil Registry has no failpoints. A registry records that the key was executed, see
// Registry.NeverExecuted.
func (k Key[T]) Execute(registry *Registry, scope ...ScopeValue) (value T, ok bool) {
	return k.ExecuteWith(registry, nil, scope...)
}

// ExecuteWith is Execute for a call site that hands the failpoint an argument, such as the request
// that it is about to run. A callback set with CallWith gets arg if it has the callback's type.
func (k Key[T]) ExecuteWith(registry *Registry, arg any, scope ...ScopeValue) (value T, ok bool) {
	if registry == nil {
		return value, false
	}
	registry.markExecuted(k.name)
	fp, _ := registry.resolve(k.name, scope, false)
	if fp == nil {
		return value, false
	}
	typed, isTyped := fp.(*Failpoint[T])
	if !isTyped {
		return value, false
	}
	return typed.execute(registry, scope, arg)
}
