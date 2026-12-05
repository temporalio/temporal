package failpoint

import (
	"context"
	"fmt"
	"reflect"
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
	isFault     bool
}

var errorType = reflect.TypeFor[error]()

func (info keyInfo) valueType() reflect.Type {
	if info.isFault {
		return errorType
	}
	return nil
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
type KeyOf[F any] interface {
	AnyKey
	// NewFailpoint returns a failpoint for the key, which is off.
	NewFailpoint() F
}

// AnyKey is a key of any kind.
type AnyKey interface {
	Name() string
	anyKey()
}

// A description is required so every declaration can be reported.
func declare(name, desc string, isFault bool, opts []KeyOption) {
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
	info := keyInfo{description: desc, isFault: isFault}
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

func isDeclared(name string) bool {
	keysMu.Lock()
	defer keysMu.Unlock()
	_, ok := declaredKeys[name]
	return ok
}

// Switch is a failpoint key for taking an alternate branch.
type Switch struct {
	name string
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, false, opts)
	return Switch{name: name}
}

// Name returns the failpoint name.
func (k Switch) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewSwitch. It
// is empty for an undeclared key.
func (k Switch) Description() string {
	return declaredDescription(k.name)
}

func (k Switch) String() string {
	return k.name
}

func (k Switch) anyKey() {}

// NewFailpoint returns a failpoint for the switch, which is off.
func (k Switch) NewFailpoint() *SwitchFailpoint {
	return &SwitchFailpoint{engine: &Failpoint[bool]{name: k.name}}
}

// Trip reports whether the switch takes its alternate branch. A matching registration overrides rules,
// even if disabled. Only On trips a registered switch. Otherwise the first matching rule decides.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	fp, result := registry.resolve(k.name, scope)
	if fp == nil {
		return result.fired
	}
	typed, ok := fp.(*Failpoint[bool])
	if !ok {
		return false
	}
	on, _, _ := typed.execute(context.Background(), nil)
	return on
}

// FaultKey is a failpoint key for injecting an error or delay.
type FaultKey struct {
	name string
}

// NewFaultKey declares a fault key with the same name and description requirements as NewSwitch.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	declare(name, description, true, opts)
	return FaultKey{name: name}
}

// Name returns the failpoint name.
func (k FaultKey) Name() string {
	return k.name
}

// Description returns the declared description.
func (k FaultKey) Description() string {
	return declaredDescription(k.name)
}

func (k FaultKey) String() string {
	return k.name
}

func (k FaultKey) anyKey() {}

// NewFailpoint returns a failpoint for the fault key, which is off.
func (k FaultKey) NewFailpoint() *Failpoint[error] {
	return &Failpoint[error]{name: k.name}
}

// Fail uses a matching registration or the first matching rule. It returns a configured error, or
// nil if no error is configured or a wait completes or is released. If ctx ends during a Block,
// Pause, or rule delay, Fail returns ctx.Err().
// A nil Registry has no failpoints or rules.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	return k.FailWith(ctx, registry, nil, scope...)
}

// FailWith is Fail with an argument for callbacks configured by CallWith.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if registry == nil {
		return nil
	}
	fp, result := registry.resolve(k.name, scope)
	if fp == nil {
		if result.delay > 0 {
			return waitDelay(ctx, result.delay, nil)
		}
		return result.err
	}
	typed, ok := fp.(*Failpoint[error])
	if !ok {
		return nil
	}
	value, _, err := typed.execute(ctx, arg)
	if err != nil {
		return err
	}
	return value
}

// HookKey is the key of a test hook: a value that a test supplies to a call site.
// Code other than testhooks should use Switch or FaultKey.
type HookKey[T any] struct {
	name string
}

// NewHookKey creates a test hook key without declaring it for rules.
func NewHookKey[T any](name string) HookKey[T] {
	return HookKey[T]{name: name}
}

// Name returns the failpoint name.
func (k HookKey[T]) Name() string {
	return k.name
}

func (k HookKey[T]) String() string {
	return k.name
}

func (k HookKey[T]) anyKey() {}

// NewFailpoint returns a failpoint for the key, which is off.
func (k HookKey[T]) NewFailpoint() *Failpoint[T] {
	return &Failpoint[T]{name: k.name}
}

// Execute returns the value that the failpoint for the scope sets, and true. It returns the zero
// value and false if no failpoint applies, the failpoint is off, or a blocked or paused execution
// resumes.
// It uses the same registration lookup as Switch.Trip and ignores rules.
//
// A nil Registry has no failpoints.
func (k HookKey[T]) Execute(registry *Registry, scope ...ScopeValue) (T, bool) {
	return k.ExecuteWith(registry, nil, scope...)
}

// ExecuteWith is Execute with an argument for callbacks configured by CallWith.
func (k HookKey[T]) ExecuteWith(registry *Registry, arg any, scope ...ScopeValue) (value T, ok bool) {
	if registry == nil {
		return value, false
	}
	fp, ok := registry.lookup(k.name, scope).(*Failpoint[T])
	if !ok {
		return value, false
	}
	value, ok, _ = fp.execute(context.Background(), arg)
	return value, ok
}
