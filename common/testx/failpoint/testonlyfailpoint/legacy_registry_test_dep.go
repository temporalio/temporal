//go:build test_dep

package testonlyfailpoint

import (
	"strings"
	"sync"
)

type legacyBinding[S any] struct {
	name    string
	scope   func(S) Scope
	matcher func(S) Matcher
}

var (
	legacyMu       sync.Mutex
	legacyBindings = make(map[keyID]any)
	legacyValues   = make(map[string]any)
)

// BindLegacyKey connects a scoped legacy key to a guarded value key with the given name.
// The two declarations may initialize in either order.
func BindLegacyKey[T any, S ~string](key Key[T, S], name string, dimension Dimension) {
	bindLegacyKey(key, legacyBinding[S]{
		name:    name,
		scope:   func(scope S) Scope { return Scope{dimension.Is(scope)} },
		matcher: func(scope S) Matcher { return dimension.Matches(scope) },
	})
}

// BindLegacyGlobalKey connects a global legacy key to a guarded value key with the given name.
func BindLegacyGlobalKey[T any](key Key[T, globalScope], name string) {
	bindLegacyKey(key, legacyBinding[globalScope]{
		name:    name,
		scope:   func(globalScope) Scope { return nil },
		matcher: func(globalScope) Matcher { return AnyScope },
	})
}

func bindLegacyKey[T any, S any](key Key[T, S], binding legacyBinding[S]) {
	legacyMu.Lock()
	defer legacyMu.Unlock()
	legacyBindings[key.id] = binding
}

func rememberLegacyValueKey[T any](name string, key ValueKey[T]) {
	if !strings.HasPrefix(name, "testhooks.") {
		return
	}
	legacyMu.Lock()
	defer legacyMu.Unlock()
	legacyValues[name] = key
}

func legacyValueKey[T any, S any](key Key[T, S]) (ValueKey[T], legacyBinding[S], bool) {
	legacyMu.Lock()
	defer legacyMu.Unlock()
	binding, ok := legacyBindings[key.id].(legacyBinding[S])
	if !ok {
		return ValueKey[T]{}, binding, false
	}
	declared, ok := legacyValues[binding.name]
	if !ok {
		return ValueKey[T]{}, binding, false
	}
	native, ok := declared.(ValueKey[T])
	if !ok {
		//nolint:forbidigo // A mismatched key type is a test configuration error.
		panic("testonlyfailpoint: incompatible legacy value key " + binding.name)
	}
	return native, binding, true
}

func registerValue[T any](registry *Registry, key ValueKey[T], value T, matcher Matcher) func() {
	fp := New(key)
	fp.Return(value)
	return registry.Set(fp, matcher)
}
