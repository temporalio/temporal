package failpoint

import (
	"context"
	"fmt"
	"slices"
)

// Wrapper is the key of a call. It declares two fault keys: the before key, named name+".before",
// fires before the call and can skip it, and the after key, named name+".after", fires after the
// call and can replace its result. A rule or a test names the position it wants, and a pattern such
// as "name.*" selects both unless the keys were declared with ExactOnly.
//
// A call passes the scope of its executions. A Wrapper2 derives the scope from typed arguments
// instead, for a call whose scope depends on values that the call site has.
type Wrapper struct {
	name   string
	before FaultKey
	after  FaultKey
}

// NewWrapper declares the before and the after key of a call. The call says what is wrapped, as in
// "a unary gRPC handler", and both keys' descriptions are built from it. It panics for the reasons
// NewFaultKey does. The options apply to both keys.
func NewWrapper(name, call string, opts ...KeyOption) Wrapper {
	before := keyBase{name: name + ".before", description: fmt.Sprintf("Before %s runs.", call)}
	after := keyBase{name: name + ".after", description: fmt.Sprintf("After %s returned.", call)}
	declareWrapper(name, call, before, after, opts)
	return Wrapper{name: name, before: FaultKey{before}, after: FaultKey{after}}
}

// declareWrapper declares the name and the two keys of a wrapper together. The name is declared as well
// to keep it from also naming a key. A wrapper's keys are always fault keys.
func declareWrapper(name, call string, before, after keyBase, opts []KeyOption) {
	keysMu.Lock()
	defer keysMu.Unlock()
	validateKeyLocked(name, call, kindWrapper, nil)
	validateKeyLocked(before.name, before.description, kindFault, map[string]keyKind{name: kindWrapper})
	validateKeyLocked(after.name, after.description, kindFault, map[string]keyKind{name: kindWrapper, before.name: kindFault})

	beforeInfo := newKeyInfo(before.description, kindFault, opts)
	afterInfo := newKeyInfo(after.description, kindFault, opts)
	declaredKeys[name] = keyInfo{description: call, kind: kindWrapper}
	declaredKeys[before.name] = beforeInfo
	declaredKeys[after.name] = afterInfo
}

// Name returns the name that the names of both keys start with.
func (k Wrapper) Name() string {
	return k.name
}

// Before returns the key that fires before the call.
func (k Wrapper) Before() FaultKey {
	return k.before
}

// After returns the key that fires after the call.
func (k Wrapper) After() FaultKey {
	return k.after
}

// Result is the argument that callbacks on an after key get: the request that Wrap received, and
// the response and the error that the call returned.
type Result[T any] struct {
	Request  any
	Response T
	Err      error
}

// Wrap runs call between the before key and the after key. The before key gets request as the
// argument of its callbacks. If it injects an error, Wrap returns that error without running call.
// Then call runs, and the after key gets a Result with what call returned, even when call failed.
// If it injects an error, Wrap returns it in place of the result of call. Both keys use scope.
// The after key uses the failpoints and rules installed when call returns.
// Explicit scope values override ambient values from ctx for the same dimension.
//
// A nil Registry has no failpoints or rules, so Wrap only runs call.
// With FromCtx, Wrap also only runs call. Wrappers need a concrete registry, and failpointlint
// reports FromCtx.
func (k Wrapper) Wrap[T any](
	ctx context.Context,
	registry *Registry,
	request any,
	call func() (T, error),
	scope ...ScopeValue,
) (T, error) {
	if registry == nil || registry.ctxSource {
		return call()
	}
	return k.wrap(ctx, registry, request, call, scope)
}

func (k Wrapper) wrap[T any](
	ctx context.Context,
	registry *Registry,
	request any,
	call func() (T, error),
	scope Scope,
) (T, error) {
	scope = scopeWithContext(ctx, scope)
	var zero T
	if fault := k.before.failWithScope(ctx, registry, request, scope); fault != nil {
		return zero, fault
	}
	response, err := call()
	if !k.after.HasCandidates(registry) {
		return response, err
	}
	result := Result[T]{Request: request, Response: response, Err: err}
	if fault := k.after.failWithScope(ctx, registry, result, scope); fault != nil {
		return zero, fault
	}
	return response, err
}

// Do is Wrap for a call that returns only an error. The after key uses the failpoints and rules
// installed when call returns. A nil Registry has no failpoints or rules, so Do only runs call.
// The same applies to FromCtx. Wrappers need a concrete registry, and failpointlint reports FromCtx.
func (k Wrapper) Do(ctx context.Context, registry *Registry, request any, call func() error, scope ...ScopeValue) error {
	if registry == nil || registry.ctxSource {
		return call()
	}
	return k.do(ctx, registry, request, call, scope)
}

func (k Wrapper) do(ctx context.Context, registry *Registry, request any, call func() error, scope []ScopeValue) error {
	scope = scopeWithContext(ctx, scope)
	if fault := k.before.failWithScope(ctx, registry, request, scope); fault != nil {
		return fault
	}
	err := call()
	if !k.after.HasCandidates(registry) {
		return err
	}
	if fault := k.after.failWithScope(ctx, registry, Result[struct{}]{Request: request, Err: err}, scope); fault != nil {
		return fault
	}
	return err
}

// Args2 is the request of a Wrapper2: the arguments of the call. Callbacks on the before key get it,
// and callbacks on the after key get it as the Request of their Result.
type Args2[A, B any] struct {
	First  A
	Second B
}

// Wrapper2 is a Wrapper for a call with two arguments that determine the scope. Each position has
// its own scope function, so the compiler checks the arguments of every call. The after key uses
// the failpoints and rules installed when the call returns.
type Wrapper2[A, B any] struct {
	Wrapper
	scopeA func(A) []ScopeValue
	scopeB func(B) []ScopeValue
}

// NewWrapper2 declares the keys of a call, as NewWrapper does. scopeA and scopeB give the scope
// values of the first and the second argument. They run only with a concrete registry.
func NewWrapper2[A, B any](name, call string, scopeA func(A) []ScopeValue, scopeB func(B) []ScopeValue, opts ...KeyOption) Wrapper2[A, B] {
	return Wrapper2[A, B]{Wrapper: NewWrapper(name, call, opts...), scopeA: scopeA, scopeB: scopeB}
}

func (k Wrapper2[A, B]) scope(first A, second B) []ScopeValue {
	return slices.Concat(k.scopeA(first), k.scopeB(second))
}

// Wrap is Wrapper.Wrap with an Args2 of its arguments as the request and the scope that the scope
// functions give for them. With FromCtx, Wrap only runs call. Wrappers need a concrete registry,
// and failpointlint reports FromCtx.
func (k Wrapper2[A, B]) Wrap[T any](
	ctx context.Context,
	registry *Registry,
	first A,
	second B,
	call func() (T, error),
) (T, error) {
	if registry == nil || registry.ctxSource {
		return call()
	}
	return k.wrap(ctx, registry, Args2[A, B]{First: first, Second: second}, call, k.scope(first, second))
}

// Do is Wrapper.Do with an Args2 of its arguments as the request and the scope that the scope
// functions give for them. With FromCtx, Do only runs call. Wrappers need a concrete registry,
// and failpointlint reports FromCtx.
func (k Wrapper2[A, B]) Do(
	ctx context.Context,
	registry *Registry,
	first A,
	second B,
	call func() error,
) error {
	if registry == nil || registry.ctxSource {
		return call()
	}
	return k.do(ctx, registry, Args2[A, B]{First: first, Second: second}, call, k.scope(first, second))
}
