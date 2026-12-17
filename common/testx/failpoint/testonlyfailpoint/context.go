package testonlyfailpoint

import (
	"context"
	"slices"
)

type registryContextKey struct{}

// WithRegistry appends a registry to the context when enabled. A nil registry is ignored.
func WithRegistry(ctx context.Context, registry *Registry) context.Context {
	if !Enabled || registry == nil {
		return ctx
	}
	return context.WithValue(ctx, registryContextKey{}, append(Registries(ctx), registry))
}

// Registries returns a copy of the registries attached to ctx, in attachment order.
func Registries(ctx context.Context) []*Registry {
	if !Enabled {
		return nil
	}
	registries, ok := ctx.Value(registryContextKey{}).([]*Registry)
	if !ok {
		return nil
	}
	return slices.Clone(registries)
}

// FailCtx returns the error from the first registry that injects an outcome.
// If a hold is canceled, it returns the context error.
func (k FaultKey) FailCtx(ctx context.Context, scope ...ScopeValue) error {
	if !Enabled {
		return nil
	}
	err, _ := k.ExecuteCtx(ctx, scope...)
	return err
}

// ExecuteCtx uses the first registry on ctx that injects an outcome.
// If a hold is canceled, it returns the context error and false.
//
//nolint:revive // The injected outcome comes first, as in the core API.
func (k FaultKey) ExecuteCtx(ctx context.Context, scope ...ScopeValue) (err error, injected bool) {
	if !Enabled {
		return nil, false
	}
	for _, registry := range Registries(ctx) {
		if !registry.Configured() {
			continue
		}
		if err, injected := k.Execute(ctx, registry, scope...); err != nil || injected {
			return err, injected
		}
	}
	return nil, false
}

// ExecuteCtx uses the first registry on ctx that injects a value.
func (k ValueKey[T]) ExecuteCtx(ctx context.Context, scope ...ScopeValue) (value T, injected bool) {
	if !Enabled {
		return value, false
	}
	for _, registry := range Registries(ctx) {
		if !registry.Configured() {
			continue
		}
		if value, injected := k.Execute(ctx, registry, scope...); injected {
			return value, injected
		}
	}
	return value, false
}

// TripCtx reports whether any registry on ctx trips the switch for the scope.
// It takes scope explicitly and uses ctx to look up registries.
func (k Switch) TripCtx(ctx context.Context, scope ...ScopeValue) bool {
	if !Enabled {
		return false
	}
	for _, registry := range Registries(ctx) {
		if !registry.Configured() {
			continue
		}
		if k.Trip(registry, scope...) {
			return true
		}
	}
	return false
}
