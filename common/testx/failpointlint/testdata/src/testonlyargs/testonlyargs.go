package testonlyargs

import (
	"context"
	"fmt"
	"strings"

	hooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

type scope string

type task interface{ NamespaceID() string }

type impl struct {
	id  string
	sub *impl
}

func (i *impl) RefreshID() string {
	i.id = strings.ToUpper(i.id)
	return i.id
}

func (i *impl) Lookup(key string) string { return key }

var (
	key  hooks.Key[int, scope]
	fkey hooks.Key[func(), scope]
)

const constScope scope = "constant"

func plain(h *hooks.Registry, s scope, i *impl) {
	hooks.Get(h, key, s)
	hooks.Get(h, key, constScope)
	hooks.Get(h, key, "literal")
	hooks.Get(h, key, scope(i.id))
	hooks.Get(h, key, scope(i.sub.id))
	hooks.Call(h, fkey, s)
}

func work(h *hooks.Registry, i *impl, t task) {
	hooks.Get(h, key, scope(i.Lookup("a")))          // want `argument of Get runs even when test hooks are off`
	hooks.Get(h, key, scope(t.NamespaceID()))        // want `argument of Get runs even when test hooks are off`
	hooks.Get(h, key, scope(fmt.Sprint(1)))          // want `argument of Get runs even when test hooks are off`
	hooks.Call(h, fkey, scope(strings.ToUpper("a"))) // want `argument of Call runs even when test hooks are off`
	hooks.Get(h, key, scope(i.sub.Lookup("a")))      // want `argument of Get runs even when test hooks are off`
	hooks.Get(h, key, scope(i.RefreshID()))          // want `argument of Get runs even when test hooks are off`
}

func guarded(h *hooks.Registry, i *impl, t task) {
	if hooks.Enabled {
		hooks.Get(h, key, scope(t.NamespaceID()))
	}
	if i != nil && hooks.Enabled {
		hooks.Call(h, fkey, scope(i.Lookup("a")))
	}
}

func notGuarded(h *hooks.Registry, i *impl, t task) {
	if t != nil {
		hooks.Get(h, key, scope(t.NamespaceID())) // want `argument of Get runs even when test hooks are off`
	}
	if !hooks.Enabled {
		hooks.Get(h, key, scope(i.Lookup("a"))) // want `argument of Get runs even when test hooks are off`
	}
}

var (
	faultKey  = hooks.NewFaultKey("testonlyargs.fault", "Inject a fault.")
	valueKey  = hooks.NewValueKey[int]("testonlyargs.value", "Inject a value.")
	switchKey = hooks.NewSwitch("testonlyargs.switch", "Enable a branch.")
	tenant    = hooks.NewDimension("tenant")
)

func selectKey() hooks.FaultKey { return faultKey }

func keyWork(ctx context.Context, r *hooks.Registry, i *impl) {
	faultKey.Fail(ctx, hooks.FromCtx, tenant.Is(i.id))
	selectKey().Fail(ctx, r)                           // want `receiver of Fail runs even when test hooks are off`
	faultKey.Fail(ctx, r, tenant.Is(i.RefreshID()))    // want `argument of Fail runs even when test hooks are off`
	faultKey.FailWith(ctx, r, i.Lookup("a"))           // want `argument of FailWith runs even when test hooks are off`
	faultKey.Execute(ctx, r, tenant.Is(i.Lookup("a"))) // want `argument of Execute runs even when test hooks are off`
	faultKey.ExecuteWith(ctx, r, i.Lookup("a"))        // want `argument of ExecuteWith runs even when test hooks are off`
	valueKey.Execute(ctx, r, tenant.Is(i.Lookup("a"))) // want `argument of Execute runs even when test hooks are off`
	switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a")))   // want `argument of Trip runs even when test hooks are off`
}

func guardedKeys(ctx context.Context, r *hooks.Registry, i *impl) {
	if hooks.Enabled {
		selectKey().Fail(ctx, r, tenant.Is(i.Lookup("a")))
		faultKey.FailWith(ctx, r, i.Lookup("a"))
		faultKey.Execute(ctx, r, tenant.Is(i.Lookup("a")))
		faultKey.ExecuteWith(ctx, r, i.Lookup("a"))
		valueKey.Execute(ctx, r, tenant.Is(i.Lookup("a")))
		switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a")))
	}
}

func shortCircuitGuard(ctx context.Context, r *hooks.Registry, i *impl) bool {
	return hooks.Enabled && switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a")))
}

func guardOnRight(ctx context.Context, r *hooks.Registry, i *impl) bool {
	return switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a"))) && hooks.Enabled // want `argument of Trip runs even when test hooks are off`
}
