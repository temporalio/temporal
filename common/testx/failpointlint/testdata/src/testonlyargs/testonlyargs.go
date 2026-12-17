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

func (i *impl) ID() string               { return i.id }
func (i *impl) Lookup(key string) string { return key }

var (
	key  hooks.Key[int, scope]
	fkey hooks.Key[func(), scope]
)

const constScope scope = "constant"

func plain(h hooks.TestHooks, s scope, i *impl) {
	hooks.Get(h, key, s)
	hooks.Get(h, key, constScope)
	hooks.Get(h, key, "literal")
	hooks.Get(h, key, scope(i.id))
	hooks.Get(h, key, scope(i.sub.id))
	hooks.Get(h, key, scope(i.sub.ID()))
	hooks.Call(h, fkey, s)
}

func work(h hooks.TestHooks, i *impl, t task) {
	hooks.Get(h, key, scope(i.Lookup("a")))          // want `argument of Get runs even when test hooks are off`
	hooks.Get(h, key, scope(t.NamespaceID()))        // want `argument of Get runs even when test hooks are off`
	hooks.Get(h, key, scope(fmt.Sprint(1)))          // want `argument of Get runs even when test hooks are off`
	hooks.Call(h, fkey, scope(strings.ToUpper("a"))) // want `argument of Call runs even when test hooks are off`
	hooks.Get(h, key, scope(i.sub.Lookup("a")))      // want `argument of Get runs even when test hooks are off`
}

func guarded(h hooks.TestHooks, i *impl, t task) {
	if hooks.Enabled {
		hooks.Get(h, key, scope(t.NamespaceID()))
	}
	if i != nil && hooks.Enabled {
		hooks.Call(h, fkey, scope(i.Lookup("a")))
	}
}

func notGuarded(h hooks.TestHooks, i *impl, t task) {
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
)

func keyWork(ctx context.Context, r *hooks.Registry, i *impl) {
	faultKey.Fail(ctx, r, hooks.ScopeValue(i.Lookup("a")))    // want `argument of Fail runs even when test hooks are off`
	faultKey.FailWith(ctx, r, i.Lookup("a"))                  // want `argument of FailWith runs even when test hooks are off`
	faultKey.Execute(ctx, r, hooks.ScopeValue(i.Lookup("a"))) // want `argument of Execute runs even when test hooks are off`
	faultKey.ExecuteWith(ctx, r, i.Lookup("a"))               // want `argument of ExecuteWith runs even when test hooks are off`
	faultKey.FailCtx(ctx, hooks.ScopeValue(i.Lookup("a")))    // want `argument of FailCtx runs even when test hooks are off`
	faultKey.ExecuteCtx(ctx, hooks.ScopeValue(i.Lookup("a"))) // want `argument of ExecuteCtx runs even when test hooks are off`
	valueKey.Execute(ctx, r, hooks.ScopeValue(i.Lookup("a"))) // want `argument of Execute runs even when test hooks are off`
	valueKey.ExecuteCtx(ctx, hooks.ScopeValue(i.Lookup("a"))) // want `argument of ExecuteCtx runs even when test hooks are off`
	switchKey.Trip(r, hooks.ScopeValue(i.Lookup("a")))        // want `argument of Trip runs even when test hooks are off`
	switchKey.TripCtx(ctx, hooks.ScopeValue(i.Lookup("a")))   // want `argument of TripCtx runs even when test hooks are off`
}

func guardedKeys(ctx context.Context, r *hooks.Registry, i *impl) {
	if hooks.Enabled {
		faultKey.Fail(ctx, r, hooks.ScopeValue(i.Lookup("a")))
		faultKey.FailWith(ctx, r, i.Lookup("a"))
		faultKey.Execute(ctx, r, hooks.ScopeValue(i.Lookup("a")))
		faultKey.ExecuteWith(ctx, r, i.Lookup("a"))
		faultKey.FailCtx(ctx, hooks.ScopeValue(i.Lookup("a")))
		faultKey.ExecuteCtx(ctx, hooks.ScopeValue(i.Lookup("a")))
		valueKey.Execute(ctx, r, hooks.ScopeValue(i.Lookup("a")))
		valueKey.ExecuteCtx(ctx, hooks.ScopeValue(i.Lookup("a")))
		switchKey.Trip(r, hooks.ScopeValue(i.Lookup("a")))
		switchKey.TripCtx(ctx, hooks.ScopeValue(i.Lookup("a")))
	}
}
