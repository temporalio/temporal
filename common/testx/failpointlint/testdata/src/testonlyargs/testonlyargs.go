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

const constScope scope = "constant"

func plain(ctx context.Context, r *hooks.Registry, s scope, i impl, embedded struct{ impl }) {
	hooks.Call(ctx, callKey, r, tenant.Is(s))
	hooks.Call(ctx, callKey, r, tenant.Is(constScope))
	hooks.Call(ctx, callKey, r, tenant.Is("literal"))
	hooks.Call(ctx, callKey, r, tenant.Is(scope(i.id)))
	hooks.Call(ctx, callKey, r, tenant.Is(scope(embedded.id)))
	hooks.Call(ctx, callKey, r)
}

func work(ctx context.Context, r *hooks.Registry, i *impl, t task) {
	hooks.Call(ctx, callKey, r, tenant.Is(scope(i.Lookup("a"))))        // want `argument of Call runs even without the test_dep build tag`
	hooks.Call(ctx, callKey, r, tenant.Is(scope(t.NamespaceID())))      // want `argument of Call runs even without the test_dep build tag`
	hooks.Call(ctx, callKey, r, tenant.Is(scope(fmt.Sprint(1))))        // want `argument of Call runs even without the test_dep build tag`
	hooks.Call(ctx, callKey, r, tenant.Is(scope(strings.ToUpper("a")))) // want `argument of Call runs even without the test_dep build tag`
	hooks.Call(ctx, callKey, r, tenant.Is(scope(i.sub.Lookup("a"))))    // want `argument of Call runs even without the test_dep build tag`
	hooks.Call(ctx, callKey, r, tenant.Is(scope(i.RefreshID())))        // want `argument of Call runs even without the test_dep build tag`
}

func guarded(ctx context.Context, r *hooks.Registry, i *impl, t task) {
	if hooks.Enabled {
		hooks.Call(ctx, callKey, r, tenant.Is(scope(t.NamespaceID())))
	}
	if i != nil && hooks.Enabled {
		hooks.Call(ctx, callKey, r, tenant.Is(scope(i.Lookup("a"))))
	}
}

func notGuarded(ctx context.Context, r *hooks.Registry, i *impl, t task) {
	if t != nil {
		hooks.Call(ctx, callKey, r, tenant.Is(scope(t.NamespaceID()))) // want `argument of Call runs even without the test_dep build tag`
	}
	if !hooks.Enabled {
		hooks.Call(ctx, callKey, r, tenant.Is(scope(i.Lookup("a")))) // want `argument of Call runs even without the test_dep build tag`
	}
}

var (
	faultKey  = hooks.NewFaultKey("testonlyargs.fault", "Inject a fault.")
	valueKey  = hooks.NewValueKey[int]("testonlyargs.value", "Inject a value.")
	callKey   = hooks.NewValueKey[func()]("testonlyargs.call", "Inject a callback.")
	switchKey = hooks.NewSwitch("testonlyargs.switch", "Enable a branch.")
	tenant    = hooks.NewDimension("tenant")
)

func selectKey() hooks.FaultKey { return faultKey }

func keyWork(ctx context.Context, r *hooks.Registry, i impl) {
	faultKey.Fail(ctx, hooks.FromCtx, tenant.Is(i.id))
	selectKey().Fail(ctx, r)                           // want `receiver of Fail runs even without the test_dep build tag`
	faultKey.Fail(ctx, r, tenant.Is(i.RefreshID()))    // want `argument of Fail runs even without the test_dep build tag`
	faultKey.FailWith(ctx, r, i.Lookup("a"))           // want `argument of FailWith runs even without the test_dep build tag`
	faultKey.Execute(ctx, r, tenant.Is(i.Lookup("a"))) // want `argument of Execute runs even without the test_dep build tag`
	faultKey.ExecuteWith(ctx, r, i.Lookup("a"))        // want `argument of ExecuteWith runs even without the test_dep build tag`
	valueKey.Execute(ctx, r, tenant.Is(i.Lookup("a"))) // want `argument of Execute runs even without the test_dep build tag`
	switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a")))   // want `argument of Trip runs even without the test_dep build tag`
}

func unsafeExpressions(
	ctx context.Context, r *hooks.Registry, p *string, i impl, items []string,
	k *hooks.FaultKey, dim *hooks.Dimension, embedded struct{ *impl },
) {
	faultKey.Fail(ctx, r, tenant.Is(*p))           // want `argument of Fail runs even without the test_dep build tag`
	faultKey.Fail(ctx, r, tenant.Is(i.sub.id))     // want `argument of Fail runs even without the test_dep build tag`
	faultKey.Fail(ctx, r, tenant.Is(embedded.id))  // want `argument of Fail runs even without the test_dep build tag`
	faultKey.Fail(ctx, r, tenant.Is(items[0]))     // want `argument of Fail runs even without the test_dep build tag`
	faultKey.FailWith(ctx, r, items[:1])           // want `argument of FailWith runs even without the test_dep build tag`
	faultKey.FailWith(ctx, r, [1]string(items))    // want `argument of FailWith runs even without the test_dep build tag`
	faultKey.FailWith(ctx, r, (*[1]string)(items)) // want `argument of FailWith runs even without the test_dep build tag`
	faultKey.Fail(ctx, r, dim.Is(i.id))            // want `argument of Fail runs even without the test_dep build tag`
	k.Fail(ctx, r)                                 // want `receiver of Fail runs even without the test_dep build tag`
	(*hooks.FaultKey).Fail(k, ctx, r)              // want `argument of Fail runs even without the test_dep build tag`

	if hooks.Enabled {
		faultKey.Fail(ctx, r, tenant.Is(*p))
		faultKey.Fail(ctx, r, tenant.Is(i.sub.id))
		faultKey.Fail(ctx, r, tenant.Is(embedded.id))
		faultKey.Fail(ctx, r, tenant.Is(items[0]))
		faultKey.FailWith(ctx, r, items[:1])
		faultKey.FailWith(ctx, r, [1]string(items))
		faultKey.FailWith(ctx, r, (*[1]string)(items))
		faultKey.Fail(ctx, r, dim.Is(i.id))
		k.Fail(ctx, r)
		(*hooks.FaultKey).Fail(k, ctx, r)
	}
}

func plainConversions[S ~string, A ~[0]string | ~*[0]string](ctx context.Context, r *hooks.Registry, s S, items []string) {
	faultKey.Fail(ctx, r, tenant.Is(string(s)))
	faultKey.FailWith(ctx, r, any(items))
	faultKey.FailWith(ctx, r, A(items))
}

func checkedConversions[S ~[]string, A ~[1]string | ~*[2]string](ctx context.Context, r *hooks.Registry, items S) {
	faultKey.FailWith(ctx, r, A(items)) // want `argument of FailWith runs even without the test_dep build tag`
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
	return switchKey.Trip(ctx, r, tenant.Is(i.Lookup("a"))) && hooks.Enabled // want `argument of Trip runs even without the test_dep build tag`
}
