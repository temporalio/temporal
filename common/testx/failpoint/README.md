# failpoint

A failpoint lets a test take another branch or inject an error at a named point. Call sites
look up failpoints in a `*failpoint.Registry`. A nil registry has no failpoints or rules.

## Keys

| Key | Call | Result |
| --- | --- | --- |
| `NewSwitch(name, description)` | `Trip(registry, scope...)` | True when the switch takes its alternate branch |
| `NewFaultKey(name, description)` | `Fail(ctx, registry, scope...)` or `FailWith(ctx, registry, arg, scope...)` | The injected error or `nil` |

```go
var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")
```

`NewSwitch` requires a unique, nonempty name without wildcards and a nonempty description.
Declare a switch next to the code that checks it. The description documents where the switch
fires and why tests use it.

`NewFaultKey` has the same name and description requirements. Declare it next to the call that
can return the injected error.

Rules can fire declared switches at random unless they are declared `failpoint.NoChaos`, which
no rule can fire. Declare a key `NoChaos` if firing it is not legal behavior of the production
code, such as a test's synchronization point:

```go
var Barrier = failpoint.NewSwitch("billing.barrier", "...", failpoint.NoChaos)
```

## Check it in your code

```go
func (s *Service) Load(ctx context.Context) error {
	// s.failpoints is a *failpoint.Registry. It is nil unless failpoints are enabled.
	if s.failpoints != nil && SkipCache.Trip(s.failpoints) {
		return s.loadUncached(ctx)
	}
	// ...
}
```

The `s.failpoints != nil` guard is the idiom. With failpoints off the registry is nil, so the call
and the work of preparing its arguments, such as the scope, are skipped.

For a call site that returns an error, pass its context to `Fail` or `FailWith`.

```go
var BeforeLoad = failpoint.NewFaultKey("billing.beforeLoad",
	"Fires before Load reads the cache. Tests use it to inject a load error.")

// In Load, before reading the cache:
if s.failpoints != nil {
	if err := BeforeLoad.Fail(ctx, s.failpoints); err != nil {
		return err
	}
}
```

## Scope a failpoint

A call site can say what it knows about an execution, such as the tenant it runs for. The package
gives these facts no meaning: a `Dimension` is a name, and a scope is a list of dimension and value
pairs. The code that owns the concept declares the dimension.

```go
var Tenant = failpoint.NewDimension("tenant")

if s.failpoints != nil && SkipCache.Trip(s.failpoints, Tenant.Is(tenantID)) { ... }
```

A failpoint is registered with a matcher on one dimension (`Tenant.Matches("a")`), or with
`failpoint.AnyScope` to apply to every execution without a scoped match. Only registrations
with the key's name and kind apply.

A call with a scope uses the first of these that is registered:

1. the first registered failpoint whose matcher matches the scope,
2. the failpoint without a matcher.

A call without a scope only sees failpoints without a matcher.

A failpoint for one scope takes priority over the general one, even if it is off, so an off failpoint
leaves a tenant out of one that applies to everyone. With a general failpoint that is on, and one for
`acme` that is off:

```go
failpointtest.Inject(t, registry, SkipCache).On()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme")))
```

| Call | Failpoint that applies | `Trip` returns |
| --- | --- | --- |
| `SkipCache.Trip(registry, Tenant.Is("acme"))` | the one for `acme` | false |
| `SkipCache.Trip(registry, Tenant.Is("globex"))` | the general one | true |
| `SkipCache.Trip(registry)` | the general one | true |

## Configure a failpoint in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()

// svc.Load now takes the uncached path for tenant acme.
```

`failpointtest.Inject` returns a disabled `*SwitchFailpoint` for a switch or a disabled
`*Failpoint[error]` for a fault key. Use `On()` to activate a switch or `Return(err)` to inject an
error. `Disable()` turns the failpoint off. `TotalFires()` counts fires over the lifetime of the
handle.

Inject removes and disables the failpoint when the test ends. The test fails if the failpoint
never fired, with a diagnostic that lists missed scopes. Pass `failpointtest.MayNotFire()` if
the test may never reach it. For manual registration, use `failpoint.New(key)` and
`registry.Set(fp, matcher)`. Use `RecordMisses()` to collect missed scopes and
`MissedScopes()` to read them.

### Actions

- `Call(fn)` runs a callback. `Fail` and `FailWith` pass the call site's context and return the
  callback's error. `Trip` passes `context.Background()` and returns false after its callback
  completes. Callbacks can run concurrently and can reconfigure the failpoint.
- `CallWith(fn)` also passes the argument from `FailWith` to a typed callback. With no argument,
  the callback receives the zero value of its argument type. An incompatible argument panics.
- `Block()` holds executions. `Wait(ctx)` waits for an execution to reach the current block and
  returns `ErrNotBlocking` if the block is absent or released before an execution reaches it.
- `Pause(duration)` delays each execution for that duration.

Disabling, reconfiguring, replacing, or deleting a failpoint releases its blocked and paused
executions. When a hold finishes, `Trip` returns false and `Fail` and `FailWith` return nil.
If the fault execution's context ends during a hold, both fault calls return `ctx.Err()`.

## Chaos

Chaos fires keys at random from a seed, so a test or a cluster session can be repeated. It needs
no registered failpoint: a registry holds a list of rules and the seed of their draws, set together
with `registry.SetRules`.

```go
err := registry.SetRules(failpoint.RuleSet{
	Seed: 42,
	Rules: []failpoint.Rule{
		{Key: "billing.*", ActivationProbability: 0.5, Probability: 0.1},
	},
})
```

- `Key` is a declared switch name or a pattern in which `*` matches any text. Patterns skip fault keys.
  A pattern never matches a `NoChaos` key, and a rule that names one is an error. A pattern that
  matches no key is valid.
- `Scope` limits the rule to the executions its `Matcher` matches.
- `ActivationProbability` is the chance that a matching key is on. It is decided once per key and
  rule, until the rule or the seed changes.
- `Probability` is the chance that an execution of an activated key fires.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it. A rule that an
  earlier rule always decides first, such as `billing.charge` after `billing.*` with the same
  scope, is an error, so put the specific rule first.

Rules apply to a switch only if no switch failpoint is registered for its scope. A matching
switch failpoint always wins, even when disabled.

Every draw depends only on the seed, the key name and the execution number, so the same seed fires
the same executions. Executions are numbered per scope and the scope is not part of the draw, so
scopes that select the same rule see the same sequence of fires.

`SetRules` replaces the list. A rule equal to one in the previous list keeps its counters, unless
the seed changes. An invalid list is rejected and nothing changes.

### Rules from data

To load rules from a configuration file, decode them to a `failpoint.RuleSetSpec` with
`failpoint.DecodeRules`, then resolve them with `Resolve`, which returns a `RuleSet`:

```yaml
seed: 42
rules:
  - key: billing.charge
    activationProbability: 1
    probability: 1
    scope:
      tenant: acme
  - key: billing.*
    activationProbability: 0.5
    probability: 0.1
```

```go
spec, err := failpoint.DecodeRules(raw) // an unknown field or a wrong type is an error
set, err := spec.Resolve(map[string]failpoint.Dimension{"tenant": tenant}, 0)
err = registry.SetRules(set)
```

- A `failpoint.Rule` with an unset probability has probability 0. In the data form, `RuleSpec`, both
  probabilities are required and `Resolve` returns an error for a rule that leaves one out, so a
  missing field is never read as a probability.
- `scope` is a dimension name and a value. The package has no dimensions of its own: the caller
  supplies the dimensions a scope may name, and `Resolve` returns an error for any other. A scope
  has at most one entry.
- `Resolve` validates the list as `SetRules` does. Without a `seed`, the set has the
  fallback seed that is the second argument of `Resolve`.

Temporal Server call sites report the namespace ID. In `testing.failpointRules`, use
`scope: {namespaceID: <id>}` to limit a rule to that namespace.
