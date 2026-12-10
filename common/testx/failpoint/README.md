# failpoint

A failpoint lets a test change what code does at a named point: take another branch or inject an error. Code under
test asks a `*failpoint.Registry` whether a failpoint is on there. Without a registry, which is how
production runs, the question costs one nil check.

## Declare a key

Every failpoint has a key: a unique name and a description of where it fires and what tests use it
for. There are two kinds of key, a switch and a fault key.

### Switch

A switch is either on or off and carries no value.

```go
var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")
```

`NewSwitch` panics if the name is declared twice or the description is empty, so declare each key
next to the code that checks it. The description is the key's documentation, so it needs no comment.

Rules (see below) can fire any switch at random with a pattern, unless it is declared
`failpoint.ExactOnly`, which only a rule that names the key exactly fires. Declare a key `ExactOnly`
if firing it is not legal behavior of the production code, such as a planted bug or a test's
synchronization point:

```go
var Barrier = failpoint.NewSwitch("billing.barrier", "...", failpoint.ExactOnly)
```

### Fault key

A fault key is the call site of an injected error. A test configures the error, or nil if there is
none.

```go
var BeforeLoad = failpoint.NewFaultKey("billing.beforeLoad",
	"Fires before Load reads the cache. Tests use it to inject a load error.")
```

`NewFaultKey` has the same name and description requirements as `NewSwitch`.

## Check it in your code

### Switch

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

### Fault key

`Fail(ctx, registry, scope...)` returns the configured error, or nil. `FailWith(ctx, registry, arg,
scope...)` also hands an argument to the test's callback. Pass the call site's context.

```go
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

A failpoint can be registered with a matcher such as `Tenant.Matches("acme")`. Use `a.And(b)`
to require every condition from both matchers, for example
`Tenant.Matches("acme").And(Region.Matches("eu"))`. A matcher can hold several conditions, but no two on
the same dimension.
Only registrations with the key's name and kind apply.

The matching registration with the most conditions applies. The first registered wins a tie.
`failpoint.AnyScope` matches every call with zero conditions, so it applies when no scoped
registration matches.

A failpoint for one scope takes priority over the general one, even if it is off, so an off failpoint
leaves a tenant out of one that applies to everyone. With a general failpoint that is on, and one for
`acme` that is off:

```go
failpointtest.Inject(t, registry, SkipCache).On()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme")), failpointtest.MayNotFire())
```

| Call | Failpoint that applies | `Trip` returns |
| --- | --- | --- |
| `SkipCache.Trip(registry, Tenant.Is("acme"))` | the one for `acme` | false |
| `SkipCache.Trip(registry, Tenant.Is("globex"))` | the general one | true |
| `SkipCache.Trip(registry)` | the general one | true |

Multiple `failpointtest.Scoped` options require every supplied matcher to match.

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()

// svc.Load now takes the uncached path for tenant acme.
```

`failpointtest.Inject` removes the failpoint when the test ends, and fails the test if the failpoint
never fired, so a wrong key or scope can't make a test pass without testing anything. The error lists
the scopes that the key was executed in instead, to show what the call site reported. Pass
`failpointtest.MayNotFire()` if the test may legitimately never reach it. `fp.Disable()` turns the
failpoint off in the middle of a test. A failpoint is off until the test calls `On`.

`Inject` also disables the failpoint when the test ends, which releases any execution that it still
holds. A failpoint that a test registers itself, with `failpoint.New` and `registry.Set`, gets no
cleanup: call `Disable()` or the function that `Set` returns.

For a fault key, `Inject` returns a `*Failpoint[error]`, and `Return(err)` makes `Fail` return the
error.

## Actions

A test configures what a failpoint does with these methods. Each call replaces the previous one.

### Switch actions

- `On()` turns the failpoint on: `Trip` returns true.
- `Disable()` turns the failpoint off.

### Fault key actions

- `Return(err)` makes `Fail` return the error.
- `Call(fn)` runs a callback. `Fail` and `FailWith` pass the call site's context and return the
  callback's error. Callbacks can run concurrently and can reconfigure the failpoint.
- `CallWith(fn)` runs a typed callback that also receives the argument from `FailWith`. With no
  argument, the callback receives the zero value of its argument type. An incompatible argument
  panics.
- `Block()` holds executions. It returns a function that waits for an execution to reach this block.
  The function returns `ErrNotBlocking` if the block is released before an execution reaches it.
- `Pause(duration)` delays each execution for that duration.
- `Disable()` turns the failpoint off.

Disabling, reconfiguring, replacing, or deleting a failpoint releases its blocked and paused
executions. When a hold finishes, `Fail` and `FailWith` return nil. If the execution's context ends
during a hold, they return `ctx.Err()`.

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

- `Key` is a declared switch name or a pattern in which `*` matches any text.
  A pattern never matches an `ExactOnly` key; only a rule that names it exactly fires it. A pattern that
  matches no key is valid.
- `Scope` limits the rule to executions whose scope has every condition of its `Matcher`, such as
  `tenant=acme` and `region=eu`. The zero `Matcher` matches every execution.
- `ActivationProbability` is the chance that a matching key is on. It is decided once per key and
  rule, until the rule or the seed changes.
- `Probability` is the chance that an execution of an activated key fires.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it. An earlier
  rule shadows a later rule if it covers the later rule's keys and the later scope contains
  all the earlier scope's conditions. A shadowed rule is an error, so put the specific rule first.

Rules apply to a key only if no failpoint is registered for it and the scope, so a test's failpoint
always wins, even one that is off. A rule never makes `failpointtest.Inject` fail.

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
- `scope` limits a rule to executions that report all the listed dimension values, for example
  `scope: {tenant: acme, region: eu}`. The package has no dimensions of its own. The caller passes
  `Resolve` a map from the names that may appear in config to `failpoint.Dimension` values, such as
  `{"tenant": tenant}`. `Resolve` returns an error if:
  - a scope uses a name that is not in that map,
  - a name maps to the zero `Dimension`, which is a mistake in the caller's map, or
  - two names in one scope map to the same dimension, such as `account` and `tenant` as aliases of
    one dimension, because it is unclear which value applies.
- `Resolve` validates the list as `SetRules` does. Without a `seed`, the set has the
  fallback seed that is the second argument of `Resolve`.

Temporal Server call sites report the namespace ID. In `testing.failpointRules`, use
`scope: {namespaceID: <id>}` to limit a rule to that namespace.
