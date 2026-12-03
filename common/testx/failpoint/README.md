# failpoint

A failpoint lets a test change what code does at a named point: take another branch, fail with an
error, take a value, wait for the test, or run test code. Code under test asks a
`*failpoint.Registry` what the failpoint there does. Without a registry, which is how production
runs, the question costs one nil check.

## Declare a key

Every failpoint has a key: a unique name and a description of where it fires and what tests use it
for. There are two kinds. A switch is a boolean key: it is either on or off, and the code asks it
with `Trip`. A value key, `failpoint.NewKey[T]`, gives the call site a value of type `T`, such as an
error to return, and the code asks it with `Execute`.

```go
var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")
```

```go
var ChargeCard = failpoint.NewKey[error]("billing.chargeCard",
	"Fires before the card is charged. Tests use Return to fail the charge.")
```

`NewSwitch` and `NewKey` panic if the name is declared twice or the description is empty, so declare
each key next to the code that checks it. The description documents the key, so it needs no comment.

Rules (see below) can fire any switch at random unless it is declared `failpoint.NoChaos`, which no
rule can fire. Rules never fire value keys. Declare a switch `NoChaos` if firing it is not legal
behavior of the production code, such as a test's synchronization point:

```go
var Barrier = failpoint.NewSwitch("billing.barrier", "...", failpoint.NoChaos)
```

## Check it in your code

There are two operations at a call site, one per kind of key. Both take the scope of the execution
after the registry, which can be left out (see below).

```go
func (s *Service) Load(ctx context.Context) error {
	// s.failpoints is a *failpoint.Registry. It is nil unless failpoints are enabled.
	if s.failpoints != nil && SkipCache.Trip(s.failpoints) {
		return s.loadUncached(ctx)
	}
	// ...
}

func (s *Service) Charge(ctx context.Context) error {
	if s.failpoints != nil {
		if err, ok := ChargeCard.Execute(s.failpoints); ok && err != nil {
			return err
		}
	}
	// ...
}
```

`Trip` reports whether the code takes its alternate branch: only `On` makes it true, and it reports
`false` after a switch's `Call`, `Pause` or `Block`, once they ran. `Execute` returns the value that
a failpoint sets and whether it set one: `Return` and a value key's `Call` set it (`Call` returns
the callback's value and true), and `Pause` and `Block` do not, so it reports `false` after them.

Every call site checks `s.failpoints != nil` first: with failpoints off the registry is nil, so the
call and the work of preparing its arguments, such as the scope, are skipped.

## Scope a failpoint

A call site can say what it knows about an execution, such as the tenant it runs for. The package
gives these facts no meaning: a `Dimension` is a name, and a scope is a list of dimension and value
pairs. The code that owns the concept declares the dimension.

```go
var Tenant = failpoint.NewDimension("tenant")

if s.failpoints != nil && SkipCache.Trip(s.failpoints, Tenant.Is(tenantID)) { ... }
```

A failpoint is registered with a matcher on one dimension (`Tenant.Is("a")`), or with none, in which
case it applies to every execution.

A call with a scope uses the first of these that is registered:

1. the failpoint whose matcher matches the scope,
2. the failpoint without a matcher.

A call without a scope only sees failpoints without a matcher.

A failpoint for one scope takes priority over the general one, even if it is off, so an off failpoint
leaves a tenant out of one that applies to everyone. With a general failpoint that is on, and one for
`t1` that is off:

```go
failpointtest.Inject(t, registry, SkipCache).On()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("t1")))
```

| Call | Failpoint that applies | `Trip` returns |
| --- | --- | --- |
| `SkipCache.Trip(registry, Tenant.Is("t1"))` | the one for `t1` | false |
| `SkipCache.Trip(registry, Tenant.Is("t2"))` | the general one | true |
| `SkipCache.Trip(registry)` | the general one | true |

A call site often knows less than a test names: it has a tenant ID, and the test names the tenant
by its name. A `failpoint.Deriver` bridges the two. It gives the value of `To` for a value of
`From`, and `registry.AddScopeDerivers` registers one per pair of dimensions.

The registry runs a deriver only when a failpoint or rule for the key has a matcher on a dimension
that the scope lacks. It runs on the goroutine of the execution, so `Lookup` must be fast and must
not block.

A rule counts an execution in the scope that the call site gave, not the derived one.

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("t1"))).On()

// svc.Load now takes the uncached path for tenant t1.
```

`Inject` returns the failpoint of the key's kind: a `*failpoint.SwitchFailpoint` for a switch, which has
`On`, and a `*failpoint.Failpoint[T]` for a value key, which has `Return`. To fail a charge:

```go
fp := failpointtest.Inject(t, registry, ChargeCard)
fp.Return(errors.New("card declined"))

require.EqualError(t, svc.Charge(ctx), "card declined")
```

`failpointtest.Inject` removes the failpoint when the test ends, and fails the test if the failpoint
never fired, so a wrong key or scope can't make a test pass without testing anything. The error lists
the scopes that the key was executed in instead, to show what the call site reported. Pass
`failpointtest.MayNotFire()` if the test may legitimately never reach it. `fp.Disable()` turns the
failpoint off in the middle of a test. A failpoint is off until the test configures it.

`Inject` makes the failpoint remember the scopes that it missed. For a failpoint that is created
with `failpoint.New(key)` instead, call `RecordMisses()` on it, which both kinds have, and read the
scopes with `MissedScopes()`.

## Actions

| Action | Switch | Value key | The execution |
| --- | --- | --- | --- |
| `On()` | yes | no | `Trip` returns true |
| `Return(v)` | no | yes | `Execute` returns `v` and true |
| `Call(fn)` | `fn()`; `Trip` returns false | `fn() T`; `Execute` returns its result and true | runs `fn` |
| `Block()` | yes | yes | waits until `Disable` or reconfiguration |
| `Pause(d)` | yes | yes | waits `d`, or until `Disable` or reconfiguration |

`Trip` and `On` exist only on a switch, and `Execute` and `Return` only on a value key. A key of type
`error` cannot be switched on or tripped, and a switch has no value to misread, because the types do
not have the other kind's operations. Configuring an action replaces the previous one
and releases the executions that it held.

To check what the code does while it is at a point, hold it there:

```go
fp := failpointtest.Inject(t, registry, BeforeCommit)
fp.Block()

go svc.Commit(ctx)
require.NoError(t, fp.Wait(ctx)) // Commit has reached the failpoint and is held.
// ... assert on the state ...
fp.Disable() // Releases it.
```

`Wait` returns `failpoint.ErrNotBlocking` if the failpoint is disabled or reconfigured before an
execution arrives. A held execution does not hold a lock of the failpoint, so the test can keep
using it. The registry disables a failpoint that it removes (`Delete`) or replaces (`Set`), and the
cleanup of `failpointtest.Inject` does too, so a test that ends cannot strand an execution.

`Call` runs `fn` on the goroutine of the execution without a lock; concurrent executions call it
in parallel, and `fn` can call the failpoint, for example to `Disable` it.

`CallWith(fn)` is `Call` for a call site that passes an argument, such as the request that it is
about to run, with `ExecuteWith(registry, arg, scope...)`; `Execute` passes none. `fn` gets the
argument if it has the type of its parameter, and that type's zero value otherwise.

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

- `Key` is a declared key name or a pattern in which `*` matches any text. Rules fire switches only:
  a pattern never matches a value key, and naming one is an error. A pattern never matches a
  `NoChaos` key, and a rule that names one is an error. A pattern that matches no key is valid.
- `Scope` limits the rule to the executions its `Matcher` matches.
- `ActivationProbability` is the chance that a matching key is on. It is decided once per key and
  rule, until the rule or the seed changes.
- `Probability` is the chance that an execution of an activated key fires.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it. A rule that an
  earlier rule always decides first, such as `billing.charge` after `billing.*` with the same
  scope, is an error, so put the specific rule first.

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
- `scope` is a dimension name and a value. The package has no dimensions of its own: the caller
  supplies the dimensions a scope may name, and `Resolve` returns an error for any other. A scope
  has at most one entry.
- `Resolve` validates the list as `SetRules` does. Without a `seed`, the set has the
  fallback seed that is the second argument of `Resolve`.

## Observe decisions

`registry.Observe(fn)` calls `fn` for every activation and fire decision, of rules and of
registered failpoints. `failpoint.TraceTo(w)` is an observer function that writes the chaos
decisions as lines that start with `CHAOS `, for a harness to parse and for repeating a test or a cluster session:

```go
stop := registry.Observe(failpoint.TraceTo(os.Stderr))
defer stop(ctx) // delivers what is queued
```

```
CHAOS event=activation key="billing.skipCache" rule="billing.*" active=true
CHAOS event=fire key="billing.skipCache" scope="tenant=t1" execution=1 action=On rule="billing.*"
```

Without an observer a fire costs one atomic load. With one, executions never wait for it: events go
through a bounded queue, and what does not fit is dropped, counted, and reported to the observer as
an `EventDropped` (`CHAOS event=dropped count=n`) that counts every dropped event, including fires of
registered failpoints, which the trace does not print. `fn` runs on one goroutine, never concurrently
with itself. The events that a goroutine causes arrive in its order. Across goroutines they arrive
in the order they were queued, which can differ from the order of the decisions; the `execution`
number gives that order for a key and scope under one rule; each rule numbers on its own. The activation of a key name arrives before its fires, as long as `SetRules` does not replace the
rules.
An observer sees only what is decided after it was added, so add it before the first execution.

## Inventory and coverage

`failpoint.Keys()` lists the declared keys with their description, class (`KeyClassChaos`, or
`KeyClassNoChaos` for a key declared `NoChaos`; a pattern fires only a switch, so check `ValueType`
too) and, for a value key, its value type, sorted by name.

`registry.NeverExecuted()` lists the declared keys that no `Trip` or `Execute` call reached on the registry,
whether they fired or not, so a harness can report the sites that were never reached.
`registry.Configured()` says whether a failpoint or a rule was ever set, which a harness can use to
report only for registries that used them. Recording an execution reads a lock-free map and writes only
the first time a key is executed, so it costs a lookup and no allocation, and a nil registry
costs nothing.
