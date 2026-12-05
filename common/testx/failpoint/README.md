# failpoint

A failpoint lets a test change what code does at a named point: take another branch, fail with an
error, take a value, wait for the test, or run test code. Code under test asks a
`*failpoint.Registry` what the failpoint there does. Without a registry, which is how production
runs, the question costs one nil check.

## Declare and use a key

Declare each switch and fault key beside the code that checks it. Give it a unique name and a
description of where it fires and how tests use it. These constructors panic on duplicate names,
wildcards, and empty names or descriptions.

- `NewSwitch` declares an alternate branch. `Trip` reports whether an `On` registration or a switch
  rule fires. It returns false after `Call`, `Block`, or `Pause` finishes.
- `NewFaultKey` declares a point that can return an error or wait. `Fail(ctx, registry, scope...)`
  uses a matching registration or the first matching rule when no registration applies. It
  returns the configured error or nil. If the context ends first during a wait, it returns
  `ctx.Err()`. `FailWith(ctx, registry, arg, scope...)` also passes an argument to `CallWith` callbacks.

The `testhooks` package uses `NewHookKey[T](name)` for test-supplied values. Hook keys stay outside
the declared key inventory and only use test registrations. `Execute(registry, scope...)` returns a
value of type `T` and true for `Return` or a callback. An absent or disabled failpoint or a completed
wait gives the zero value and false. `ExecuteWith(registry, arg, scope...)` also passes an argument
to `CallWith` callbacks.

Pass the optional scope as the final arguments (see below).

```go
var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")

var ChargeCard = failpoint.NewFaultKey("billing.chargeCard",
	"Fires before the card is charged. Tests use Return to fail the charge.")
```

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
		if err := ChargeCard.Fail(ctx, s.failpoints); err != nil {
			return err
		}
	}
	// ...
}
```

Every call site checks `s.failpoints != nil` first: with failpoints off the registry is nil, so the
call and the work of preparing its arguments, such as the scope, are skipped.

The gRPC interceptor (`failpointgrpc.UnaryServerInterceptor`) and HTTP client wrapper
(`failpointhttp.NewWrapper`) each expose `Request` and `Response` fault keys. Both use
`FailWith` with the request context, so cancellation interrupts a fault wait. A request fault
skips the handler or HTTP call. A response fault replaces its result and, for HTTP, closes
any discarded response body. An optional scope function receives the original request once
per call, along with the full method name for gRPC.

## Scope a failpoint

A call site can say what it knows about an execution, such as the tenant it runs for. The package
gives these facts no meaning: a `Dimension` is a name, and a scope is a list of dimension and value
pairs. The code that owns the concept declares the dimension.

```go
var Tenant = failpoint.NewDimension("tenant")

if s.failpoints != nil && SkipCache.Trip(s.failpoints, Tenant.Is(tenantID)) { ... }
```

A failpoint can be registered with a matcher such as `Tenant.Matches("acme")`. Use `a.And(b)` to
require every pair from both matchers. A matcher can have up to four pairs, one per dimension.

Of the failpoints that match a call's scope, the one with the most pairs applies. The first
registered wins a tie. An unscoped failpoint matches every call with zero pairs, so it applies
when no scoped failpoint matches.

A call without a scope only sees failpoints without a matcher.

A scoped failpoint takes priority over an unscoped one, even if it is off. For example, an off
failpoint for `acme` exempts that tenant from an unscoped failpoint that is on.

```go
failpointtest.Inject(t, registry, SkipCache).On()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme")))
```

| Call | Failpoint that applies | `Trip` returns |
| --- | --- | --- |
| `SkipCache.Trip(registry, Tenant.Is("acme"))` | the one for `acme` | false |
| `SkipCache.Trip(registry, Tenant.Is("globex"))` | the general one | true |
| `SkipCache.Trip(registry)` | the general one | true |

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()

// svc.Load now takes the uncached path for tenant acme.
```

Passing multiple `failpointtest.Scoped` options requires all their matchers to match. In a shared
test cluster, `testcore.InjectFailpointIn` supplies the namespace matcher, and any additional
`Scoped` options further restrict it.

`Inject` returns a `*failpoint.SwitchFailpoint` for a switch, a `*failpoint.Failpoint[error]` for a
fault key, or a `*failpoint.Failpoint[T]` for a hook key. A test can fail a charge with `Return`.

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
with `failpoint.New(key)` instead, call `RecordMisses()` on it and read the
scopes with `MissedScopes()`.

## Actions

| Action | Switch | Fault key | Hook key |
| --- | --- | --- | --- |
| `On()` | `Trip` returns true | — | — |
| `Return(v)` | — | `Fail` returns `v` | `Execute` returns `v` and true |
| `Call(fn)` | runs `fn()` and returns false | returns the result of `fn() error` | returns the result of `fn() T` and true |
| `CallWith(fn)` | — | returns the result of `fn(A) error` | returns the result of `fn(A) T` and true |
| `Block()` | waits for release, then returns false | waits for release or context end | waits for release, then returns the zero value and false |
| `Pause(d)` | waits up to `d`, then returns false | waits up to `d`, or until the context ends | waits up to `d`, then returns the zero value and false |

Configuring an action replaces the previous one and releases the executions that it held.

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

`Call` and `CallWith` run `fn` on the executing goroutine without a lock. Concurrent executions
can overlap, and `fn` can call the failpoint to disable or reconfigure it.

A `CallWith` callback receives its parameter type's zero value when the argument is absent
or cannot be asserted to that type. A `Call` callback ignores the argument.

### Persistence failpoints in Temporal tests

`faultinjection.FailpointKey(store, method)` returns a fault key for a persistence method. Inject it with
`env.InjectFailpoint(key)` to limit the fault to the test's namespace ID. Requests without a
namespace ID, including lookups by namespace name, have an empty scope.

```go
key := faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution")
env.InjectFailpoint(key).Return(serviceerror.NewUnavailable("injected persistence failure"))
```

A non-nil error prevents the store method from running. Use `CallWith` to inspect the store's
argument before deciding whether to return an error. Use `Block` and `Wait` to hold a call,
then `Disable` to let it proceed.

`testcore.WithFailpoint(key, configure)` configures a failpoint before a dedicated cluster
starts. Use it for startup calls or unscoped methods such as `UpdateShard`.

## Chaos

Chaos fires keys at random from a seed, so a test or a cluster session can be repeated. It needs
no registered failpoint: a registry holds a list of rules and the seed of their draws, set together
with `registry.SetRules`.

Declare a switch or fault key with `NoChaos` if firing it is only valid in a test, such as for a
synchronization point.

```go
var Barrier = failpoint.NewSwitch("billing.barrier", "...", failpoint.NoChaos)
```

```go
err := registry.SetRules(failpoint.RuleSet{
	Seed: 42,
	Rules: []failpoint.Rule{
		{Key: "billing.*", ActivationProbability: 0.5, Probability: 0.1},
	},
})
```

- `Key` is a declared key name or a pattern in which `*` matches any text. Rules with `Errors`
  or `Delay` select fault keys. Other rules select switches. An exact name must identify a key of
  the corresponding kind that permits chaos. Naming an undeclared hook key is an error.
  Patterns skip `NoChaos` keys and may match no keys.
- `Scope` limits the rule to the executions its `Matcher` matches. A rule shadows a later rule of
  the same key kind when it covers the later rule's keys and all its scope pairs are among the later
  rule's pairs. An unscoped rule covers all scopes.
- `ActivationProbability` is the chance that a matching key is on. It is decided once per key and
  rule, until the rule or the seed changes.
- `Probability` is the chance that a switch or delay rule fires on an execution of an activated
  key.
- `Errors` lists `ErrorChoice{Err, Probability}` values in draw order. The rule's own `Probability`
  must be 0. Each execution of an activated key draws once and returns the first error whose
  cumulative probability exceeds the draw. The probabilities must sum to at most 1, with a small
  rounding tolerance. Any unassigned probability yields no error. Each error must be comparable,
  non-nil (including typed nils), and unique by Go equality.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it. A rule that an
  earlier rule for the same key kind always decides first, such as `billing.skipCache` after `billing.*`
  with the same scope, is an error, so put the specific rule first.

Rules apply to a key only if no failpoint is registered for it and the scope, so a test's failpoint
always wins, even one that is off. A rule never makes `failpointtest.Inject` fail.

Every draw depends only on the seed, the key name and the execution number, so the same seed fires
the same executions. Executions are numbered per scope and the scope is not part of the draw, so
scopes that select the same rule see the same sequence of fires.

`SetRules` replaces the list and copies installed rules' `Errors` slices and `Delay` ranges.
A rule equal to one in the previous list keeps its counters, unless the seed changes.
An invalid list is rejected and nothing changes.

### Rules from data

To load rules from a configuration file, decode them to a `failpoint.RuleSetSpec` with
`failpoint.DecodeRules`, then resolve them with `Resolve`, which returns a `RuleSet`:

```yaml
seed: 42
rules:
  - key: billing.skipCache
    activationProbability: 1
    probability: 1
    scope:
      tenant: acme
  - key: billing.*
    activationProbability: 0.5
    probability: 0.1
  - key: billing.chargeCard
    activationProbability: 1
    errors:
      Declined: 0.05
      Timeout: 0.05
```

```go
spec, err := failpoint.DecodeRules(raw) // an unknown field or a wrong type is an error
dimensions := map[string]failpoint.Dimension{"tenant": Tenant}
catalog := map[string]error{"Declined": errDeclined, "Timeout": errTimeout}
set, err := spec.Resolve(dimensions, 0, catalog)
err = registry.SetRules(set)
```

- A `failpoint.Rule` with an unset probability has probability 0. In the data form, `RuleSpec`, both
  probabilities of a switch or delay rule are required. `Resolve` rejects a rule that leaves one out.
- `errors` is a non-empty map from error name to probability. Omit `probability` on rules with
  `errors`. An explicit `null` for `probability` is rejected. The third argument of `Resolve` is
  the catalog of names to errors, and `Resolve` returns an error for a name it lacks.
  Each entry must specify a numeric probability. An explicit `0` is valid.
  The entries are taken in sorted name order, so the draws do not depend on the map order.
- `scope` maps dimension names to values. The caller supplies the dimensions a scope may name.
  `Resolve` rejects unknown names, names mapped to the zero dimension, and multiple names for
  the same dimension. A scope can have up to four entries, and the rule applies to the executions
  that report all of them.
- `Resolve` validates the list as `SetRules` does. Without a `seed`, the set has the
  fallback seed that is the second argument of `Resolve`.

Temporal Server call sites report the namespace ID. In `testing.failpointRules`, use
`scope: {namespaceID: <id>}` to limit a rule to that namespace.

### Delay rules

A delay rule makes `Fail` wait for a sampled duration. Each execution waits independently.

A delay rule requires `activationProbability`, `probability`, and a `delay` range. Omit `errors`.
Write `delay.min` and `delay.max` as duration strings. The minimum defaults to zero and must be
nonnegative. The maximum must be positive and at least the minimum. Each fire draws uniformly
from the inclusive range using the rule's seed.

This entry in `testing.failpointRules` delays replication sends for one namespace and destination.

```yaml
{key: "replication.sendDelay", scope: {namespaceID: "...", remoteCluster: "cluster-b"}, activationProbability: 1, probability: 1, delay: {max: "10s"}}
```

## Observe decisions

`registry.Observe(fn)` reports rule activation decisions and fires of rules and registered
failpoints. `failpoint.TraceTo(w)` writes these events as parseable lines that start with `CHAOS `.

```go
stop := registry.Observe(failpoint.TraceTo(os.Stderr))
defer stop(ctx) // delivers what is queued
```

```
CHAOS event=activation key="billing.skipCache" rule="billing.*" active=true
CHAOS event=fire key="billing.skipCache" scope="tenant=acme" execution=1 action=On rule="billing.*"
```

Switch, error, and delay rule fires all report `action=On`. A registered failpoint fire reports its
configured action, such as `action=Pause`, with `execution=0` and no `rule` field.

Without an observer a fire costs one atomic load. With one, executions never wait for it: events go
through a bounded queue, and what does not fit is dropped, counted, and reported to the observer as
an `EventDropped` (`CHAOS event=dropped count=n`) that counts every dropped event, including fires of
registered failpoints. `fn` runs on one goroutine, never concurrently
with itself. The events that a goroutine causes arrive in its order. Across goroutines they arrive
in the order they were queued, which can differ from the order of the decisions; the `execution`
number gives that order for a key and scope under one rule; each rule numbers on its own. The activation of a key name arrives before its fires, as long as `SetRules` does not replace the
rules.
An observer sees only what is decided after it was added, so add it before the first execution.

## Inventory and coverage

`failpoint.Keys()` lists declared switches and fault keys by name with their description, class,
and kind.
`KeyClassChaos` means the key was declared without `NoChaos`. Patterns fire eligible switch keys
and fault keys. Check `Kind` to identify those supported by a rule.

`registry.NeverExecuted()` lists the declared keys that no call reached on the registry.
A call counts as soon as it reaches the key, even if nothing fires. The first execution records the
key name. Later executions add one lock-free lookup and no allocation. A nil registry skips tracking.

`registry.Configured()` says whether a declared failpoint or a nonempty rule set was ever installed.
Temporal test clusters use it to decide whether to log never-executed keys during teardown.
