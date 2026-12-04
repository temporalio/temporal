# failpoint

A failpoint lets a test change what code does at a named point: take another branch, fail with an
error, take a value, wait for the test, or run test code. Code under test asks a
`*failpoint.Registry` what the failpoint there does. Without a registry, which is how production
runs, the question costs one nil check.

## Declare a key

Every failpoint has a key: a unique name and a description of where it fires and what tests use it
for. There are two kinds. A switch is a boolean key: it is either on or off, and the code asks it
with `Trip`. A key, `failpoint.NewKey[T]`, gives the call site a value of type `T`, such as an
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

Rules (see below) can fire switches, error keys (`Key[error]`), and delay keys
(`Key[time.Duration]`). Declare a key `failpoint.NoChaos` if a rule must never fire it,
such as a test's synchronization point.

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
a failpoint sets and whether it set one: `Return` and a key's `Call` set it (`Call` returns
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

A failpoint is registered with a matcher (`Tenant.Matches("a")`), or with none, in which case it
applies to every execution. `a.And(b)` combines matchers: the failpoint applies to the executions
that match both, and a matcher has at most four pairs and one per dimension.

A call with a scope uses the first of these that is registered:

1. the failpoint whose matcher matches the scope, the one with the most pairs if several do, and the
   first registered on a tie,
2. the failpoint without a matcher.

A call without a scope only sees failpoints without a matcher.

A failpoint for one scope takes priority over the general one, even if it is off, so an off failpoint
leaves a tenant out of one that applies to everyone. With a general failpoint that is on, and one for
`t1` that is off:

```go
failpointtest.Inject(t, registry, SkipCache).On()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme")))
```

| Call | Failpoint that applies | `Trip` returns |
| --- | --- | --- |
| `SkipCache.Trip(registry, Tenant.Is("acme"))` | the one for `t1` | false |
| `SkipCache.Trip(registry, Tenant.Is("globex"))` | the general one | true |
| `SkipCache.Trip(registry)` | the general one | true |

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()

// svc.Load now takes the uncached path for tenant t1.
```

`Inject` returns the failpoint of the key's kind: a `*failpoint.SwitchFailpoint` for a switch, which has
`On`, and a `*failpoint.Failpoint[T]` for a key, which has `Return`. To fail a charge:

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

| Action | Switch | Key | The execution |
| --- | --- | --- | --- |
| `On()` | yes | no | `Trip` returns true |
| `Return(v)` | no | yes | `Execute` returns `v` and true |
| `Call(fn)` | `fn()`; `Trip` returns false | `fn() T`; `Execute` returns its result and true | runs `fn` |
| `Block()` | yes | yes | waits until `Disable` or reconfiguration |
| `Pause(d)` | yes | yes | waits `d`, or until `Disable` or reconfiguration |

`Trip` and `On` exist only on a switch, and `Execute` and `Return` only on a key. A key of type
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

- `Key` is a declared key name or a pattern in which `*` matches any text. Switch, error, and delay
  rules select keys of their own kind. A pattern skips other kinds and `NoChaos` keys. Naming one
  explicitly is an error. A pattern that matches no key is valid.
- `Scope` limits the rule to the executions its `Matcher` matches. A rule shadows a later rule of
  the same kind when it covers the later rule's keys and all its scope pairs are among the later
  rule's pairs. An unscoped rule covers all scopes.
- `ActivationProbability` is the chance that a matching key is on. It is decided once per key and
  rule, until the rule or the seed changes.
- `Probability` is the chance that an execution of an activated key fires.
- `Errors` makes it an error rule: a list of `ErrorChoice{Err, Probability}`. `Probability` must then
  be 0. Each execution of an activated key draws one number and returns the error whose cumulative
  probability, in list order, it falls below, or runs normally if it falls beyond the sum, which must
  not exceed 1. Each error must be non-nil and comparable, and can appear only once. This excludes
  typed nil values such as nil error pointers. Errors are compared by value, so the same pointer is
  the same error.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it. A rule that an
  earlier rule of the same kind always decides first, such as `billing.charge` after `billing.*`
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
  - key: billing.charge
    activationProbability: 1
    probability: 1
    scope:
      tenant: acme
  - key: billing.*
    activationProbability: 0.5
    probability: 0.1
  - key: persistence.*
    activationProbability: 1
    errors:
      Unavailable: 0.05
      Timeout: 0.05
```

```go
spec, err := failpoint.DecodeRules(raw) // an unknown field or a wrong type is an error
set, err := spec.Resolve(map[string]failpoint.Dimension{"tenant": tenant}, 0, map[string]error{"Unavailable": errUnavailable, "Timeout": errTimeout})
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
  `Resolve` rejects unknown names and names mapped to the zero dimension. A scope can have up to
  four entries, and the rule applies to the executions that report all of them.
- `Resolve` validates the list as `SetRules` does. Without a `seed`, the set has the
  fallback seed that is the second argument of `Resolve`.

Temporal Server call sites report the namespace ID. In `testing.failpointRules`, use
`scope: {namespaceID: <id>}` to limit a rule to that namespace.

### Delay rules

A delay point is a `failpoint.NewKey[time.Duration]` declaration. When `Execute` returns a
duration and `true`, the call site decides how to wait and when to interrupt the wait. Tests can
also supply a duration with `Return`.

A delay rule requires `activationProbability`, `probability`, and a `delay` range. Omit `errors`.
Write `delay.min` and `delay.max` as duration strings. The minimum defaults to zero and must be
nonnegative. The maximum must be positive and at least the minimum. Each fire draws uniformly
from the inclusive range using the rule's seed.

This entry in `testing.failpointRules` delays replication sends for one namespace and destination.

```yaml
{key: "replication.sendDelay", scope: {namespaceID: "...", remoteCluster: "cluster-b"}, activationProbability: 1, probability: 1, delay: {max: "10s"}}
```
