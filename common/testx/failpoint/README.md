# failpoint

A failpoint lets a test change what code does at a named point: take another branch. Code under
test asks a `*failpoint.Registry` whether a failpoint is on there. Without a registry, which is how
production runs, the question costs one nil check.

## Declare a key

Every failpoint has a key: a unique name and a description of where it fires and what tests use it
for. A switch is either on or off and carries no value.

```go
var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")
```

`NewSwitch` panics if the name is declared twice or the description is empty, so declare each key
next to the code that checks it. The description is the key's documentation, so it needs no comment.

A key can be fired at random by chaos rules (see below) unless it is declared `failpoint.NoChaos`.
Declare a key `NoChaos` if firing it is not legal behavior of the code in production, such as a
synchronization point of a test:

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

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("t1"))).On()

// svc.Load now takes the uncached path for tenant t1.
```

`failpointtest.Inject` removes the failpoint when the test ends, and fails the test if the failpoint
never fired, so a wrong key or scope can't make a test pass without testing anything. The error lists
the scopes that the key was executed in instead, to show what the call site reported. Pass
`failpointtest.MayNotFire()` if the test may legitimately never reach it. `fp.Disable()` turns the
failpoint off in the middle of a test. A failpoint is off until the test calls `On`.

## Chaos

Chaos fires switches at random, with a seed, so that a test or a cluster session can be repeated. It does not need a
test to register a failpoint: a registry has a list of rules, set with `registry.SetRules(seed,
rules)`.

```go
err := registry.SetRules(42, []failpoint.Rule{
	{Key: "billing.*", ActivationProbability: 0.5, Probability: 0.1},
})
```

- `Key` is the name of a declared key, or a pattern in which `*` matches any text. A pattern
  never matches a `NoChaos` key; an exact name does. A pattern that matches no key is valid.
- `Scope` limits the rule to the executions that its `Matcher` matches.
- `ActivationProbability` is the chance that a matching key is on, decided once per key and rule until the rule or the seed changes.
  `Probability` is the chance that an execution of an activated key fires.
- The first rule that matches the key and the scope decides, even if it did not activate the key.
  A rule with an activation probability of 0 keeps a key out of the rules after it.

The rules apply only to a key for which no failpoint is registered for the scope, so a test's
failpoint always wins, even one that is off. A rule never makes `failpointtest.Inject` fail.

Every draw is a pure function of the seed, the key name and the number of the execution, so the same
seed fires the same executions. Executions are numbered per scope, and the scope is not part of the
draw: the scopes that select the same rule see the same sequence of fires. `failpoint.Pick` makes a seeded choice outside of
the keys, such as the value of a setting, the same way.

`SetRules` replaces the list. A rule that is equal to one of the previous list keeps its counters,
unless the seed changes. It rejects an invalid list and changes nothing.

### Rules from data

To load rules from a configuration file, decode them to a
`failpoint.RulesSpec` with `failpoint.DecodeRules`, and resolve them with `Resolve`:

```yaml
seed: 42
rules:
  - key: billing.*
    activationProbability: 0.5
    probability: 0.1
  - key: billing.charge
    scope:
      tenant: acme
```

```go
spec, err := failpoint.DecodeRules(raw) // an unknown field or a wrong type is an error
rules, err := spec.Resolve(map[string]failpoint.Dimension{"tenant": tenant})
err = registry.SetRules(*spec.Seed, rules)
```

- A `failpoint.Rule` with an unset probability has a probability of 0. In the data form, `RuleSpec`,
  an absent probability is 1, so a rule with only a key fires it.
- `scope` is a dimension name and a value. The package has no dimensions of its own: the caller
  supplies the ones that a scope may name, and `Resolve` returns an error for any other. A scope has
  at most one entry.
- `Resolve` validates the list like `SetRules` does. Without a `seed`, the caller picks one.
