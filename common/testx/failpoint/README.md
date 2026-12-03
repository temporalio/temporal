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

Rules (see below) can fire any key at random unless it is declared `failpoint.NoChaos`, which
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

`failpointtest.Inject` removes the failpoint when the test ends, and fails the test if the failpoint
never fired, so a wrong key or scope can't make a test pass without testing anything. The error lists
the scopes that the key was executed in instead, to show what the call site reported. Pass
`failpointtest.MayNotFire()` if the test may legitimately never reach it. `fp.Disable()` turns the
failpoint off in the middle of a test. A failpoint is off until the test calls `On`.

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

- `Key` is a declared key name or a pattern in which `*` matches any text. Rules fire switches only.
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
