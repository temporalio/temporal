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
`failpointtest.MayNotFire()` if the test may legitimately never reach it; the same text is then logged. `fp.Disable()` turns the
failpoint off in the middle of a test. A failpoint is off until the test calls `On`.
