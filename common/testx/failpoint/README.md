# failpoint

A failpoint lets a test change what code does at a named point: take another branch, return an
error, wait. Code under test asks a `*failpoint.Registry` whether a failpoint is set there. Without
a registry, which is how production runs, the question costs one nil check.

## Declare a key

Every failpoint has a key: a unique name, the type of the value that it carries, and a description of
where it fires and what tests use it for.

```go
var SkipCache = failpoint.NewKey[bool]("billing.skipCache",
	"Fires before Load reads the cache. Tests use On to force the uncached path.")
```

`NewKey` panics if the name is declared twice or the description is empty, so declare each key next to
the code that checks it. The description is the key's documentation, so it needs no comment.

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

The `s.failpoints != nil` guard is the idiom. With failpoints off the registry is nil, so the call and
the work of preparing its arguments, such as `ForScope`, are skipped.

To target one tenant, scope the key:

```go
if s.failpoints != nil && SkipCache.ForScope(tenantID).Trip(s.failpoints) { ... }
```

A failpoint registered for a scope affects only calls with that scope. One registered for the
unscoped key applies to a scope only when nothing is registered for that scope; a scoped
registration shadows it, even without an action.

## Trip it in a test

```go
registry := failpoint.NewRegistry()
svc := NewService(registry)

fp := failpointtest.Inject(t, registry, SkipCache)
fp.On()

// svc.Load now takes the uncached path.
```

`failpointtest.Inject` removes the failpoint when the test ends, and fails the test if the failpoint
never fired, so a wrong key or scope can't make a test pass without testing anything. Pass
`failpointtest.MayNotFire()` if the test may legitimately never reach it. `fp.Disable()` turns the
failpoint off in the middle of a test.
