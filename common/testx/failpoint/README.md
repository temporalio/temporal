# failpoint

A failpoint lets a test change what code does at a named point. Call sites use a
`*failpoint.Registry`. A nil registry has no failpoints or rules. Guard the call with a nil
check to skip preparing its arguments when failpoints are off.

## Keys and call sites

Declare switches and fault keys beside the code that uses them. Their names must be unique,
nonempty, and free of wildcards. Give each a description of where it fires and how tests use it.

| Key | Call | Result |
| --- | --- | --- |
| `NewSwitch(name, description)` | `Trip(registry, scope...)` | True when the switch takes its alternate branch |
| `NewFaultKey(name, description)` | `Fail(ctx, registry, scope...)` or `FailWith(ctx, registry, arg, scope...)` | The configured error, `ctx.Err()` if the context ends during a wait, or nil |
| `NewHookKey[T](name)` | `Execute(registry, scope...)` or `ExecuteWith(registry, arg, scope...)` | The configured value and true, or the zero value and false |

The `testhooks` package uses `HookKey[T]` for test-supplied values. Hook keys are undeclared.
The `With` verbs pass an argument to callbacks configured with `CallWith`.

```go
var Tenant = failpoint.NewDimension("tenant")

var SkipCache = failpoint.NewSwitch("billing.skipCache",
	"Fires before Load reads the cache. Tests turn it on to force the uncached path.")

func (s *Service) Load(ctx context.Context, tenantID string) error {
	// s.failpoints is a *failpoint.Registry. It is nil unless failpoints are enabled.
	if s.failpoints != nil && SkipCache.Trip(s.failpoints, Tenant.Is(tenantID)) {
		return s.loadUncached(ctx)
	}
	return s.loadCached(ctx)
}
```

## Scope and injection

Call sites report what they know about an execution as dimension and value pairs, such as
`Tenant.Is(tenantID)`. A registration matches one pair, such as `Tenant.Matches("acme")`,
or every execution with `failpoint.AnyScope`. The earliest matching scoped registration wins,
even if it is disabled. The unscoped registration is the fallback and handles calls without a scope.

```go
registry := failpoint.NewRegistry()
failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()
```

`failpointtest.Inject` registers a disabled failpoint and returns it for configuration. It returns a
`*SwitchFailpoint` for a switch or a `*Failpoint[T]` for a hook or fault key (`T` is `error` for a
fault key).

Cleanup removes and disables the failpoint. The test fails if the failpoint never fired unless you
pass `failpointtest.MayNotFire()`. The diagnostic shows scopes that missed. For a manual registration
with `failpoint.New(key)` and `Registry.Set`, use `RecordMisses` to collect those scopes and
`MissedScopes` to read them.

## Actions

| Action | Behavior |
| --- | --- |
| `On()` | Trips a switch. |
| `Return(v)` | Supplies the value or error for a hook or fault key. |
| `Call(fn)` | Runs `fn()` on the executing goroutine and supplies its result for hook and fault keys. A switch callback has no result and `Trip` returns false. |
| `CallWith(fn)` | Runs `fn(arg)` for a hook or fault key. An absent argument or a failed type assertion gives the callback its parameter type’s zero value. |
| `Block()` | Holds each execution until release. |
| `Pause(d)` | Delays each execution independently by up to `d`. |

Callbacks can run concurrently and reconfigure their own failpoint. `Disable`, reconfiguration,
registry replacement, and deletion release held executions. A fault key’s context can also end
its wait. On normal completion of a block or pause, `Trip` returns false, `Fail` returns nil,
and `Execute` returns the zero value and false.

Use `Wait(ctx)` after `Block()` to wait for the first execution to reach the block before checking
the held state. It returns `ErrNotBlocking` if no block is armed or the block is released before
arrival.

## Chaos rules

`Registry.SetRules` sets a seed and rules for declared switches. For a given key and scope, a matching
registration wins even when disabled. Otherwise the first matching rule decides.

- A rule’s `Key` is a switch name or a pattern where `*` matches any text. Patterns skip
  `NoChaos` switches. An exact name must refer to a declared switch eligible for chaos.
- `Scope` optionally limits a rule to one dimension and value.
- `ActivationProbability` is the chance of activating a switch once per rule and key.
  `Probability` is the chance that an execution of an activated switch trips.
- Draws depend on the seed, key name, and execution number. Execution numbers are counted per scope.
  Replacing the rules preserves counters for equivalent rules when the seed is the same.
- Rules that are always shadowed by an earlier rule are rejected. An invalid list leaves the
  current rules in effect.

For data configuration, `DecodeRules` reads a `RuleSetSpec`. Call `Resolve` with the allowed dimensions
and fallback seed, then pass the resulting `RuleSet` to `SetRules`. The data form requires both
probabilities. In Temporal Server’s `testing.failpointRules`, use `scope: {namespaceID: <id>}`
to limit a rule to a namespace.
