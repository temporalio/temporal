# objectleak

`objectleak` finds objects that a test leaves reachable after garbage collection. It tells
you which objects they are and the field path that retains them.

## Use it

```go
check, err := objectleak.NewObjectLeakCheck()
require.NoError(t, err)

// Track whatever the test creates and should release, for example each
// object it builds in a loop.
check.Track(thing)

// ... run the test and tear the objects down ...

report, err := check.Check(objectleak.Baseline{})
require.NoError(t, err, report)
```

`Track` walks everything reachable from the value you pass, and `Check` forces garbage
collection and reports what is still alive. `Check` returns a report in all cases, and an
error when something unexpected is retained.

## Ignore what was there before

Some objects live for the whole process, such as registries and caches that are filled on
first use. Warm the code up, then call `IgnoreCurrent` to remember what is still alive and
pass that baseline to `Check`:

```go
// warm up, tracking as you go
baseline := check.IgnoreCurrent()

// run the part under test, tracking as you go
report, err := check.Check(baseline)
```

## Expect some survivors

Pass options to `NewObjectLeakCheck` for the cases you accept:

- `WithExpected(pattern)` accepts retained objects whose path or type name matches the
  pattern. A trailing `*` matches any suffix. `Check` also fails if an expected pattern
  matches nothing, so stale entries do not pile up.
- `WithPruneType(pattern)` stops `Track` from descending into a type.
- `WithGCSettleTimeout(d)` sets how long `Check` waits for collection to settle.

[`tests/leakcheck`](../../../tests/leakcheck/leak_test.go) is a complete example: it
builds and stops test clusters in a loop and checks that none of them stay reachable.

`WriteHeapDiagnostics(dir)` writes a raw heap dump, `heap.dump`, for a closer look at a
failure. It can contain sensitive data, so do not upload it from CI without checking.
