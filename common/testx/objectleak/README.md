# objectleak

Package objectleak finds objects that a test leaves reachable after garbage collection, and
reports the field path that holds each one.

## Track and check

Pass `Track` the values that should be released. After the test drops its own references,
`Check` runs the garbage collector and reports what is still reachable:

```go
check, err := objectleak.NewObjectLeakCheck()
require.NoError(t, err)

s := newServer()
check.Track(s)
s.Stop()
s = nil // Drop the test's own reference.

report, err := check.Check(objectleak.Baseline{})
require.NoError(t, err, report)
```

If a connection is still held, for example by a package-level registry, the report names it:

```
unexpected retained objects:
  1 object: conns[*] (*objectleak_test.conn)
```

`Check` waits for the collector to settle, up to 10 seconds by default.

## Ignore existing objects

Objects that live for the whole process, such as caches filled on first use, are not leaks.
Run the code once to warm it up, then call `IgnoreCurrent` and pass its result to `Check`:

```go
runOnce(check)
baseline := check.IgnoreCurrent()

runOnce(check)
report, err := check.Check(baseline)
```

## Options

- `WithExpected(pattern)` accepts retained objects whose field path or type name matches the
  pattern. A trailing `*` matches any suffix.
- `WithPruneType(pattern)` stops `Track` from descending into the matching type.
- `WithGCSettleTimeout(d)` sets how long `Check` waits for the collector.

`Check` fails if an expected pattern or a prune rule matches nothing.

`WriteHeapDiagnostics(dir)` writes a raw heap dump that can contain sensitive data.
