# objectleak

Package objectleak finds objects that a test leaves reachable after garbage collection. For
each one it reports the field path through which the object is still held.

This tutorial builds a leak check step by step, starting from a program that leaks.

## A leaking program

A server hands out connections and is supposed to release them when it shuts down. A bug
keeps one connection in a package-level registry:

```go
type conn struct {
	id  int
	buf [128]byte
}

type server struct {
	conns []*conn
}

var registry []*conn

func (s *server) accept(id int) {
	c := &conn{id: id}
	s.conns = append(s.conns, c)
	if id == 1 {
		registry = append(registry, c) // The bug: the registry is never cleared.
	}
}
```

## Track and check

Create a checker and pass `Track` the values that should be released. `Track` walks every
value reachable from its argument and remembers the pointers it finds. After the test drops
its own references, `Check` runs the garbage collector and reports what is still reachable.

```go
func TestServerReleasesConnections(t *testing.T) {
	check, err := objectleak.NewObjectLeakCheck()
	require.NoError(t, err)

	s := &server{}
	s.accept(0)
	s.accept(1)
	check.Track(s)

	s = nil // Drop the test's own reference.

	report, err := check.Check(objectleak.Baseline{})
	require.NoError(t, err, report)
}
```

The test fails, and the report names the connection that the registry holds:

```
object leak report

tracked root objects: 1
retained paths: 1 total, 0 baseline, 0 expected, 1 unexpected
retained objects: 1 total, 0 baseline, 0 expected, 1 unexpected

unexpected retained objects:
  1 object: conns[*] (*objectleak_test.conn)
    addresses: [0xc00001c0b0]
```

The path `conns[*]` is the field path from the tracked value to the leaked object. Fixing the
bug makes the test pass.

`Check` returns the report whether or not it finds a problem. It waits for the collector to
settle, which can take up to the settle timeout, 10 seconds by default.

## Ignore objects that were already there

Some objects stay alive for the whole process, such as caches that are filled on first use.
They would be reported on every run, so a check should not count them. Run the code once to
warm it up, then call `IgnoreCurrent`. It records the objects that are still alive and
resets the tracked values. Pass the result to `Check`:

```go
check, err := objectleak.NewObjectLeakCheck()
require.NoError(t, err)

runOnce(check) // Warm up; tracks the values it creates.
baseline := check.IgnoreCurrent()

runOnce(check) // The run under test.
report, err := check.Check(baseline)
require.NoError(t, err, report)
```

Objects in the baseline are counted in the report but never cause a failure.

## Accept known retention

Some retention is intended. Options passed to `NewObjectLeakCheck` describe it:

- `WithExpected(pattern)` accepts retained objects whose field path or type name matches
  the pattern. A trailing `*` matches any suffix.
- `WithPruneType(pattern)` stops `Track` from descending into values of the matching type.
  Use it for large library structures that are not the subject of the test.
- `WithGCSettleTimeout(d)` sets how long `Check` waits for the collector to settle.

```go
check, err := objectleak.NewObjectLeakCheck(
	objectleak.WithExpected("conns[*]"),
	objectleak.WithPruneType("net/http.*"),
)
```

`Check` fails if an expected pattern or a prune rule matches nothing, so that patterns do not
outlive the code they describe.

## Investigate a failure

`WriteHeapDiagnostics(dir)` writes a raw heap dump, `heap.dump`, to dir. The dump can
contain sensitive data, so do not upload it from CI without checking its contents first.
