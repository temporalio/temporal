# testshard

`go.temporal.io/testx/testshard` distributes tests across CI jobs. Tests with a
recorded duration are assigned by longest-processing-time scheduling, which
balances the shards. Other tests are spread by hashing their name.
[Use it](#use) in tests, and [optimize](#optimize) the timings from recent CI runs.

## Use

### Shard a test

Call `SkipUnlessInTestShard` at the start of a test, before expensive setup. It uses the
timings of the lane that owns the test's package:

```go
testshard.SkipUnlessInTestShard(t)
```

Run each shard in a separate job, using the same total and a different index:

```sh
TESTSHARD_COUNT=4 TESTSHARD_INDEX=0 go test ./...
```

Run indices `0` through `3` for this example. If either variable is empty, all
tests run. Selected tests and their nested subtests stay on the same shard. A subtest is recognized
by its name starting with its parent's, so a sibling whose name contains a `/` can be
mistaken for a subtest of another sibling; avoid `/` in the names that you pass to `t.Run`.

Parallel suites need no call; see [the parallelsuite package](#parallelsuite-package).

### Lane configuration

Describe sharded CI lanes in `.github/test-shard.yml`. A lane is a set of
packages that share one timings table. A package belongs to at most one lane. The CI
workflow decides how many shard jobs run and sets `TESTSHARD_COUNT` for each:

```yaml
lanes:
  functional:
    packages:
      - example.com/project/tests
```

When sharding is requested, tests search upward from their working directory for
the manifest. Set `TESTSHARD_CONFIG_FILE` to use a specific path. If the search
finds no manifest, sharding is disabled and the test binary prints one warning
to standard error. A missing file at an explicit path is an error. Packages
outside the manifest run in full.

### Timings

The sibling file `.github/test-shard.gen.yml` maps each package to the typical
duration in milliseconds of its sharding units. It is generated; do not edit it:

```yaml
lanes:
  functional:
    example.com/project/tests:
      TestMySuite/TestSlow: 17355
```

Every shard computes the same assignment from this file: units in descending
duration go to the least loaded shard, with ties broken by package, full test
name, and shard index. Weights must be positive. A lane that runs on more than
one shard must have timings. A missing file or a lane without entries is an
error, so every shard uses the same assignments.

### parallelsuite package

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, it runs only the suite methods assigned to
the current shard. The assignment uses the timing recorded for each method's
full test name in the package's lane. Methods without a timing are assigned by
hashing their full test names. Subtests stay with their method.

For tests outside `parallelsuite`, call `testshard.SkipUnlessInTestShard(t)`.

## Optimize

The [`optimize-test-sharding`](cmd/optimize-test-sharding/README.md) command regenerates
the timings from the test durations of recent CI runs.
