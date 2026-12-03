# testshard

`go.temporal.io/testx/testshard` distributes tests across CI jobs. Tests with a
recorded duration are assigned by longest-processing-time scheduling, which
balances the shards. Other tests are spread by hashing their name with a salt.
[Use it](#use) in tests, and [optimize](#optimize) the timings from recent CI runs.

## Use

### Shard a test

Call `SkipUnlessInShard` at the start of a test, before expensive setup:

```go
testshard.SkipUnlessInShard(t, "my-suite")
```

Run each shard in a separate job, using the same total and a different index:

```sh
TESTSHARD_COUNT=4 TESTSHARD_INDEX=0 go test ./...
```

Run indices `0` through `3` for this example. If either variable is empty, all
tests run. Sharded runs require a non-empty salt for the hash fallback. Selected tests and their
nested subtests stay on the same shard.

Parallel suites need no call; see [the parallelsuite package](#parallelsuite-package).

### Lane configuration

Describe sharded CI lanes in `.github/test-shard.yml`. A lane is a set of
packages that run in the same shard jobs, so they share a shard count and a salt.
A package belongs to at most one lane. The salt spreads tests that have no recorded
duration yet:

```yaml
lanes:
  functional:
    shards: 5 # CI workflows read the shard count from here.
    salt: -salt-2827
    packages:
      - example.com/project/tests
```

Tests find the manifest by searching upward from their working directory, or at
`TESTSHARD_CONFIG_FILE`. Packages not in the manifest run in full.

### Timings

The sibling file `.github/test-shard-timings.yml` maps each package to the typical
duration in milliseconds of its sharding units. It is generated; do not edit it:

```yaml
lanes:
  functional:
    example.com/project/tests:
      TestMySuite/TestSlow: 17355
```

Every shard computes the same assignment from this file: units in descending
duration go to the least loaded shard, with ties broken by name and index. A missing
file means every test is hashed.

### parallelsuite package

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, it runs only the suite methods that hash to
the current shard, using the timings and salt of the package's lane. Subtests stay
with their method.

Tests that don't use `parallelsuite` can call `testshard.SkipUnlessInTestShard(t)`,
`testshard.FromTestEnv()`, or `testshard.FromEnvForPackage(importPath)`.

## Optimize

The [`optimize-test-sharding`](cmd/optimize-test-sharding/README.md) command regenerates
the timings from the test durations of recent CI runs. It also runs as a GitHub Action
that can open a pull request with the result.
