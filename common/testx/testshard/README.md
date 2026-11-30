# testshard

`go.temporal.io/testx/testshard` distributes tests across CI jobs: each test's full
name is hashed with a salt to pick its shard. [Use it](#use) in tests, and
[optimize](#optimize) the salts from recent CI timings.

## Use

### Shard a test

Call `SkipUnlessInShard` at the start of a test, before expensive setup:

```go
testshard.SkipUnlessInShard(t, "my-suite")
```

Run each shard in a separate job, using the same salt and total and a different
index:

```sh
TESTSHARD_COUNT=4 TESTSHARD_INDEX=0 go test ./...
```

Run indices `0` through `3` for this example. If either variable is empty, all
tests run. Sharded runs require a non-empty salt. Selected tests and their
nested subtests stay on the same shard.

Parallel suites need no call; see [the parallelsuite package](#parallelsuite-package).

### Lane configuration

Describe sharded CI lanes in `.github/test-shard.yml`. A lane is a set of
packages that run in the same shard jobs, so they share a shard count and a salt.
A package belongs to at most one lane:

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

### parallelsuite package

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, it runs only the suite methods that hash to
the current shard, using the salt of the package's lane. Subtests stay with their
method.

Tests that don't use `parallelsuite` can call `testshard.SkipUnlessInTestShard(t)`,
`testshard.FromTestEnv()`, or `testshard.FromEnvForPackage(importPath)`.

## Optimize

The [`optimize-test-sharding`](cmd/optimize-test-sharding/README.md) command rebalances
the salts from the test durations of recent CI runs. It also runs as a GitHub Action
that can open a pull request with the result.
