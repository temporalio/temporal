# testshard

`go.temporal.io/testx/testshard` distributes tests across CI jobs. Call it at the
start of a test, before expensive setup:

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

Use `WithTotalShardsEnv("CI_TOTAL_SHARDS")` and
`WithShardIndexEnv("CI_SHARD_INDEX")` to read different variables.

To shard a parallel suite, pass a configured shard to `RunInShard`:

```go
shard, err := testshard.FromEnv("my-suite")
require.NoError(t, err)
parallelsuite.RunInShard(t, shard, &MySuite{})
```

## Lane configuration

Projects with several Go test packages can describe their sharded CI lanes in
`.github/test-shard.yml`. A lane is a set of packages that run in the same shard
jobs, so they share a shard count and a salt:

```yaml
lanes:
  functional:
    shards: 5
    salt: -salt-2827
    packages:
      - example.com/project/tests
  integration:
    shards: 3
    salt: -salt-1041
    packages:
      - example.com/project/one
      - example.com/project/two
```

A package belongs to at most one lane. CI workflows read `shards` from the file
so the count lives in one place. The optimizer rewrites only `salt` and keeps
comments, so comments are safe to add.

With the shard count and index set, `parallelsuite.Run` automatically shards suites
in packages listed in the file. It gets the import path from the test binary's
build information and searches upward from the test working directory for the
file. Packages absent from the file run in full. Set `TESTSHARD_CONFIG_FILE` to
use another file.

For other test runners, use `testshard.FromTestEnv()` to apply the same convention,
or `testshard.FromEnvForPackage(importPath)` to select a package explicitly.

The optimizer balances the combined test durations of a lane's packages across its shards.

Run the optimizer from the repository root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding \
  -workflow run-tests.yml
```

JUnit reports must identify the package by its Go import path in the suite name
or testcase classname. The optimizer samples recent successful workflow runs
and uses median durations. It optimizes every lane, or one with `-lane`. Artifacts default to the
pattern `junit-xml--*shard*--<lane>-test`; override it with `-artifact-pattern`. Use `-file` to override the configuration file,
and `-depth 1` for packages that shard at the top-level test. Suite methods use
the default depth of two. If your workflow uploads one artifact per shard, use
`-require-all-shards` to fail on incomplete uploads. Artifact names must contain
a zero-based shard index, such as `junit-shard0` or `integration-junit-0`.
Use `-skip-empty-runs` if some successful runs skip the entire test matrix.

GitHub Actions workflows can use the composite action below after checking out
the repository and setting up Go. Pass a `GH_TOKEN` with Actions read access.
The action updates the sharding configuration in the checkout.

```yaml
- uses: temporalio/temporal/common/testx/.github/actions/optimize-test-sharding@<ref>
  with:
    workflow: run-tests.yml
  env:
    GH_TOKEN: ${{ github.token }}
```

Pass optional CLI flags through `extra-args`, one argument per line. For example,
use `-group=integration` to select a group or `-event=merge_group` and `-branch=`
to sample merge-queue runs.
