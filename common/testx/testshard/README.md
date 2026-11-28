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

By default, `parallelsuite.Run` ignores the shard environment. To opt a whole
test binary into sharding, call `parallelsuite.ConfigureSharding` during package
initialization.

## Package sharding configuration

Projects with several Go test packages can keep their salts in
`.github/test-shard.json`:

```json
{
  "packages": {
    "example.com/project/tests": {
      "salt": "-salt-2827"
    }
  }
}
```

Use `testshard.FromEnvForPackage("example.com/project/tests")` at test startup.
It looks up the exact import path once per call and searches upward from the
test working directory. Set `TESTSHARD_CONFIG_FILE` to use another file. If the
shard count and index are set, a missing package or file is a configuration error.

Packages that run in the same shard jobs can share a salt:

```json
{
  "packages": {
    "example.com/project/one": {"group": "integration"},
    "example.com/project/two": {"group": "integration"}
  },
  "groups": {
    "integration": {"salt": "-salt-2827"}
  }
}
```

Each package still calls `FromEnvForPackage` with its own import path. The
optimizer balances the combined test durations across the group's shards.

Run the optimizer from the repository root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding \
  -workflow run-tests.yml -artifact-pattern 'junit-xml-*' -shards 5
```

JUnit reports must identify the package by its Go import path in the suite name
or testcase classname. The optimizer samples recent successful workflow runs,
and uses median durations. Use `-package` to select an ungrouped package or
`-group` to select a group. Use `-file` to override the configuration file,
and `-depth 1` for packages that shard at the top-level test. Suite methods use
the default depth of two. If your workflow uploads one artifact per shard, use
`-require-all-shards` to fail on incomplete uploads. Use `-skip-empty-runs`
if some successful runs skip the entire test matrix.

GitHub Actions workflows can use the composite action below after checking out
the repository and setting up Go. Pass a `GH_TOKEN` with Actions read access.
The action updates the sharding configuration in the checkout.

```yaml
- uses: temporalio/temporal/.github/actions/optimize-test-sharding@<ref>
  with:
    workflow: run-tests.yml
    artifact-pattern: 'junit-xml-*'
    shards: '5'
  env:
    GH_TOKEN: ${{ github.token }}
```
