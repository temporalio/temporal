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

Parallel suites shard without calling it; see [Parallel suites](#parallel-suites).

## Lane configuration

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

## Parallel suites

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, it runs only the suite methods that hash to
the current shard, using their full test names and the salt of the package's lane.
A method's nested subtests stay with it. It finds the package from the test
binary's build information, and the manifest by searching upward from the test
working directory. Unlisted packages run in full. Set `TESTSHARD_CONFIG_FILE` to
use another file.

Other test runners can call `testshard.FromTestEnv()` or
`testshard.FromEnvForPackage(importPath)`.

## Optimizer

The optimizer balances the median test durations of a lane's packages across its
shards. It rewrites only `salt` and keeps comments. Run it from the repository
root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding -workflow run-tests.yml
```

JUnit reports must name the package by its Go import path in the suite name or
testcase classname. Artifact names default to `junit-xml--*shard*--<lane>-test`
and must contain a zero-based shard index. Useful flags:

- `-lane` optimizes one lane instead of all.
- `-artifact-pattern` overrides the artifact pattern.
- `-file` overrides the configuration file.
- `-depth 1` shards at the top-level test; the default of 2 covers suite methods.
- `-require-all-shards` fails on incomplete uploads.
- `-skip-empty-runs` skips runs whose test matrix was skipped.

GitHub Actions workflows can use the composite action after checking out the
repository. It installs Go from `go-version-file` (default `go.mod`) and updates
the configuration in the checkout. Pass a `GH_TOKEN` with Actions read access, and any other flags through `extra-args`,
one per line. The `file` and `changed` outputs report the configuration path and
whether any salt changed. Set `create-pr: "true"` to also push a branch and open a
pull request, configured by the `pr-*` inputs (the token needs to push and create
pull requests); the `pr_url` output holds its URL. Set `pr-auto-merge` to `squash`,
`merge` or `rebase` to enable auto-merge with the same token. Set `pr-approve-token`
to a token of a different identity to approve the pull request. If the optimizer
fails, the `error` output holds its last diagnostics for a later `if: failure()` step.

```yaml
- uses: temporalio/temporal/common/testx/.github/actions/optimize-test-sharding@<ref>
  with:
    workflow: run-tests.yml
    extra-args: |
      -event=merge_group
      -branch=
  env:
    GH_TOKEN: ${{ github.token }}
```
