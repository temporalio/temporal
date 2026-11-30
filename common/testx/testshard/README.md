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

Parallel suites need no call; see [the parallelsuite package](#parallelsuite-package).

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

Tests find the manifest by searching upward from their working directory, or at
`TESTSHARD_CONFIG_FILE`. Packages not in the manifest run in full.

## parallelsuite package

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

## Optimizer

The optimizer balances the median test durations of a lane's packages across its
shards, using recent successful runs of a workflow. It rewrites only `salt` and
keeps comments. Run it from the repository root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding -workflow run-tests.yml
```

It expects:

- JUnit reports that name the package by its Go import path in the suite name or
  testcase classname. Suffixes such as ` (retry 1)` and ` (final)` on test names
  are ignored.
- Artifact names of the form `<type>--<run>--<job>--<attempt>--<suffix>`, by default
  matching `junit-xml--*shard*--<lane>-test`, with a zero-based shard index. Only
  the latest attempt of each job is used, so reruns are not counted twice.

Flags:

- `-workflow` names the workflow whose successful runs are sampled. It is required.
- `-branch`, `-event`, `-days` and `-runs` choose the runs. The defaults are `main`,
  `push`, 7 days and 200 runs.
- `-lane` optimizes one lane instead of all.
- `-artifact-pattern` overrides the artifact pattern.
- `-file` overrides the configuration file.
- `-depth 1` shards at the top-level test; the default of 2 covers suite methods.
- `-require-all-shards` fails on incomplete uploads.
- `-skip-empty-runs` skips runs whose test matrix was skipped.

### GitHub Action

Workflows can run the optimizer with a composite action after checking out the
repository. It installs Go, runs the optimizer on the checkout, and can open a pull
request with the result. Pass a `GH_TOKEN` with Actions read access.

```yaml
- uses: temporalio/temporal/common/testx/.github/actions/optimize-test-sharding@<ref>
  with:
    workflow: run-tests.yml
    create-pr: "true"
    pr-auto-merge: squash
  env:
    GH_TOKEN: ${{ github.token }}
```

Inputs:

| Input | Default | Description |
|---|---|---|
| `workflow` | required | Workflow name or file to sample (`-workflow`). |
| `lane` | all lanes | Optimize only this lane (`-lane`). |
| `artifact-pattern` | `junit-xml--*shard*--<lane>-test` | Glob matching the JUnit artifacts (`-artifact-pattern`). |
| `extra-args` | none | Other optimizer flags, one per line. |
| `go-version-file` | `go.mod` | File in the checkout that sets the Go version. |
| `create-pr` | `false` | Push the changed configuration to a branch and open a pull request. The token needs to push and create pull requests. |
| `pr-branch` | `auto/optimize-test-sharding` | Branch for the pull request. An existing remote branch and its pull request are replaced. |
| `pr-title` | `Update test shard salt` | Commit message and pull request title. |
| `pr-body` | a generated note | Pull request description. |
| `pr-commit-user-name` | `github-actions[bot]` | Git author name for the commit. |
| `pr-commit-user-email` | the bot's noreply address | Git author email for the commit. |
| `pr-auto-merge` | off | `squash`, `merge` or `rebase`, to enable auto-merge with the same token. |
| `pr-approve-token` | none | Approve the pull request with this token. It must belong to a different identity than `GH_TOKEN`. |

Outputs:

| Output | Description |
|---|---|
| `file` | Path of the configuration file. |
| `changed` | `true` if any salt changed. |
| `pr_url` | URL of the pull request, if one was created. |
| `error` | The optimizer's last diagnostics if it failed, for a later `if: failure()` step. |
