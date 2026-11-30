# optimize-test-sharding

The optimizer balances the median test durations of a lane's packages across its
shards, using recent successful runs of a workflow. It rewrites only `salt` and
keeps comments.

## Command line

Run the optimizer from the repository root with an authenticated GitHub CLI:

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

## GitHub Action

Workflows can run the optimizer with the composite action in
[`.github/actions/optimize-test-sharding`](../../../.github/actions/optimize-test-sharding/action.yml)
after checking out the repository. It installs Go, runs the optimizer on the
checkout, and can open a pull request with the result. Pass a `GH_TOKEN` with
Actions read access.

```yaml
- uses: temporalio/temporal/common/testx/.github/actions/optimize-test-sharding@<ref>
  with:
    workflow: run-tests.yml
    create-pr: "true"
    pr-auto-merge: squash
  env:
    GH_TOKEN: ${{ github.token }}
```

`action.yml` documents the inputs and outputs.
