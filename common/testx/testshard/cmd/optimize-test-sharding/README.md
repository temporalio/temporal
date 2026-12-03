# optimize-test-sharding

The optimizer records the median duration of each sharding unit of a lane's packages,
using recent successful runs of a workflow. It writes `test-shard-timings.yml` next to
the lane manifest. The runtime assigns units to shards from that table, so the
optimizer only updates the file when the busiest shard improves by at least 5%.

A sharding unit is a test that some shard reports skipping (`Skipping X in test shard
i/n`). Its duration comes from the shard that ran it. Tests that run on every shard
are not units.

## Command line

Run the optimizer from the repository root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding -workflow run-tests.yml
```

It expects:

- JUnit reports that keep skipped tests and their skip messages, and that name the package by its Go import path in the suite name or
  testcase classname. Suffixes such as ` (retry 1)` and ` (final)` on test names
  are ignored.
- Artifact names of the form `<type>--<run>--<job>--<attempt>--<suffix>`, by default
  matching `junit-xml--*shard*--<lane>-test`, with a zero-based shard index. Only
  the latest attempt of each job is used, so reruns are not counted twice.

The flags are defined in [`main.go`](main.go); run the command with `-h` to list them.

## GitHub Action

Workflows can run the optimizer with the
[`optimize-test-sharding` action](https://github.com/temporalio/public-actions/tree/main/golang/optimize-test-sharding)
in `temporalio/public-actions`. It installs the optimizer from this module, runs it
on the checkout, and can open a pull request with the result.

```yaml
- uses: temporalio/public-actions/golang/optimize-test-sharding@main
  with:
    workflow: run-tests.yml
    create-pr: "true"
    pr-auto-merge: squash
  env:
    GH_TOKEN: ${{ github.token }}
```
