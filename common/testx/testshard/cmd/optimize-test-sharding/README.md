# optimize-test-sharding

The optimizer records the median duration of each sharding unit of a lane's packages,
using recent successful runs of a workflow. It writes `test-shard.gen.yml` next to
the lane manifest. The runtime assigns units to shards from that table. For a
lane with existing timings, the optimizer replaces them only when the busiest
shard improves by at least 5%. It removes timings for lanes no longer in the
manifest.

Runs can have variants, such as one set of shards per database. Each variant is read on its
own, and a unit's weight is its longest duration across variants (`-variant-weight=max`), so the
table balances the slowest variant, which sets the pace of the workflow. `-variant-weight=mean`
balances the average variant instead. On every run the optimizer logs, for each variant, how
much busier the busiest shard is than the mean under the table in force.

The shard count comes from the skip messages, so the optimizer does not read it from any
configuration.

A sharding unit is a test that some shard reports skipping (`Skipping X in test shard
i/n`). Its duration comes from the shard that ran it. Tests that run on every shard
are not units.

## Command line

Run the optimizer from the repository root with an authenticated GitHub CLI:

```sh
go run go.temporal.io/testx/testshard/cmd/optimize-test-sharding -workflow run-tests.yml
```

It expects:

- JUnit reports that keep skipped tests and their skip messages, which read `Skipping <test> in test shard <i>/<n> (it runs in <j>)`, and that name the package by its Go import path in the suite name or
  testcase classname. Suffixes such as ` (retry 1)` and ` (final)` on test names
  are ignored.
- Artifact names of the form `<type>--<run>--<job>--<attempt>--<suffix>`, by default
  matching `junit-xml--*shard*--<lane>-test`, with a zero-based shard index. Only
  the latest attempt of each job is used, so reruns are not counted twice.

The flags are defined in [`main.go`](main.go); run the command with `-h` to list them.
