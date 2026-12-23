# optimize-test-sharding

The optimizer records median test durations from recent successful workflow
runs. It writes those durations in milliseconds as `tests` entries in
`test-shard.gen.yml`, next to the lane manifest. The timing format also supports
an `ms` entry for a whole package. For a lane with existing timings, the
optimizer replaces them only when the busiest shard improves by at least 5%.
It removes timings for lanes no longer in the manifest.

The optimizer selects packages from the reports using the manifest's
`packages` and `exclude` patterns. The [lane's split mode](../../README.md#lane-configuration)
determines how the optimizer scores a candidate plan. The plan schedules whole
packages and tests of split packages together. Whole packages run on their
owner, and individual tests in a split package run on their respective owners.

Runs can have variants, such as one set of shards per database. Each variant is read on its
own, and a unit's weight is its longest duration across variants (`-variant-weight=max`), so the
table balances the slowest variant, which sets the pace of the workflow. `-variant-weight=mean`
balances the average variant instead. On every run the optimizer logs, for each variant, how
much busier the busiest shard is than the mean under the table in force.

The shard count comes from the skip messages, so the optimizer does not read it from any
configuration.

The optimizer learns durations for tests that some shard reports skipping (`Skipping X in test shard
i/n`). Each duration comes from the shard that ran it. Tests that run on every shard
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
