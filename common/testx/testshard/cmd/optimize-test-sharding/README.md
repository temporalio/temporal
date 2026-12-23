# optimize-test-sharding

The optimizer writes median timings from recent successful workflow runs to
`test-shard.gen.yml`, next to the lane manifest. It records milliseconds as
`ms` for a whole package or `tests` for individual tests in a split package.

The optimizer expands the lane's package and exclusion patterns under its
build tags and keeps packages with test files. A package participates in
in-binary sharding when its test binary depends on `testshard`. For lanes
that can split packages, the optimizer runs participating packages in
[list mode](../../README.md#list-sharding-units) to discover the test units.

The timing format for each package follows the lane's
[split mode](../../README.md#lane-configuration).

- `none` records a whole-package timing.
- `all` records test timings. Every package must participate and report at
  least one unit in list mode.
- `auto` records test timings when the package participates, list mode finds
  units, and the package's duration reaches `-split-min-share` of the ideal
  shard load. The default is `0.25`. The ideal load is the sum of all package
  durations divided by the shard count. Other packages get whole-package timings.

A package absent from the sampled reports has no entry in the candidate
timings. The plan assigns units without timings by hash.

For each shard, the optimizer takes the longest attempt of each non-skipped
testcase. It sums those times across the shards of a variant to estimate
each package's duration. For listed tests, it uses the longest attempt of
the test, summing leaf subtests within an attempt when the parent has no
testcase. The variant weight defaults to the maximum across variants
(`-variant-weight=max`). Use `-variant-weight=mean` to balance the average
variant. The optimizer takes the median across sampled runs.

The optimizer compares the busiest shard under the current and candidate
plans. It uses the lane's split mode and the same duration observations for
both plans. It replaces existing lane timings when the busiest shard's load
decreases by at least 5%. It removes timings for lanes removed from the
manifest. For each variant, it logs the median ratio of the busiest shard
to the mean under the current plan.

## Command line

Run the optimizer from the repository root with an authenticated GitHub CLI.
Substitute your test tools module path for `example.com/testx`.

```sh
go run example.com/testx/testshard/cmd/optimize-test-sharding -workflow run-tests.yml
```

Use JUnit reports that name the package by its Go import path in the suite
name or testcase classname. Keep skipped testcases marked as skipped.
Attempt suffixes such as ` (retry 1)` and ` (final)` on testcase names are
ignored when matching test names.

Name artifacts `<type>--<run>--<job>--<attempt>--<suffix>` and include a
zero-based shard index in the suffix. The default pattern is
`junit-xml--*shard*--<lane>-test`. The optimizer uses the artifact names to
determine the shard count and reads only the latest artifact attempt
for each job.

Run with `-h` to list the flags.
