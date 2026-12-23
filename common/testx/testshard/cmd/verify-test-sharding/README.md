# verify-test-sharding

The verifier checks that a CI run applied sharding, that each variant has the
expected shard reports, and that each sharding unit ran once on the reported
owner. It uses the latest artifact attempt for each shard job and checks each
variant independently.

From the repository root, run:

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding -lane functional -run 123456789
```

In GitHub Actions, `-run` defaults to `GITHUB_RUN_ID`. Set `GH_TOKEN` to a
token with Actions read access. The default artifact pattern is
`junit-xml--*shard*--<lane>-test`. Use `-artifact-pattern` to override it.

Before reading shard reports, the verifier expands the lane's `packages` and
`exclude` patterns using its optional [build tags](../../README.md#lane-configuration).
It builds the selected packages' test binaries and runs them in sequence from
their package directories in [list mode](../../README.md#list-sharding-units).
The binaries append test names to one temporary file. The verifier checks
those tests alongside tests found in sharding skip messages and reports
listed tests that are absent from all shard reports.

The runtime uses the manifest's `split` mode and the generated
[`ms` or `tests` timings](../../README.md#timings-and-ownership) to assign
ownership. Tests in a whole package share its owner. A split package assigns
each test independently. The verifier checks test-level evidence reported
by the dry run and the shard jobs. It expects the shard jobs to produce
sharding skip messages, including when they run whole packages.

`-list-timeout` sets the test timeout for each binary and defaults to 10
seconds. Compilation is outside the timeout. Setup before
`SkipUnlessInTestShard` counts against it. If a binary fails, the verifier
includes its output, including the names of any tests still running when a
timeout occurs.

Use `-list-only` to print the expected unit count and exit before reading
shard reports. Use `-expected <file>` to skip the dry run and supply a list of
expected units. Each line must contain a package import path and a full test
name separated by a tab.

For offline use, pass the extracted JUnit artifact directories for a single
variant, one directory per shard. The command reads XML files in those
directories and skips GitHub access.

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding \
  -lane functional -expected /tmp/units.tsv /tmp/shard0 /tmp/shard1
```

The command prints an OK summary or up to 50 sorted problems per variant. It
exits with status 1 if verification fails. Run with `-h` to list the flags.
