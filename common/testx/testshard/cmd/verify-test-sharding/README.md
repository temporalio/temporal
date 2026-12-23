# verify-test-sharding

The verifier uses the latest artifact attempt for each shard job and checks
each variant independently.

From the repository root, run the following command. Substitute your test
tools module path for `example.com/testx`.

```sh
go run example.com/testx/testshard/cmd/verify-test-sharding -lane functional -run 123456789
```

In GitHub Actions, `-run` defaults to `GITHUB_RUN_ID`. Set `GH_TOKEN` to a
token with Actions read access. The default artifact pattern is
`junit-xml--*shard*--<lane>-test`. Use `-artifact-pattern` to override it.

The verifier expands the lane's package and exclusion patterns under its
[build tags](../../README.md#lane-configuration) and keeps packages with
test files. It uses the lane's split mode and generated timings to determine
which packages are split. A package participates in in-binary sharding
when its test binary depends on `testshard`. The verifier runs participating
split packages in [list mode](../../README.md#list-sharding-units) to discover
their test units.

- A whole package must appear on exactly one shard. A testcase counts as
  evidence of ownership when it ran or recorded a regular test skip.
- Each test unit in a split package must run once and on any owner named in
  a sharding skip message. The verifier checks listed units and units reported
  in sharding skip messages. Retries count once per shard.
- When a lane includes a participating package, every shard must emit a
  sharding skip message. The verifier checks the shard indexes and totals
  in those messages. For a lane made entirely of non-participating packages,
  the verifier reads the zero-based index from the artifact name, for example
  `shard0`, and checks the indexes against the number of reports.

`-list-timeout` sets the test timeout per binary and defaults to 10 seconds.
Compilation is outside the timeout. Setup before `SkipUnlessInTestShard`
counts against it. If a binary fails, the verifier includes its output,
including the names of any tests still running when a timeout occurs.

Use `-list-only` to print the expected unit count and exit before reading
shard reports. Use `-expected <file>` to skip list mode and supply test
units for split packages. Each line contains a package import path and a
full test name separated by a tab. The verifier still resolves lane packages
and checks whole packages.

To verify reports offline, pass one extracted JUnit artifact directory per
shard of a variant. Use directories named after the artifacts when indexes
come from artifact names. The following command uses a saved list of units.

```sh
go run example.com/testx/testshard/cmd/verify-test-sharding \
  -lane functional -expected /tmp/units.tsv /tmp/shard0 /tmp/shard1
```

The command prints an OK summary or up to 50 sorted problems per variant. It
exits with status 1 if verification fails. Run with `-h` to list the flags.
