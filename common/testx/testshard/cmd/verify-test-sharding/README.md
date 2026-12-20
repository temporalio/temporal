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

By default, sharding skip messages define the units to check. Use
`-expected <file>` to also check units from [testshard list mode](../../README.md#list-sharding-units).
To produce that file, run the same test binary as the shard jobs with
`TESTSHARD_LIST_FILE` set and both shard variables unset. Each binary lists its
units in a single process, and a unit only appears if it reaches
`SkipUnlessInTestShard`. Setup before the call counts against the dry-run
timeout. Build the binary separately so compilation stays outside that budget.

The verifier checks listed units in the selected lane's packages and reports
any that are absent from all shard reports.

For offline use, pass the extracted JUnit artifact directories for a single
variant, one directory per shard. The command reads XML files in those
directories and skips GitHub access:

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding \
  -lane functional -expected /tmp/units.tsv /tmp/shard0 /tmp/shard1
```

The command prints an OK summary or up to 50 sorted problems per variant. It
exits with status 1 if verification fails. Run with `-h` to list the flags.
