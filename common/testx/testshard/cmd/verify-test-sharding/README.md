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

For offline use, pass the extracted JUnit artifact directories for a single
variant, one directory per shard. The command reads XML files in those
directories and skips GitHub access:

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding \
  -lane functional /tmp/shard0 /tmp/shard1
```

The command prints an OK summary or up to 50 sorted problems per variant. It
exits with status 1 if verification fails. Run with `-h` to list the flags.
