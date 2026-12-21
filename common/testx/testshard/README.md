# testshard

`go.temporal.io/testx/testshard` distributes tests across CI jobs. Tests with a
recorded duration are assigned by longest-processing-time scheduling, which
balances the shards. Other tests are spread by hashing their name.
[Use it](#use) in tests, and [optimize](#optimize) the timings from recent CI runs.

## Use

### Shard a test

Call `SkipUnlessInTestShard` at the start of a test, before expensive setup. It uses the
timings of the lane that owns the test's package:

```go
testshard.SkipUnlessInTestShard(t)
```

Run each shard in a separate job, using the same total and a different index:

```sh
TESTSHARD_COUNT=4 TESTSHARD_INDEX=0 go test ./...
```

Run indices `0` through `3` for this example. If either variable is empty, all
tests run. Selected tests and their nested subtests stay on the same shard. A subtest is recognized
by its name starting with its parent's, so a sibling whose name contains a `/` can be
mistaken for a subtest of another sibling; avoid `/` in the names that you pass to `t.Run`.

Parallel suites need no call; see [the parallelsuite package](#parallelsuite-package).

### List sharding units

Set `TESTSHARD_LIST_FILE` to an output path and leave `TESTSHARD_COUNT` and
`TESTSHARD_INDEX` unset. For packages in the manifest,
`SkipUnlessInTestShard` appends the package import path and full test name
as a tab-separated line, then skips the test. The outermost call defines the
unit because skipping the test also skips its subtests. Packages outside the
manifest run normally.

The verifier builds each package's test binary with the lane's build tags and
runs it from the package directory. The binaries run in sequence and append
to the same temporary file. The verifier deduplicates entries. To print the
unit count, run the following command from the Temporal repository root.

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding -lane functional -list-only
```

A unit appears in the file only if the test reaches `SkipUnlessInTestShard`.
Setup before that call counts against `-list-timeout`, which defaults to 10
seconds per binary. The timeout excludes compilation.

### Lane configuration

Describe sharded CI lanes in `.github/test-shard.yml`. A lane is a set of
packages that share one timings table. A package belongs to at most one lane. The CI
workflow decides how many shard jobs run and sets `TESTSHARD_COUNT` for each:

```yaml
lanes:
  functional:
    tags: [disable_grpc_modules, test_dep]
    packages:
      - example.com/project/tests
```

The optional `tags` list specifies the Go build tags for the verifier's dry run.
Use the same tags as the lane's CI test jobs. Tags must be unique, non-empty
strings without whitespace or commas.

In sharding and list modes, tests search upward from their working directory for
the manifest. Set `TESTSHARD_CONFIG_FILE` to use a specific path. If the search
finds no manifest or the file at the explicit path is missing, the tests fail.
Packages outside the manifest run in full.

### Timings

The sibling file `.github/test-shard.gen.yml` maps each package to the typical
duration in milliseconds of its sharding units. It is generated; do not edit it:

```yaml
lanes:
  functional:
    example.com/project/tests:
      TestMySuite/TestSlow: 17355
```

Every shard computes the same assignment from this file: units in descending
duration go to the least loaded shard, with ties broken by package, full test
name, and shard index. Weights must be positive.

### Seeding a new lane

1. Add the lane and its packages to `test-shard.yml`. Set `TESTSHARD_COUNT` and
   `TESTSHARD_INDEX` in CI.
2. While the timings file is absent, the first runs shard tests by hashing their
   full names and write the usual skip messages to the JUnit reports.
3. Run `optimize-test-sharding` after the workflow has recent successful runs.
   Commit the generated `test-shard.gen.yml`.
4. Subsequent runs use the timings to balance the lane. With more than one
   shard, a lane missing timings from an existing file is an error.

### parallelsuite package

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, it runs only the suite methods assigned to
the current shard. The assignment uses the timing recorded for each method's
full test name in the package's lane. Methods without a timing are assigned by
hashing their full test names. Subtests stay with their method.

For tests outside `parallelsuite`, call `testshard.SkipUnlessInTestShard(t)`.

## Optimize

The [`optimize-test-sharding`](cmd/optimize-test-sharding/README.md) command regenerates
the timings from the test durations of recent CI runs.

## Verify

After the shard jobs succeed, the
[`verify-test-sharding`](cmd/verify-test-sharding/README.md) command checks their JUnit
reports independently for each variant, such as each database. It reports three
kinds of problems:

- A shard has no sharding skip messages for any package in the lane. Check that
  the workflow sets `TESTSHARD_COUNT` and `TESTSHARD_INDEX` and that the tests honor
  them.
- The skip messages disagree about the shard count, or the reports have missing,
  duplicate, or inconsistent shard indexes.
- A unit runs on zero or multiple shards, or a skip message names an owner that
  did not run the unit. The verifier checks units found in sharding skip
  messages and units from the dry run. Use `-expected <file>` to read a
  previously generated unit list in place of the dry run. Retries count once
  per shard. A regular test skip counts as evidence that the shard selected
  the test.

To check a run offline, download and extract each shard's JUnit artifact for one
variant into a separate directory. From the repository root, pass one directory
per shard:

```sh
go run go.temporal.io/testx/testshard/cmd/verify-test-sharding \
  -file .github/test-shard.yml -lane functional /tmp/shard0 /tmp/shard1
```
