# testshard

The `testshard` package distributes Go packages and tests across CI jobs.
One longest-processing-time schedule balances timed whole packages and
timed tests from split packages. Units without timings use a hash.

## Use

### Shard a test

Call `SkipUnlessInTestShard` at the start of a test, before expensive setup. It uses the
plan of the lane that owns the test's package.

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

The optimizer and verifier resolve packages with test files using the lane's
build tags, package patterns, and exclusions. A package participates in
in-binary sharding when its test binary depends on `testshard`. List mode
runs selected participating packages in one `go test` invocation. Each
binary runs from its package directory and appends to the same temporary
file. The commands deduplicate entries.

To print the expected unit count, run the following command from the
repository root. In these examples, substitute your test tools module path
for `example.com/testx`.

```sh
go run example.com/testx/testshard/cmd/verify-test-sharding -lane functional -list-only
```

A unit appears in the file only if the test reaches `SkipUnlessInTestShard`.
Setup before that call counts against `-list-timeout`, which defaults to 10
seconds per binary. The timeout excludes compilation.

### Lane configuration

Describe sharded CI lanes in `.github/test-shard.yml`. A lane groups packages
that share a shard count and timing table. Configure the shard count in CI.

```yaml
lanes:
  oss:
    tags: [test_dep]
    packages:
      - example.com/project/...
    exclude:
      - example.com/project/e2e/...
    split: auto
```

Use exact import paths in `packages` and the optional `exclude` list. A
pattern ending in `/...` matches the prefix package and all descendants.
Use a bare `...` to match any package. A package that matches an inclusion
and no exclusion belongs to that lane. Looking up a package that belongs
to multiple lanes returns an error. Packages outside all lanes run in full.

Set `tags` to the build tags used by the lane's CI test jobs. The package
lister, optimizer, and verifier use these tags. Tags must be unique,
non-empty strings without whitespace or commas.

The optional `split` field controls the sharding unit:

- `auto` (default) splits packages with a `tests` timing entry. Other
  packages run as whole units.
- `all` splits every package into individual tests and requires every
  package with tests to participate in in-binary sharding.
- `none` schedules every package as a whole unit. If a package has test
  timings, the plan uses their sum as its weight.

In sharding and list modes, tests search upward from their working directory for
the manifest. Set `TESTSHARD_CONFIG_FILE` to use a specific path. If the search
finds no manifest or the file at the explicit path is missing, the tests fail.

### Timings and ownership

The optimizer writes `.github/test-shard.gen.yml` next to the manifest. Each
package entry has exactly one of `ms` or `tests`. All recorded durations are
positive integers in milliseconds.

```yaml
lanes:
  oss:
    example.com/project/catalog:
      ms: 637000
    example.com/project/internal/cli:
      tests:
        TestSuite/TestSlow: 17355
```

The plan schedules all timed units together, heaviest first. It places each
unit on the least-loaded shard. It breaks ties by package path, full test name,
and lowest shard index. Each whole package runs on a single shard. Each split
package can run on all shards, and its test binary skips tests owned by other
shards. A unit without a usable timing goes to a shard by hashing the import
path for a whole package or the full test name for a split package. For
`split: all`, an `ms` entry contributes an evenly spread estimate when
calculating shard loads.

### List packages for a shard

Run `list-shard-packages` from the repository root to print the sorted package
paths for a lane and shard. It runs `go list` with the lane's tags and
patterns, removes excluded packages and packages without test files, and
prints every split package plus whole packages owned by the shard.

Use `-lane` to select the lane. By default the command reads
`TESTSHARD_INDEX` and `TESTSHARD_COUNT`. Override them with `-index` and
`-count`. The index starts at zero. Use `-file` to override the manifest path.

In a Makefile, check the package lister's status before passing its result
to `go test`. The lister exits with status 3 and emits no package paths for
an empty shard. Passing an empty argument list to `go test` would run tests
in the current directory.

```makefile
test-shard:
	packages=$$(go run example.com/testx/testshard/cmd/list-shard-packages -lane oss) && \
	  go test -tags test_dep $$packages
```

### Seeding a new lane

1. Add the lane and its packages to `test-shard.yml`. Set `TESTSHARD_COUNT` and
   `TESTSHARD_INDEX` in CI.
2. When the timings file is absent, the runtime prints a notice for a
   multi-shard lane. Whole packages are assigned by hashing their paths.
   With `split: all`, the runtime hashes test names so the shard reports can
   supply timings for individual tests.
3. Run `optimize-test-sharding` after the workflow has recent successful runs.
   Commit the generated `test-shard.gen.yml`.
4. Subsequent runs use the timings to balance the lane. For `split: all` with
   multiple shards, an existing file with no timings for the lane is an error.

### parallelsuite package

`parallelsuite.Run` shards suites without further configuration:

```go
func TestMySuite(t *testing.T) {
	parallelsuite.Run(t, &MySuite{})
}
```

With the shard count and index set, the suite runs methods owned by the current
shard. Methods in a split package use their full test names. Methods in a whole
package follow the package's owner. Subtests stay with their method.

For tests outside `parallelsuite`, call `testshard.SkipUnlessInTestShard(t)`.

## Optimize

The [`optimize-test-sharding`](cmd/optimize-test-sharding/README.md) command regenerates
the timings from the test durations of recent CI runs. In `auto` mode, the
optimizer splits a participating package when list mode finds units and the
package's duration reaches `-split-min-share` of the ideal shard load. The
default share is `0.25`. The ideal load is the total package duration divided
by the number of shards. Other packages receive whole-package timings.

## Verify

After the shard jobs succeed, the
[`verify-test-sharding`](cmd/verify-test-sharding/README.md) command checks their JUnit
reports independently for each variant, such as each database.

- Every whole package with test files must appear on exactly one shard.
  A regular test skip counts as evidence the shard selected the package.
- A split test must run on exactly one shard and on any owner named in its
  skip messages. The verifier checks listed units and units reported in
  sharding skip messages. Use `-expected <file>` to supply a saved unit list
  in place of list mode. Retries count once per shard.
- Shard indexes must be unique and complete. The verifier reads the indexes
  and totals from sharding skip messages when the lane has a participating
  package. For a lane made entirely of non-participating packages, it reads
  the indexes from artifact names such as `shard0`.

To check a run offline, download and extract each shard's JUnit artifact for one
variant into a separate directory. From the repository root, pass one directory
per shard:

```sh
go run example.com/testx/testshard/cmd/verify-test-sharding \
  -file .github/test-shard.yml -lane functional /tmp/shard0 /tmp/shard1
```
