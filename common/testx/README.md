# go.temporal.io/testx

Collection of general-purpose Go test helpers.

- `await`: context-bounded polling assertions and channel operations.
- `failpoint`: change the behavior of code under test at named points; see
  [failpoint/README.md](failpoint/README.md).
- `failpointlint`: checks that failpoint calls are guarded by a nil check on the registry. Run it directly or as a `golangci-lint` plugin.
- `freeport`: reserve available ports for tests.
- `github`: GitHub Actions run and artifact helpers for CI tools, built on the `gh` CLI and REST API.
- [`objectleak`](objectleak/README.md): detect objects that a test leaves reachable after GC, with the path that retains them.
- `junit`: read and write JUnit XML reports.
- `parallelsuite`: isolated parallel test suites with fail-fast assertions.
- `parallelsuitelint`: a linter that checks idiomatic use of parallelsuite.
- [`protorequire`](protorequire/README.md): compare protobuf messages in tests by content, with readable diffs.
- `softassert`: log failed invariants without stopping execution.
- `testcontext`: shared test contexts with deadlines and decorators.
- `testhooks`: typed, scoped hooks enabled with `-tags test_dep`.
- `testlogger`: backend-independent test logging with expectations, captures, and failure diagnostics.
- [`testrunner`](testrunner/README.md): runs `go test` through gotestsum with retries, and writes crash reports and test summaries.
