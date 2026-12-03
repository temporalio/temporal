# go.temporal.io/testx

Collection of general-purpose Go test helpers.

- `await`: context-bounded polling assertions and channel operations.
- `freeport`: reserve available ports for tests.
- `github`: GitHub Actions run and artifact helpers for CI tools, built on the `gh` CLI and REST API.
- `objectleak`: report objects that stay reachable from chosen roots after a test, with a baseline for the ones that existed before.
- `junit`: read and write JUnit XML reports.
- `parallelsuite`: isolated parallel test suites with fail-fast assertions.
- `parallelsuitelint`: checks Go tests for correct `parallelsuite` usage. Run it directly or as a `golangci-lint` plugin.
- `softassert`: log failed invariants without stopping execution.
- `testcontext`: shared test contexts with deadlines and decorators.
- `testhooks`: typed, scoped hooks enabled with `-tags test_dep`.
- `testlogger`: backend-independent test logging with expectations, captures, and failure diagnostics.
- [`testrunner`](testrunner/README.md): runs `go test` through gotestsum with retries, and writes crash reports and test summaries.
