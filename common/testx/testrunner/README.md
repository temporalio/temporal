# testrunner

`test-runner` wraps [gotestsum](https://github.com/gotestyourself/gotestsum) for CI. It
retries failed tests, merges the attempts into one JUnit report, stops hung runs,
highlights data races and panics, and summarizes failures for a pull request.

This tutorial builds a CI test step one feature at a time. Every command was run
against a small module with one flaky test, and the output below is real.

## Before you start

You need Go and `gotestsum`:

```sh
go install gotest.tools/gotestsum@latest
go install go.temporal.io/testx/testrunner/cmd/test-runner@latest
```

Inside the Temporal server repository, `make` builds the runner into `.bin/test-runner`
and the `*-coverage` targets run it for you.

## 1. Run tests with retries

Create a test that fails the first time it runs:

```go
func TestFlaky(t *testing.T) {
	if _, err := os.Stat(".flaky-seen"); err != nil {
		_ = os.WriteFile(".flaky-seen", nil, 0o600)
		t.Fatal("first run fails")
	}
}

func TestStable(t *testing.T) {}
```

Run it through the runner:

```sh
test-runner test \
  --gotestsum-path="$(command -v gotestsum)" \
  --max-attempts=3 \
  --junitfile=junit.xml -- \
  -coverprofile=coverage.cover.out ./...
```

Everything before `--` configures the runner and `gotestsum`. Everything after it goes to
`go test`. The three flags above are required, and `-coverprofile` is how the runner
keeps the coverage of each attempt apart.

The runner starts attempt 1, sees `TestFlaky` fail, and starts attempt 2 for that test
only:

```
starting test attempt #1: gotestsum --junitfile=… -- -coverprofile=coverage_0.cover.out ./...
=== FAIL: . TestFlaky (0.00s)
    flaky_test.go:12: first run fails
starting test attempt #2: gotestsum --junitfile=… -- -coverprofile=coverage_1.cover.out ./... -run ^TestFlaky$
✓  . (193ms)
wrote junit report to junit.xml
```

The command exits with 0, because the last attempt passed.

## 2. Read the merged report

`junit.xml` holds every attempt. A retried test is repeated with a suffix, and the last
attempt is marked `(final)`:

```
testcase name="TestFlaky"                    <- failed in attempt 1
testcase name="TestStable"
testcase name="TestFlaky (retry 1) (final)"  <- passed in attempt 2
```

So a flaky test stays visible even though the job is green. There is one coverage file per
attempt, here `coverage_0.cover.out` and `coverage_1.cover.out`. Name the profile
`*.cover.out` so the attempt number lands before the extension.

A few rules decide what runs in a retry:

- Each retry runs only the tests that failed in the previous attempt.
- If more than 20 tests fail, the retry runs the previous attempt's whole command again.
  That many failures usually mean a shared problem, such as an unavailable database, and
  not 20 flaky tests.
- The runner stops at the first attempt that passes, or after `--max-attempts`.
- The exit code is the last attempt's. The default is one attempt, so retries are opt-in.

## 3. Stop a hung run

A test that never returns blocks the job until the CI system kills it, and then you get no
report. Give the runner a time budget shorter than the job's:

```sh
test-runner test --gotestsum-path="$(command -v gotestsum)" \
  --total-timeout=30m --junitfile=junit.xml -- \
  -coverprofile=coverage.cover.out ./...
```

When the budget runs out, the runner kills the run, keeps what finished, adds a failing
test named `testrunner.TotalTimeout` to the report, and exits with 1:

```
total timeout reached, collecting partial results from 0 completed attempt(s)
wrote junit report to junit.xml
exiting with failure: total timeout (3s) reached
```

When `go test -timeout` fires first, the runner reads its panic output and reports the
timed-out tests as `TIMEOUT` failures. It does not retry them.

## 4. Spot data races and panics

A data race or a panic can scroll past in a long log. The runner scans the output of every
attempt and adds an `ALERTS` suite to the JUnit report, with one test case per distinct
problem, such as `DATA RACE: Data race detected — in pkg.TestX`. Alerts that repeat across
retries are listed once. Run with `-race` to get the race alerts.

## 5. Summarize failures for a pull request

Collect the reports of all jobs and turn them into a summary:

```sh
test-runner generate-summary \
  '--junit-glob=reports/junit.*.xml' \
  --summary-output-dir=summary
```

It writes `summary/test-summary.md`, an HTML table for a GitHub step summary, and
`summary/test-summary.json`. The table lists every failed test case, including tests that
passed on a retry. If no report has a failure, it writes nothing:

```
no failed tests found in junit reports; skipping test summary
```

In GitHub Actions, append the table to the job summary:

```sh
cat summary/test-summary.md >> "$GITHUB_STEP_SUMMARY"
```

Quote the glob, as above, so that the shell does not expand it first.

## 6. Report a job that crashed

If the test process dies without writing a report, for example because the machine ran out
of memory, a missing report looks like a pass. Write a failing one:

```sh
test-runner report-crash --junitfile=junit.crash.xml --crashreportname=functional-shard-3
```

The report contains one failing test case, `functional-shard-3 (crash)`, with the type
`CRASH`. Put it where `generate-summary` looks, and the crash shows up in the summary.

## Reference

| Command | Required flags | What it does |
| --- | --- | --- |
| `test` | `--gotestsum-path`, `--junitfile`, `-coverprofile` | Runs `gotestsum` with retries and writes the merged report. |
| `report-crash` | `--junitfile`, `--crashreportname` | Writes a report with one `CRASH` failure. |
| `generate-summary` | `--junit-glob`, `--summary-output-dir` | Writes `test-summary.md` and `test-summary.json` from reports. |

Optional flags of `test`:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--max-attempts=N` | 1 | Maximum number of attempts, which must be greater than zero. |
| `--total-timeout=D` | none | Time budget for all attempts, as a Go duration such as `30m`. |

The runner passes every other flag after `--` to `gotestsum`, and it writes the report even
when the tests fail. The failure types in reports and summaries are `Failed`, `TIMEOUT`,
`CRASH`, `DATA RACE`, `PANIC` and `FATAL`.
