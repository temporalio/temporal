# testrunner

`test-runner` wraps `gotestsum` for CI. It retries failed tests, merges the attempts into
one JUnit report, stops hung runs, highlights data races and panics, and summarizes
failures for a pull request.

This tutorial builds a CI test step one feature at a time.

## Before you start

You need Go and `gotestsum`:

```sh
go install gotest.tools/gotestsum@latest
go install go.temporal.io/testx/testrunner/cmd/test-runner@latest
```

## 1. Run tests with retries

```sh
test-runner test \
  --gotestsum-path="$(command -v gotestsum)" \
  --max-attempts=3 \
  --junitfile=junit.xml -- \
  -coverprofile=coverage.cover.out ./...
```

Everything before `--` configures the runner and `gotestsum`, and everything after it goes
to `go test`. The three flags above are required.

A failed test is retried on its own, up to three attempts in total. The command exits with
the status of the last attempt, so a test that passes on a retry does not fail the job.

With more than 20 failures, the runner repeats the whole previous run, because that many
failures usually point at a shared problem such as an unavailable database. Change the limit
with `--full-rerun-threshold=N`.

## 2. Read the merged report

`junit.xml` holds every attempt. A retry repeats the test with a suffix, and the last
attempt is marked `(final)`:

```
TestFlaky                    failed in attempt 1
TestFlaky (retry 1) (final)  passed in attempt 2
```

A flaky test stays visible even though the job is green. Each attempt also writes its own
coverage file: `coverage_0.cover.out`, `coverage_1.cover.out`, and so on.

## 3. Stop a hung run

Give the runner a time budget shorter than the job's, so that you get a report instead of a
kill:

```sh
test-runner test … --total-timeout=30m …
```

When the budget runs out, the runner keeps the results that finished, adds a failing test
<<<<<<< HEAD
named `testrunner.TotalTimeout`, and exits with 1. If `go test -timeout` fires first, the
=======
named `testrunner.TotalTimeout`, and exits with 1. 

If `go test -timeout` fires first, the
>>>>>>> stephanos/testrunner-rerun-threshold
timed-out tests are reported as `TIMEOUT` failures and are not retried.

## 4. Spot data races and panics

The runner scans the output of every attempt and adds an `ALERTS` suite to the report,
with one test case per distinct data race or panic. Run with `-race` to get the race
alerts.

## 5. Summarize failures for a pull request

<<<<<<< HEAD
`generate-summary` reads the reports of one or more jobs and writes `test-summary.md`, an
HTML table of the failed tests, and `test-summary.json`. The table lists every failed test
case, including tests that passed on a retry. If no report has a failure, it writes nothing.

To show the table on the workflow run's summary page, append the file to
`$GITHUB_STEP_SUMMARY`. Run the step even when the tests failed, and check that the file
exists:

```yaml
- name: Summarize test failures
  if: always()
  run: |
    test-runner generate-summary \
      '--junit-glob=reports/junit.*.xml' \
      --summary-output-dir=summary
    if [ -f summary/test-summary.md ]; then
      cat summary/test-summary.md >> "$GITHUB_STEP_SUMMARY"
    fi
```

Quote the glob so that the shell does not expand it. Upload `test-summary.json` as an
artifact if other tools need it.
=======
```sh
test-runner generate-summary \
  '--junit-glob=reports/junit.*.xml' \
  --summary-output-dir=summary
cat summary/test-summary.md >> "$GITHUB_STEP_SUMMARY"
```

This writes `test-summary.md`, an HTML table for the job summary, and `test-summary.json`.
The table lists every failed test case, including tests that passed on a retry. If no report
has a failure, nothing is written. Quote the glob so that the shell does not expand it.
>>>>>>> stephanos/testrunner-rerun-threshold

## 6. Report a job that crashed

A test process that dies without writing a report looks like a pass. Write a failing report
for it, and put it where `generate-summary` looks:

```sh
test-runner report-crash --junitfile=junit.crash.xml --crashreportname=functional-shard-3
```

## Reference

The commands and their flags are defined in [`testrunner.go`](testrunner.go): see the flag
constants at the top and `sanitizeAndParseArgs` for what each command requires. Every
other flag after `--` goes to `gotestsum`.
