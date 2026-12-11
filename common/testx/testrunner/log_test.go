package testrunner

import (
	"os"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type logSuite struct {
	parallelsuite.Suite[*logSuite]
}

func TestLog(t *testing.T) {
	parallelsuite.Run(t, &logSuite{})
}

func (s *logSuite) TestParseTestTimeouts() {
	logInput, err := os.ReadFile("testdata/timeout-input.log")
	s.NoError(err)
	logOutput, err := os.ReadFile("testdata/timeout-output.log")
	s.NoError(err)

	stacktrace, tests := parseTestTimeouts(string(logInput))
	s.Equal([]string{
		"TestActivityApiResetClientTestSuite",
		"TestNDCFuncTestSuite",
		"TestActivityApiStateReplicationSuite",
	}, tests)
	s.Equal(string(logOutput), stacktrace)
}

func (s *logSuite) TestParseFailedTestsFromOutput() {
	s.Run("ExtractsFailedTestNames", func(s *logSuite) {
		stdout := `
=== RUN   TestFoo
=== RUN   TestFoo/SubTest1
    foo_test.go:42: assertion failed
--- FAIL: TestFoo/SubTest1 (1.23s)
--- FAIL: TestFoo (1.23s)
=== RUN   TestBar
--- PASS: TestBar (0.00s)
=== RUN   TestBaz
    baz_test.go:10: something wrong
--- FAIL: TestBaz (0.50s)
FAIL
`
		got := parseFailedTestsFromOutput(stdout)
		s.Equal([]string{"TestFoo/SubTest1", "TestFoo", "TestBaz"}, got)
	})

	s.Run("DeduplicatesDuplicateLines", func(s *logSuite) {
		stdout := `
--- FAIL: TestDupe (0.10s)
--- FAIL: TestDupe (0.10s)
--- FAIL: TestOther (0.20s)
`
		got := parseFailedTestsFromOutput(stdout)
		s.Equal([]string{"TestDupe", "TestOther"}, got)
	})

	s.Run("ReturnsEmptyWhenNoFailures", func(s *logSuite) {
		stdout := `
=== RUN   TestPass
--- PASS: TestPass (0.01s)
ok  	go.temporal.io/server/tests
`
		got := parseFailedTestsFromOutput(stdout)
		s.Empty(got)
	})

	s.Run("ReturnsEmptyOnEmptyInput", func(s *logSuite) {
		s.Empty(parseFailedTestsFromOutput(""))
	})
}

func (s *logSuite) TestParseAlerts_DataRaceAndPanic() {
	input, err := os.ReadFile("testdata/alerts-input.log")
	s.NoError(err)

	alerts := parseAlerts(string(input))
	s.NotEmpty(alerts)
	s.Len(alerts, 2)

	s.Contains(alerts[0].Details, "WARNING: DATA RACE")
	s.Contains(alerts[0].Tests[0], "test.TestDataRaceExample")
	s.Contains(primaryTestName(alerts[0].Tests), "test.TestDataRaceExample")
	s.Contains(alerts[1].Details, "panic: ")
	s.Contains(alerts[1].Tests[0], "test.TestPanicExample")
	s.Contains(primaryTestName(alerts[1].Tests), "TestPanicExample")

	// Ensure dedupe works
	deduped := dedupeAlerts(append(alerts, alerts...))
	s.Len(alerts, len(deduped))
}

func (s *logSuite) TestParseFailureDetails() {
	tests := []struct {
		name        string
		data        string
		contains    []string
		notContains []string
		exact       string
	}{
		{
			name: "extracts testify block",
			data: `    suite_test.go:42: some log line
    suite_test.go:43: another log line
    suite_test.go:85:
        	Error Trace:	suite_test.go:85
        	Error:      	Not equal:
        	            	expected: 1
        	            	actual  : 2
FAIL`,
			contains:    []string{"Error Trace:", "expected: 1"},
			notContains: []string{"some log line", "FAIL"},
		},
		{
			name: "keeps testify file header line",
			data: `    suite_test.go:85:
        	Error Trace:	suite_test.go:85
        	Error:      	Not equal:
        	            	expected: 1
        	            	actual  : 2
FAIL`,
			contains: []string{
				"suite_test.go:85:",
				"Error Trace:",
			},
		},
		{
			name: "uses last gomock style block",
			data: `=== RUN   TestFoo
=== CONT  TestFoo
    test_env.go:1: some log
    mock_file.go:42: Unexpected call to SomeMethod(...)
        expected call at foo_test.go:10 doesn't match argument at index 0.
        Got:  "actual"
        Want: is equal to "expected"
FAIL`,
			contains:    []string{"Unexpected call", "Got:", "Want:"},
			notContains: []string{"some log"},
		},
		{
			name: "uses last failure block when multiple exist",
			data: `=== RUN   TestFoo
    helper.go:1: some setup log
    first_mock.go:10: first failure
        first continuation
    second_mock.go:20: second failure
        second continuation
FAIL`,
			contains:    []string{"second_mock.go:20", "second continuation"},
			notContains: []string{"first_mock.go:10", "first continuation", "some setup log"},
		},
		{
			name:  "returns sentinel when no output exists",
			data:  "FAIL\n",
			exact: noFailureDetails,
		},
		{
			name: "stops before logs printed after assertion block",
			data: `    suite_test.go:481:
            Error Trace:    suite_test.go:481
            Error:          Not equal:
                            expected: false
                            actual  : true
            Test:           TestSuite/TestCase
    logger.go:146: some info log after the assertion
    controller.go:97: missing call(s) to ...
FAIL`,
			contains:    []string{"Error Trace:", "expected: false"},
			notContains: []string{"logger.go", "controller.go"},
		},
		{
			name:        "strips trailing FAIL marker",
			data:        "    foo_test.go:1:\n\tError Trace:\tfoo_test.go:1\n\tError:\toops\n\n\nFAIL\n",
			contains:    []string{"Error Trace:"},
			notContains: []string{"FAIL"},
		},
		{
			name: "keeps last await attempt without trailing logs",
			data: `    report.go:54: attempt errors:
  --- attempt 1 ---
    
    Error Trace:	suite_test.go:10
    Error:      	first failure

  --- attempt 2 ---
    
    Error Trace:	suite_test.go:10
    Error:      	penultimate failure

  --- attempt 3 ---
    
    Error Trace:	suite_test.go:10
    Error:      	last failure

logger.go:146: network dial error connection refused
--- FAIL: TestSuite/TestCase (92.93s)
FAIL`,
			contains: []string{
				"--- attempt 3 ---",
				"Error:      \tlast failure",
				"--- FAIL: TestSuite/TestCase (92.93s)",
			},
			notContains: []string{"attempts omitted", "--- attempt 1 ---", "first failure", "--- attempt 2 ---", "penultimate failure", "logger.go", "connection refused"},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func(s *logSuite) {
			got := parseFailureDetails(tt.data)
			if tt.exact != "" {
				s.Equal(tt.exact, got)
				return
			}
			for _, want := range tt.contains {
				s.Contains(got, want)
			}
			for _, unwanted := range tt.notContains {
				s.NotContains(got, unwanted)
			}
		})
	}
}
