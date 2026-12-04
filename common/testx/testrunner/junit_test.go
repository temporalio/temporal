package testrunner

import (
	"encoding/xml"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/parallelsuite"
)

type junitSuite struct {
	parallelsuite.Suite[*junitSuite]
}

func TestJUnit(t *testing.T) {
	parallelsuite.Run(t, &junitSuite{})
}

func (s *junitSuite) TestReadJUnitReport() {
	j := mustReadReportFixture(s.T(), "testdata/junit-attempt-1.xml")
	s.Len(j.Suites, 1)
	s.Equal(2, j.Failures)
	s.Equal([]string{"TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument"}, j.collectTestCaseFailures())
}

func (s *junitSuite) TestGenerateJUnitReportForTimedoutTests() {
	out, err := os.CreateTemp("", "junit-report-*.xml")
	s.NoError(err)
	defer func() { _ = os.Remove(out.Name()) }()

	testNames := []string{
		"TestCallbacksSuite/TestWorkflowCallbacks_1",
		"TestCallbacksSuite/TestWorkflowCallbacks_2",
	}
	j := generateReport(testNames, "timeout", failureTypeTimeout)
	s.NoError(junit.Write(out.Name(), &j.Testsuites))
	requireReportEquals(s.T(), "testdata/junit-timeout-output.xml", out.Name())
}

func (s *junitSuite) TestNode() {
	n := node{
		children: map[string]node{
			"a": {
				children: map[string]node{
					"b": {
						children: make(map[string]node),
					},
				},
			},
			"b": {
				children: make(map[string]node),
			},
		},
	}

	var paths []string
	for p := range n.walk() {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	s.Equal([]string{"a", "a/b", "b"}, paths)
}

func (s *junitSuite) TestAppendAlertsSuite() {
	j := &junitReport{}
	alerts := []alert{
		{Type: failureTypeDataRace, Summary: "Data race detected", Details: "WARNING: DATA RACE\n...", Tests: []string{"go.temporal.io/testx/testrunner.TestShowPanic"}},
		{Type: failureTypePanic, Summary: "This is a panic", Details: "panic: This is a panic\n...", Tests: []string{"TestPanicExample"}},
	}
	j.appendAlertsSuite(alerts)

	// Write the report to a temporary file for comparison
	out, err := os.CreateTemp("", "junit-alerts-*.xml")
	s.NoError(err)
	defer func() {
		s.NoError(os.Remove(out.Name()))
	}()

	s.NoError(junit.Write(out.Name(), &j.Testsuites))

	// Compare against the expected output file
	requireReportEquals(s.T(), "testdata/junit-alerts-output.xml", out.Name())
}

func (s *junitSuite) TestAppendAlertsSuite_TruncatesLargeDetails() {
	j := &junitReport{}
	details := "panic: large panic\n" + strings.Repeat("x", junitAlertDetailsMaxBytes) + "\ntrailing sentinel"
	j.appendAlertsSuite([]alert{{
		Type:    failureTypePanic,
		Summary: "large panic",
		Details: details,
		Tests:   []string{"TestLargePanic"},
	}})

	s.Len(j.Suites, 1)
	s.Len(j.Suites[0].Testcases, 1)
	got := j.Suites[0].Testcases[0].Failure.Data
	s.Contains(got, "... (truncated) ...")
	s.Contains(got, "panic: large panic")
	s.NotContains(got, "trailing sentinel")
	s.LessOrEqual(len(got), junitAlertDetailsMaxBytes+len("\nDetected in tests:\n\tTestLargePanic"))
}

func (s *junitSuite) TestMergeReports_SingleReport() {
	j1 := mustReadReportFixture(s.T(), "testdata/junit-attempt-1.xml")

	report, err := mergeReports([]*junitReport{j1})
	s.NoError(err)

	suites := report.Suites
	s.Len(suites, 1)
	s.Equal(2, report.Failures)

	testNames := collectTestNames(suites)
	s.Len(testNames, 5)
	s.NotContains(testNames, "TestCallbacksSuite")
	s.NotContains(testNames, "TestCallbacksSuite/TestWorkflowNexusCallbacks_CarriedOver")
	var failureData string
	for _, tc := range suites[0].Testcases {
		if tc.Name == "TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument" {
			s.NotNil(tc.Failure)
			failureData = tc.Failure.Data
			break
		}
	}
	s.NotEmpty(failureData)
	s.Contains(failureData, "Error Trace:")
	s.Contains(failureData, "expected: 1")
	s.NotContains(failureData, "=== RUN")
	s.Contains(failureData, "--- FAIL: TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument")
	for _, tc := range suites[0].Testcases {
		if tc.Failure != nil {
			s.Equal(string(failureTypeFailed), tc.Failure.Type)
		}
	}
}

func (s *junitSuite) TestMergeReports_MultipleReports() {
	j1 := mustReadReportFixture(s.T(), "testdata/junit-attempt-1.xml")
	j2 := mustReadReportFixture(s.T(), "testdata/junit-attempt-2.xml")

	report, err := mergeReports([]*junitReport{j1, j2})
	s.NoError(err)
	s.Empty(report.reportingErrs)

	suites := report.Suites
	s.Len(suites, 2)
	s.Equal(4, report.Failures)
	s.Equal("go.temporal.io/server/tests", suites[0].Name)
	s.Equal("go.temporal.io/server/tests (retry 1) (final)", suites[1].Name)

	testNames := collectTestNames(suites)
	s.Len(testNames, 6)
	s.NotContains(testNames, "TestCallbacksSuite")
	s.NotContains(testNames, "TestCallbacksSuite/TestWorkflowNexusCallbacks_CarriedOver")
	s.Contains(testNames, "TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument")
	s.Contains(testNames, "TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument (retry 1) (final)")
}

func (s *junitSuite) TestMergeReports_IterationSuffixPreserved() {
	// Tests with #XX suffixes (iteration markers) should NOT be discarded as parent tests.
	// Previously, TestDatanodeSuite/TestLineageFork was incorrectly discarded because
	// TestDatanodeSuite/TestLineageFork#01 has it as a prefix (without the "/" check).
	j := mustReadReportFixture(s.T(), "testdata/junit-iteration-suffix.xml")

	report, err := mergeReports([]*junitReport{j})
	s.NoError(err)

	suites := report.Suites
	s.Len(suites, 1)

	testNames := collectTestNames(suites)
	// All 4 tests should be preserved
	s.Len(testNames, 4)
	// Critically, TestDatanodeSuite/TestLineageFork should NOT be discarded
	s.Contains(testNames, "TestDatanodeSuite/TestLineageFork")
	s.Contains(testNames, "TestDatanodeSuite/TestLineageFork#01")
	s.Contains(testNames, "TestDatanodeSuite/TestLineageFork#02")
	s.Contains(testNames, "TestDatanodeSuite/TestOtherTest")

	// Verify the failures are preserved
	s.Equal(2, report.Failures)
}

func (s *junitSuite) TestMergeReports_MissingRerun() {
	j1 := mustReadReportFixture(s.T(), "testdata/junit-attempt-1.xml")
	j2 := mustReadReportFixture(s.T(), "testdata/junit-empty.xml")
	j3 := mustReadReportFixture(s.T(), "testdata/junit-attempt-2.xml")
	j4 := mustReadReportFixture(s.T(), "testdata/junit-empty.xml")

	report, err := mergeReports([]*junitReport{j1, j2, j3, j4})
	s.NoError(err)
	s.Len(report.reportingErrs, 2)
	s.Equal(errors.New("expected rerun of all failures from previous attempt, missing: [TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument]"), report.reportingErrs[0])
	s.Equal(errors.New("expected rerun of all failures from previous attempt, missing: [TestCallbacksSuite/TestWorkflowCallbacks_InvalidArgument]"), report.reportingErrs[1])
}

func (s *junitSuite) TestMergeReports_PreservesAlertFailureMessage() {
	report := mustReadReportFixture(s.T(), "testdata/junit-alert-panic.xml")

	merged, err := mergeReports([]*junitReport{report})
	s.NoError(err)
	s.Len(merged.Suites, 1)
	s.Len(merged.Suites[0].Testcases, 1)
	s.NotNil(merged.Suites[0].Testcases[0].Failure)
	s.Equal(string(failureTypePanic), merged.Suites[0].Testcases[0].Failure.Type)
}

func (s *junitSuite) TestMergeReports_PreservesOriginalFailureDataWhenExtractionFindsNothing() {
	report := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")

	merged, err := mergeReports([]*junitReport{report})
	s.NoError(err)
	s.Len(merged.Suites, 1)
	s.Len(merged.Suites[0].Testcases, 1)
	s.Equal("plain failure output with no recognizable block", merged.Suites[0].Testcases[0].Failure.Data)
}

func collectTestNames(suites []junit.Testsuite) []string {
	var testNames []string
	for _, suite := range suites {
		for _, test := range suite.Testcases {
			testNames = append(testNames, test.Name)
		}
	}
	return testNames
}

func requireReportEquals(t *testing.T, expectedFile, actualFile string) {
	expectedReport, err := os.ReadFile(expectedFile)
	require.NoError(t, err)

	actualReport, err := os.ReadFile(actualFile)
	require.NoError(t, err)
	require.Equal(t, strings.TrimSuffix(string(expectedReport), "\n"), string(actualReport))
}

func (s *junitSuite) TestJUnitXMLWellFormed() {
	// Test that written JUnit XML is well-formed and can be parsed
	tests := []struct {
		name  string
		setup func() *junitReport
	}{
		{
			name: "basic_report",
			setup: func() *junitReport {
				return generateReport([]string{"TestBasic"}, "test", "Test failed")
			},
		},
		{
			name: "report_with_alerts",
			setup: func() *junitReport {
				j := &junitReport{}
				alerts := []alert{
					{
						Type:    failureTypePanic,
						Summary: "runtime error: invalid memory address or nil pointer dereference",
						Details: "panic: runtime error: invalid memory address or nil pointer dereference\n[signal SIGSEGV: segmentation violation code=0x1 addr=0x0 pc=0x123456]\n\ngoroutine 1 [running]:\nmain.TestPanic()\n\t/path/to/test.go:123 +0x456",
						Tests: []string{
							"TestTaskQueueStats_Pri_Suite/TestAddMultipleTasks_MultiplePartitions_ValidateStats_Cached",
							"TestTaskQueueStats_Pri_Suite/TestDescribeTaskQueue_NonRoot",
							"TestTaskQueueStats_Pri_Suite/TestMultipleTasks_MultiplePartitions_WithMatchingBehavior_ValidateStats",
						},
					},
					{
						Type:    failureTypeDataRace,
						Summary: "Data race detected",
						Details: "WARNING: DATA RACE\nWrite at 0x00c000123456 by goroutine 7:\n  runtime.racewrite()\n      /usr/local/go/src/runtime/race_amd64.s:269 +0x21\n  main.TestDataRace()\n      /path/to/test.go:456 +0x789\n\nPrevious read at 0x00c000123456 by goroutine 8:\n  runtime.raceread()\n      /usr/local/go/src/runtime/race_amd64.s:260 +0x21\n  main.TestDataRace()\n      /path/to/test.go:789 +0xabc",
						Tests:   []string{"TestDataRace"},
					},
				}
				j.appendAlertsSuite(alerts)
				return j
			},
		},
		{
			name: "report_with_special_characters",
			setup: func() *junitReport {
				j := &junitReport{}
				alerts := []alert{
					{
						Type:    failureTypeFatal,
						Summary: "Fatal error with special chars: <>&\"'",
						Details: "fatal error: unexpected signal during runtime execution\n[signal SIGABRT: abort]\n\nStack trace:\n<function> & \"quoted\" 'string'\n\t/path/to/file.go:123",
						Tests:   []string{"TestSpecialChars"},
					},
				}
				j.appendAlertsSuite(alerts)
				return j
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func(s *junitSuite) {
			// Create a temporary file
			out, err := os.CreateTemp("", "junit-validation-*.xml")
			s.NoError(err)
			defer func() {
				s.NoError(os.Remove(out.Name()))
			}()

			// Setup the report
			j := tt.setup()
			// Write the report
			s.NoError(junit.Write(out.Name(), &j.Testsuites))

			// Read the written file
			content, err := os.ReadFile(out.Name())
			s.NoError(err)

			// Validate that the content is well-formed XML
			var parsed junit.Testsuites
			err = xml.Unmarshal(content, &parsed)
			s.NoError(err, "Written XML should be well-formed and parseable")

			// Additional validation: ensure we can re-parse it using our own read method
			_, err = junit.Read(out.Name())
			s.NoError(err, "Should be able to re-read the written XML")

			// Validate that the structure is reasonable
			s.NotEmpty(parsed.Suites, "Should have at least one test suite")
		})
	}
}

func mustReadReportFixture(t *testing.T, path string) *junitReport {
	t.Helper()
	report, err := readReport(path)
	require.NoError(t, err)
	return report
}
