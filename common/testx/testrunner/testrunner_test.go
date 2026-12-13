package testrunner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/parallelsuite"
)

type runnerSuite struct {
	parallelsuite.Suite[*runnerSuite]
}

func TestRunner(t *testing.T) {
	parallelsuite.Run(t, &runnerSuite{})
}

func (s *runnerSuite) TestRunnerSanitizeAndParseArgs() {
	s.Run("Passthrough", func(s *runnerSuite) {
		r := newRunner()
		args, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"-foo",
			"bar",
			"--max-attempts=3",
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		})
		s.NoError(err)
		s.Equal([]string{
			"--junitfile=test.xml",
			"-foo",
			"bar",
			// max-attempts has been stripped
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		}, args)
		s.Equal("test.xml", r.junitOutputPath)
		s.Equal(3, r.maxAttempts)
		s.Equal("test.cover.out", r.coverProfilePath)
	})

	s.Run("TotalTimeout", func(s *runnerSuite) {
		r := newRunner()
		args, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"--total-timeout=39m",
			"--",
			"-timeout=35m",
			"-coverprofile=test.cover.out",
		})
		s.NoError(err)
		s.Equal(39*time.Minute, r.totalTimeout)
		s.NotContains(args, "--total-timeout=39m")
		s.Contains(args, "-timeout=35m")
	})

	s.Run("TotalTimeoutNotSetWhenNoGoTestTimeout", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"--",
			"-coverprofile=test.cover.out",
		})
		s.NoError(err)
		s.Zero(r.totalTimeout)
	})

	s.Run("TotalTimeoutInvalid", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"--total-timeout=invalid",
			"--",
			"-coverprofile=test.cover.out",
		})
		s.ErrorContains(err, `invalid argument "--total-timeout="`)
	})

	s.Run("GoTestSumPathMissing", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--junitfile=test.xml",
			"-foo",
			"bar",
			// missing:
			// "--max-attempts=0",
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		})
		s.ErrorContains(err, `missing required argument "--gotestsum-path="`)
	})

	s.Run("AttemptsInvalid1", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"-foo",
			"bar",
			"--max-attempts=0", // invalid!
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		})
		s.ErrorContains(err, `invalid argument "--max-attempts=": must be greater than zero`)
	})

	s.Run("AttemptsInvalid2", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"-foo",
			"bar",
			"--max-attempts=invalid", // invalid!
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		})
		s.ErrorContains(err, `invalid argument "--max-attempts=": strconv.Atoi: parsing "invalid"`)
	})

	s.Run("FullRerunThreshold", func(s *runnerSuite) {
		r := newRunner()
		s.Equal(defaultFullRerunThreshold, r.fullRerunThreshold)
		args, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"--full-rerun-threshold=5",
			"--",
			"-coverprofile=test.cover.out",
		})
		s.NoError(err)
		s.Equal(5, r.fullRerunThreshold)
		s.Equal([]string{"--junitfile=test.xml", "--", "-coverprofile=test.cover.out"}, args) // the flag is stripped
	})

	s.Run("FullRerunThresholdInvalid", func(s *runnerSuite) {
		for _, tc := range []struct{ value, want string }{
			{"invalid", `invalid argument "--full-rerun-threshold=": strconv.Atoi: parsing "invalid"`},
			{"-1", `invalid argument "--full-rerun-threshold=": must not be negative`},
		} {
			r := newRunner()
			_, err := r.sanitizeAndParseArgs(testCommand, []string{
				"--gotestsum-path=/bin/gotestsum",
				"--junitfile=test.xml",
				"--full-rerun-threshold=" + tc.value,
				"--",
				"-coverprofile=test.cover.out",
			})
			s.ErrorContains(err, tc.want)
		}
	})

	s.Run("FullRerunThresholdOnlyForTest", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(summaryCommand, []string{
			"--junit-glob=*.xml",
			"--summary-output-dir=out",
			"--full-rerun-threshold=5",
		})
		s.ErrorContains(err, `argument "--full-rerun-threshold=" is only valid for command "test"`)
	})

	s.Run("JunitfileMissing", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			// missing:
			// "--junitfile=test.xml"
			"-foo",
			"bar",
			"--max-attempts=3",
			"--",
			"-coverprofile=test.cover.out",
			"baz",
		})
		s.ErrorContains(err, `missing required argument "--junitfile="`)
	})

	s.Run("CoverprofileMissing", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(testCommand, []string{
			"--gotestsum-path=/bin/gotestsum",
			"--junitfile=test.xml",
			"-foo",
			"bar",
			"--max-attempts=3",
			"--",
			// missing:
			// "-coverprofile=test.cover.out",
			"baz",
		})
		s.ErrorContains(err, `missing required argument "-coverprofile="`)
	})

	s.Run("WriteSummaryRequiresJunitGlob", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(summaryCommand, nil)
		s.ErrorContains(err, `missing required argument "--junit-glob="`)
	})

	s.Run("ReportCrashRequiresJunitfile", func(s *runnerSuite) {
		r := newRunner()
		_, err := r.sanitizeAndParseArgs(crashReportCommand, []string{
			"--crashreportname=my-test",
		})
		s.ErrorContains(err, `missing required argument "--junitfile="`)
	})
}

func (s *runnerSuite) TestStripRunFromArgs() {
	s.Run("OneArg", func(s *runnerSuite) {
		args := stripRunFromArgs([]string{"-foo", "bar", "-run=A"})
		s.Equal([]string{"-foo", "bar"}, args)
	})

	s.Run("TwoArgs", func(s *runnerSuite) {
		args := stripRunFromArgs([]string{"-foo", "bar", "-run", "A"})
		s.Equal([]string{"-foo", "bar"}, args)
	})
}

func (s *runnerSuite) TestWriteCurrentReport() {
	out, err := os.CreateTemp("", "junit-report-*.xml")
	s.NoError(err)
	defer func() { _ = os.Remove(out.Name()) }()

	r := newRunner()
	r.junitOutputPath = out.Name()

	// Simulate attempt 1 completing with failures.
	j1 := mustReadReportFixture(s.T(), "testdata/junit-attempt-1.xml")
	a1 := r.newAttempt()
	a1.junitReport = j1

	r.writeCurrentReport()

	result, err := readReport(out.Name())
	s.NoError(err)
	s.Equal(2, result.Failures)
	s.Len(result.Suites, 1)

	// Simulate attempt 2 also completing. The intermediate write should now
	// contain failures from both attempts, so that if the process is killed
	// before attempt 3 the file on disk already has the full picture.
	j2 := mustReadReportFixture(s.T(), "testdata/junit-attempt-2.xml")
	a2 := r.newAttempt()
	a2.junitReport = j2

	r.writeCurrentReport()

	result2, err := readReport(out.Name())
	s.NoError(err)
	s.Equal(4, result2.Failures) // 2 from attempt 1 + 2 from attempt 2
	s.Len(result2.Suites, 2)
}

func (s *runnerSuite) TestRunnerReportCrash() {
	dir := s.T().TempDir()
	out := filepath.Join(dir, "junit-report.xml")

	r := newRunner()
	_, err := r.sanitizeAndParseArgs(crashReportCommand, []string{
		"--junitfile=" + out,
		"--crashreportname=my-test",
	})
	s.NoError(err)

	r.reportCrash()
	requireReportEquals(s.T(), "testdata/junit-crash-output.xml", out)
}

func (s *runnerSuite) TestRunnerPrintSummary() {
	dir := s.T().TempDir()
	report1 := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	report1.Suites[0].Name = "SuiteA"
	report1.Suites[0].Testcases[0].Name = "TestAlpha"
	report1.Suites[0].Testcases[0].Failure.Type = string(failureTypeFailed)
	report1.Suites[0].Testcases[0].Failure.Data = "alpha failure"
	s.NoError(junit.Write(filepath.Join(dir, "junit.alpha.xml"), &report1.Testsuites))
	report2 := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	report2.Suites[0].Name = "SuiteB"
	report2.Suites[0].Testcases[0].Name = "TestBeta"
	report2.Suites[0].Testcases[0].Failure.Type = string(failureTypeFailed)
	report2.Suites[0].Testcases[0].Failure.Data = "beta failure"
	s.NoError(junit.Write(filepath.Join(dir, "junit.beta.xml"), &report2.Testsuites))

	r := newRunner()
	summaryMarkdownPath := filepath.Join(dir, "test-summary.md")
	summaryJSONPath := filepath.Join(dir, "test-summary.json")
	_, err := r.sanitizeAndParseArgs(summaryCommand, []string{
		"--junit-glob=" + filepath.Join(dir, "junit.*.xml"),
		"--summary-output-dir=" + dir,
	})
	s.NoError(err)

	s.NoError(r.generateSummary())
	body, err := os.ReadFile(summaryMarkdownPath)
	s.NoError(err)
	s.Equal(1, strings.Count(string(body), "<table>"))
	s.Contains(string(body), "TestAlpha")
	s.Contains(string(body), "TestBeta")

	jsonBody, err := os.ReadFile(summaryJSONPath)
	s.NoError(err)
	s.Contains(string(jsonBody), `"name": "TestAlpha"`)
	s.Contains(string(jsonBody), `"name": "TestBeta"`)
}

func (s *runnerSuite) TestRunnerPrintSummarySkipsEmptySummary() {
	dir := s.T().TempDir()
	report := mustReadReportFixture(s.T(), "testdata/junit-empty.xml")
	s.NoError(junit.Write(filepath.Join(dir, "junit.empty.xml"), &report.Testsuites))

	r := newRunner()
	_, err := r.sanitizeAndParseArgs(summaryCommand, []string{
		"--junit-glob=" + filepath.Join(dir, "junit.*.xml"),
		"--summary-output-dir=" + dir,
	})
	s.NoError(err)

	s.NoError(r.generateSummary())
	s.NoFileExists(filepath.Join(dir, "test-summary.md"))
	s.NoFileExists(filepath.Join(dir, "test-summary.json"))
}
