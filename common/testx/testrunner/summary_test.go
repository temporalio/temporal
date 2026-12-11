package testrunner

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/parallelsuite"
)

type summarySuite struct {
	parallelsuite.Suite[*summarySuite]
}

func TestSummary(t *testing.T) {
	parallelsuite.Run(t, &summarySuite{})
}

func (s *summarySuite) TestNewSummaryFromReports_RendersAssertionFailureRow() {
	report := mustReadReportFixture(s.T(), "testdata/junit-assertion-failure.xml")

	summary := mustNewMergedSummary(s.T(), report)
	s.Equal([]summaryRow{{
		Kind:    failureTypeFailed,
		Name:    "TestBar",
		Details: "    bar_test.go:9:\n        Error Trace:\t__SOURCE__:2\n        Error:      \tNot equal:\n                    \texpected: 1\n                    \tactual  : 2",
	}}, summary.Rows)
}

func (s *summarySuite) TestNewSummaryFromReports_EmptyWhenNoFailures() {
	got := newSummaryFromReports([]*junitReport{mustReadReportFixture(s.T(), "testdata/junit-empty.xml")})
	s.Empty(got.Rows)
}

func (s *summarySuite) TestNewSummaryFromReports_KeepsFailureAndAlertRows() {
	failureReport := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	failureReport.Suites[0].Testcases[0].Name = "TestFoo"
	failureReport.Suites[0].Testcases[0].Failure.Data = "FAIL\n"

	alertReport := mustReadReportFixture(s.T(), "testdata/junit-alert-panic.xml")

	summary := mustNewMergedSummary(s.T(), failureReport, alertReport)
	s.Equal([]summaryRow{
		{Kind: failureTypeFailed, Name: "TestFoo", Details: "FAIL\n"},
		{Kind: failureTypePanic, Name: "panic test (retry 1) (final)", Details: "panic: boom", Final: true},
	}, summary.Rows)
}

func (s *summarySuite) TestNewSummaryFromReports_RendersTrimmedFailureBodyRow() {
	report := mustReadReportFixture(s.T(), "testdata/junit-unexpected-call-failure.xml")

	summary := mustNewMergedSummary(s.T(), report)
	s.Equal([]summaryRow{{
		Kind:    failureTypeFailed,
		Name:    "TestBaz",
		Details: "    mock_file.go:42: Unexpected call to SomeMethod(...)\n        expected call at foo_test.go:10 doesn't match argument at index 0.\n        Got:  \"actual\"\n        Want: is equal to \"expected\"",
	}}, summary.Rows)
}

func (s *summarySuite) TestNewSummaryFromReports_RendersAlertRow() {
	report := mustReadReportFixture(s.T(), "testdata/junit-alert-data-race.xml")

	got := newSummaryFromReports([]*junitReport{report})
	s.Equal([]summaryRow{{
		Kind:    failureTypeDataRace,
		Name:    "DATA RACE: Data race detected in TestFoo",
		Details: "WARNING: DATA RACE\nWrite at 0x00c000123456 by goroutine 7:\n  go.temporal.io/server/service/worker/scheduler.(*scheduler).updateTweakables.func1()\n      /path/to/workflow.go:1442 +0x123\n\nPrevious read at 0x00c000123456 by goroutine 8:\n  go.temporal.io/server/service/worker/scheduler.(*scheduler).run()\n      /path/to/workflow.go:466 +0x456",
	}}, got.Rows)
}

func (s *summarySuite) TestNewSummaryFromReports_MergesMultipleReports() {
	reportOld := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	reportOld.Suites[0].Name = "SuiteA"
	reportOld.Suites[0].Testcases[0].Name = "TestOld"
	reportOld.Suites[0].Testcases[0].Failure.Data = "old failure"

	reportNew := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	reportNew.Suites[0].Name = "SuiteB"
	reportNew.Suites[0].Testcases[0].Name = "TestNew"
	reportNew.Suites[0].Testcases[0].Failure.Data = "new failure"

	summary := newSummaryFromReports([]*junitReport{reportOld, reportNew})
	s.Equal([]summaryRow{
		{Kind: failureTypeFailed, Name: "TestNew", Details: "new failure"},
		{Kind: failureTypeFailed, Name: "TestOld", Details: "old failure"},
	}, summary.Rows)
}

func (s *summarySuite) TestNewSummaryRow_TruncatesOversizedDetail() {
	detail := "head" + strings.Repeat("x", summaryMaxDetailBytes) + "tail"

	row := newSummaryRow(failureTypeFailed, "TestStandalone", detail)
	s.Equal(failureTypeFailed, row.Kind)
	s.Equal("TestStandalone", row.Name)
	s.LessOrEqual(len(row.Details), summaryMaxDetailBytes)
	s.Contains(row.Details, "head")
	s.Contains(row.Details, "tail")
	s.Contains(row.Details, summaryTruncatedMarker)
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_RendersFailureRows() {
	failureReport := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	failureReport.Suites[0].Testcases[0].Name = "TestFoo"
	failureReport.Suites[0].Testcases[0].Failure.Data = "FAIL\n"

	alertReport := mustReadReportFixture(s.T(), "testdata/junit-alert-panic.xml")

	got := mustNewMergedSummary(s.T(), failureReport, alertReport).Markdown()
	s.Contains(got, "<table>")
	s.NotContains(got, "<th>Details</th>")
	s.Contains(got, "<details><summary>TestFoo</summary>")
	s.Contains(got, "\n\n```\nFAIL\n```\n\n")
	s.NotContains(got, "<pre>")
	s.Contains(got, "<details><summary>panic test (retry 1) (final)</summary>")
	s.Contains(got, "❌ PANIC")
	s.Equal(2, strings.Count(got, "<tr><td>"))
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_RendersTrimmedFailureBody() {
	report := mustReadReportFixture(s.T(), "testdata/junit-unexpected-call-failure.xml")

	got := mustNewMergedSummary(s.T(), report).Markdown()
	s.Contains(got, "<details><summary>TestBaz</summary>")
	s.Contains(got, "Unexpected call to SomeMethod")
	s.NotContains(got, "some setup log")
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_RendersAlertRow() {
	report := mustReadReportFixture(s.T(), "testdata/junit-alert-data-race.xml")

	rendered := newSummaryFromReports([]*junitReport{report}).Markdown()
	s.Contains(rendered, failureTypeDataRace)
	s.Contains(rendered, "\n\n```\nWARNING: DATA RACE")
	s.Contains(rendered, "go.temporal.io/server/service/worker/scheduler.(*scheduler).run()")
	s.NotContains(rendered, "<pre>")
}

func (s *summarySuite) TestMarkdownCodeBlock_AvoidsFenceCollisions() {
	for _, tc := range []struct {
		name     string
		content  string
		expected string
	}{
		{name: "no fence", content: "line", expected: "```\nline\n```"},
		{name: "three backticks", content: "line\n```", expected: "````\nline\n```\n````"},
		{name: "four backticks", content: "line\n````", expected: "`````\nline\n````\n`````"},
	} {
		s.Run(tc.name, func(s *summarySuite) {
			s.Equal(tc.expected, markdownCodeBlock(tc.content))
		})
	}
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_EmptyWhenNoFailures() {
	got := newSummaryFromReports([]*junitReport{mustReadReportFixture(s.T(), "testdata/junit-empty.xml")})
	s.Empty(got.Markdown())
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_ShowsTruncatedDetail() {
	detail := "head" + strings.Repeat("x", summaryMaxDetailBytes) + "tail"
	summary := summary{
		Rows: []summaryRow{newSummaryRow(failureTypeFailed, "TestStandalone", detail)},
	}

	got := summary.Markdown()
	s.Equal(1, strings.Count(got, "truncated"))
	s.Contains(got, "head")
	s.Contains(got, "tail")
	s.Less(len(got), summaryMarkdownMaxBytes)
}

func (s *summarySuite) TestRenderSummaryFromReports_Markdown_OmitsRowsWhenBudgetExceeded() {
	n := summaryMarkdownMaxBytes/summaryMaxDetailBytes + 1
	rows := make([]summaryRow, n)
	for i := range n {
		rows[i] = summaryRow{
			Kind:    failureTypeFailed,
			Name:    "Test" + strconv.Itoa(i),
			Details: strings.Repeat("x", summaryMaxDetailBytes),
		}
	}

	got := (summary{Rows: rows}).Markdown()
	s.Less(len(got), summaryMarkdownMaxBytes+len("</table>\n")+200)
	s.Contains(got, "not shown")
	s.Contains(got, "</table>")
}

func (s *summarySuite) TestRenderSummaryFromReports_JSON() {
	failureReport := mustReadReportFixture(s.T(), "testdata/junit-single-failure.xml")
	failureReport.Suites[0].Testcases[0].Name = "TestFoo"
	failureReport.Suites[0].Testcases[0].Failure.Data = "FAIL\n"

	alertReport := mustReadReportFixture(s.T(), "testdata/junit-alert-panic.xml")

	summary := mustNewMergedSummary(s.T(), failureReport, alertReport)
	content, err := summary.JSON()
	s.NoError(err)

	s.JSONEq(`{
		"rows": [
			{
				"kind": "Failed",
				"name": "TestFoo",
				"details": "FAIL\n"
			},
			{
				"kind": "PANIC",
				"name": "panic test (retry 1) (final)",
				"details": "panic: boom",
				"final": true
			}
		]
	}`, string(content))
}

func mustNewMergedSummary(t *testing.T, reports ...*junitReport) summary {
	t.Helper()
	merged, err := mergeReports(reports)
	require.NoError(t, err)
	return newSummaryFromReports([]*junitReport{merged})
}
