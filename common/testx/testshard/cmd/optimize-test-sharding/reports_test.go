package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/parallelsuite"
)

type reportsSuite struct {
	parallelsuite.Suite[*reportsSuite]
}

func TestReports(t *testing.T) {
	parallelsuite.Run(t, &reportsSuite{})
}

// writeReport writes JUnit XML to a new file and returns its path.
func (s *reportsSuite) writeReport(content string) string {
	path := filepath.Join(s.T().TempDir(), "junit.xml")
	s.NoError(os.WriteFile(path, []byte(content), 0o600))
	return path
}

func (s *reportsSuite) TestReportDurationsByPackage() {
	path := s.writeReport(`<testsuites>
	  <testsuite name="example.com/one">
	    <testcase name="TestSuite" time="20" />
	    <testcase name="TestSuite/TestMethod" time="15" />
	    <testcase name="TestSuite/TestMethod/nested (retry 1)" time="4" />
	    <testcase name="TestSuite/TestMethod/nested (final)" time="3" />
	    <testcase name="TestSuite/TestMethod/skip" time="30"><skipped/></testcase>
	  </testsuite>
	  <testsuite name="other">
	    <testcase classname="example.com/two" name="TestSuite/TestMethod" time="7" />
	    <testcase classname="unconfigured" name="TestIgnored" time="60" />
	  </testsuite>
	</testsuites>`)

	durations, err := reportDurations([]string{path}, []string{"example.com/one", "example.com/two"}, 2)
	s.NoError(err)
	s.Equal(map[testUnit]float64{
		{"example.com/one", "TestSuite/TestMethod"}: 4,
		{"example.com/two", "TestSuite/TestMethod"}: 7,
	}, durations)
}

func (s *reportsSuite) TestReadSingleSuite() {
	path := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestOne" time="2"/></testsuite>`)

	durations, err := reportDurations([]string{path}, []string{"example.com/one"}, 2)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{"example.com/one", "TestOne"}: 2}, durations)
}

func (s *reportsSuite) TestReportsRequireAtLeastOneFile() {
	_, err := reportDurations(nil, []string{"example.com/one"}, 2)
	s.ErrorContains(err, "no JUnit XML files")
}

func (s *reportsSuite) TestSelectArtifactsKeepsLatestAttempt() {
	old := github.Artifact{ID: 1, Name: "junit-xml--10--job--1--db-shard0--functional-test"}
	current := github.Artifact{ID: 2, Name: "junit-xml--10--job--2--db-shard0--functional-test"}
	other := github.Artifact{ID: 3, Name: "junit-xml--10--job--1--db-shard1--functional-test"}
	ignored := github.Artifact{ID: 4, Name: "junit-xml--10--job--1--unit-test"}
	s.ElementsMatch([]github.Artifact{current, other}, selectArtifacts([]github.Artifact{old, ignored, current, other}, "junit-xml--*--functional-test"))
}

func (s *reportsSuite) TestValidateShardArtifacts() {
	s.ErrorContains(validateShardArtifacts([]github.Artifact{
		{Name: "cds-integration-junit-0"},
	}, 2), "expected 2 shard artifacts, found 1")
	s.NoError(validateShardArtifacts([]github.Artifact{
		{Name: "cds-integration-junit-0"},
		{Name: "cds-integration-junit-1"},
	}, 2))
	s.NoError(validateShardArtifacts([]github.Artifact{
		{Name: "junit-xml--10--11--2--cass-es--shard0--functional-test"},
		{Name: "junit-xml--10--12--2--cass-es--shard1--functional-test"},
	}, 2))
	s.ErrorContains(validateShardArtifacts([]github.Artifact{
		{Name: "junit-shard0-attempt1"},
		{Name: "junit-shard0-attempt2"},
	}, 2), "multiple artifacts for shard 0")
	s.ErrorContains(validateShardArtifacts([]github.Artifact{
		{Name: "junit-0"},
		{Name: "junit-2"},
	}, 2), "shard index outside [0, 2)")
	s.ErrorContains(validateShardArtifacts([]github.Artifact{
		{Name: "junit-0"},
		{Name: "junit-report"},
	}, 2), "missing a shard index")
}
