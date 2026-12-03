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

func (s *reportsSuite) TestReportDurationsAreTheTestsThatShardsSkip() {
	// One run, two shards. Each shard skips the units that the other one owns, and says so.
	shardOne := s.writeReport(`<testsuites>
	  <testsuite name="example.com/one">
	    <testcase name="TestSuite/TestMethod" time="15" />
	    <testcase name="TestSuite/TestOther" time="0"><skipped message="x.go:1: Skipping TestSuite/TestOther in test shard 1/2 (it runs in 2)"/></testcase>
	    <testcase name="TestParent" time="0"><skipped message="x.go:1: Skipping TestParent in test shard 1/2 (it runs in 2)"/></testcase>
	    <testcase name="TestEverywhere" time="9" />
	  </testsuite>
	  <testsuite name="other">
	    <testcase classname="example.com/two" name="TestSuite/TestMethod" time="7" />
	    <testcase classname="unconfigured" name="TestIgnored" time="60"><skipped message="Skipping TestIgnored in test shard 1/2 (it runs in 2)"/></testcase>
	  </testsuite>
	</testsuites>`)
	shardTwo := s.writeReport(`<testsuites>
	  <testsuite name="example.com/one">
	    <testcase name="TestSuite/TestMethod" time="0"><skipped message="x.go:1: Skipping TestSuite/TestMethod in test shard 2/2 (it runs in 1)"/></testcase>
	    <testcase name="TestSuite/TestOther (retry 1)" time="4" />
	    <testcase name="TestSuite/TestOther (final)" time="5" />
	    <testcase name="TestParent" time="20" />
	    <testcase name="TestParent/child" time="4" />
	    <testcase name="TestEverywhere" time="8" />
	  </testsuite>
	  <testsuite name="other">
	    <testcase classname="example.com/two" name="TestSuite/TestMethod" time="0"><skipped message="Skipping TestSuite/TestMethod in test shard 2/2 (it runs in 1)"/></testcase>
	  </testsuite>
	</testsuites>`)

	durations, err := reportDurations([]string{shardOne, shardTwo}, []string{"example.com/one", "example.com/two"})
	s.NoError(err)
	s.Equal(map[testUnit]float64{
		{"example.com/one", "TestSuite/TestMethod"}: 15, // A suite method that a shard skips is a unit.
		{"example.com/one", "TestSuite/TestOther"}:  5,  // The longest run of the final attempt and its retries.
		{"example.com/one", "TestParent"}:           20, // A parent that shards as a whole is one unit; its children are not.
		{"example.com/two", "TestSuite/TestMethod"}: 7,
		// TestEverywhere runs on every shard, and the unconfigured package is not in the lane.
	}, durations)
}

func (s *reportsSuite) TestReportDurationsDropUnitsThatNoShardRan() {
	path := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestOnlySkipped" time="0"><skipped message="Skipping TestOnlySkipped in test shard 1/2 (it runs in 2)"/></testcase>
	</testsuite>`)

	durations, err := reportDurations([]string{path}, []string{"example.com/one"})
	s.NoError(err)
	s.Empty(durations)
}

func (s *reportsSuite) TestReportsRequireAtLeastOneFile() {
	_, err := reportDurations(nil, []string{"example.com/one"})
	s.ErrorContains(err, "no JUnit XML files")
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
