package main

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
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

	durations, shards, err := reportDurations([]string{shardOne, shardTwo}, []string{"example.com/one", "example.com/two"})
	s.NoError(err)
	s.Equal(2, shards)
	s.Equal(map[testUnit]float64{
		{"example.com/one", "TestSuite/TestMethod"}: 15, // A suite method that a shard skips is a unit.
		{"example.com/one", "TestSuite/TestOther"}:  5,  // The longest run of the final attempt and its retries.
		{"example.com/one", "TestParent"}:           20, // A parent that shards as a whole is one unit; its children are not.
		{"example.com/two", "TestSuite/TestMethod"}: 7,
		// TestEverywhere runs on every shard, and the unconfigured package is not in the lane.
	}, durations)
}

func (s *reportsSuite) TestReportDurationsSumTheLeavesOfAParentWithoutACase() {
	skipping := `<skipped message="Skipping %s in test shard 1/2 (it runs in 2)"/>`
	shardOne := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestSuite/TestMethod" time="0">` + fmt.Sprintf(skipping, "TestSuite/TestMethod") + `</testcase>
	  <testcase name="TestSuite/TestMethod/inner" time="0">` + fmt.Sprintf(skipping, "TestSuite/TestMethod/inner") + `</testcase>
	</testsuite>`)
	// The passing parent has no case of its own, only its leaves do.
	shardTwo := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestSuite/TestMethod/a" time="3" />
	  <testcase name="TestSuite/TestMethod/b" time="4" />
	  <testcase name="TestSuite/TestMethod/inner/c" time="2" />
	</testsuite>`)

	durations, _, err := reportDurations([]string{shardOne, shardTwo}, []string{"example.com/one"})
	s.NoError(err)
	// TestMethod/inner is a unit too, but its time is inside TestMethod.
	s.Equal(map[testUnit]float64{{"example.com/one", "TestSuite/TestMethod"}: 9}, durations)
}

func (s *reportsSuite) TestReportDurationsOfARetriedTestAreThoseOfItsLongestAttempt() {
	skipping := `<skipped message="Skipping TestFlaky in test shard 1/2 (it runs in 2)"/>`
	owner := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestFlaky" time="3" />
	  <testcase name="TestFlaky (retry 1) (final)" time="7" />
	</testsuite>`)
	other := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestFlaky" time="0">` + skipping + `</testcase></testsuite>`)

	durations, _, err := reportDurations([]string{owner, other}, []string{"example.com/one"})
	s.NoError(err)
	s.Equal(map[testUnit]float64{{"example.com/one", "TestFlaky"}: 7}, durations)
}

func (s *reportsSuite) TestReportDurationsSumLeavesWithinOneAttempt() {
	// The first attempt fails after a second without any subtests, so its parent keeps a case. The
	// retry passes, so only its leaves have cases. The unit weighs what the retry took.
	owner := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestSuite/TestMethod" time="1"><failure message="boom"/></testcase>
	  <testcase name="TestSuite/TestMethod/a (retry 1) (final)" time="30" />
	  <testcase name="TestSuite/TestMethod/b (retry 1) (final)" time="30" />
	</testsuite>`)
	other := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestSuite/TestMethod" time="0">` +
		`<skipped message="Skipping TestSuite/TestMethod in test shard 1/2 (it runs in 2)"/></testcase></testsuite>`)

	durations, _, err := reportDurations([]string{owner, other}, []string{"example.com/one"})
	s.NoError(err)
	s.Equal(map[testUnit]float64{{"example.com/one", "TestSuite/TestMethod"}: 60}, durations)
}

func (s *reportsSuite) TestReportDurationsFindThePackageOfARetriedSuite() {
	// Without a classname, the package comes from the suite, which carries the attempt too.
	owner := s.writeReport(`<testsuite name="example.com/one (retry 1) (final)">
	  <testcase name="TestOne (retry 1) (final)" time="4" />
	</testsuite>`)
	other := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestOne" time="0">` +
		`<skipped message="Skipping TestOne in test shard 1/2 (it runs in 2)"/></testcase></testsuite>`)

	durations, _, err := reportDurations([]string{owner, other}, []string{"example.com/one"})
	s.NoError(err)
	s.Equal(map[testUnit]float64{{"example.com/one", "TestOne"}: 4}, durations)
}

func (s *reportsSuite) TestReportDurationsIgnoreSkipsThatAreNotSharding() {
	path := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestPlain" time="0"><skipped message="requires a database"/></testcase>
	  <testcase name="TestOther" time="5" />
	</testsuite>`)

	durations, _, err := reportDurations([]string{path}, []string{"example.com/one"})
	s.NoError(err)
	s.Empty(durations)
}

func (s *reportsSuite) TestLeafSecondsMatchesBruteForce() {
	r := rand.New(rand.NewPCG(7, 8))
	for range 100 {
		ran := make(map[string]float64)
		for range r.IntN(30) {
			name := fmt.Sprintf("T%d", r.IntN(4))
			for range r.IntN(3) {
				name += fmt.Sprintf("/s%d", r.IntN(3))
			}
			ran[name] = float64(r.IntN(100))
		}
		want := make(map[string]float64)
		for name, seconds := range ran {
			leaf := true
			for other := range ran {
				if strings.HasPrefix(other, name+"/") {
					leaf = false
				}
			}
			if !leaf {
				continue
			}
			for i := range len(name) {
				if name[i] == '/' {
					want[name[:i]] += seconds
				}
			}
		}
		s.Equal(want, leafSeconds(ran), "durations %v", ran)
	}
}

func (s *reportsSuite) TestCombineVariantsWeighsTheSlowestOrTheAverageVariant() {
	const pkg = "example.com/one"
	variants := map[string]map[testUnit]float64{
		"cass_es":    {{pkg, "TestSlowOnCassandra"}: 10, {pkg, "TestEverywhere"}: 4},
		"postgres12": {{pkg, "TestSlowOnCassandra"}: 2, {pkg, "TestEverywhere"}: 4, {pkg, "TestOnlyHere"}: 6},
	}

	got, err := combineVariants(variants, weightMax)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{pkg, "TestSlowOnCassandra"}: 10, {pkg, "TestEverywhere"}: 4, {pkg, "TestOnlyHere"}: 6}, got)

	got, err = combineVariants(variants, weightMean)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{pkg, "TestSlowOnCassandra"}: 6, {pkg, "TestEverywhere"}: 4, {pkg, "TestOnlyHere"}: 6}, got)

	_, err = combineVariants(variants, "median")
	s.ErrorContains(err, `unknown variant weight "median"`)
}

func (s *reportsSuite) TestGroupByVariantSeparatesDatabasesButNotShardsOrJobs() {
	artifacts := []github.Artifact{
		{Name: "junit-xml--10--11--1--cass_es--shard0--functional-test"},
		{Name: "junit-xml--10--12--1--cass_es--shard1--functional-test"},
		{Name: "junit-xml--10--13--1--sqlite--shard0--functional-test"},
		{Name: "junit-xml--10--14--1--sqlite--shard1--functional-test"},
	}
	groups := groupByVariant(artifacts)
	s.Len(groups, 2)
	for _, group := range groups {
		s.Len(group, 2)
		s.NoError(validateShardArtifacts(group, 2))
	}
}

func (s *reportsSuite) TestReportDurationsDropUnitsThatNoShardRan() {
	path := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestOnlySkipped" time="0"><skipped message="Skipping TestOnlySkipped in test shard 1/2 (it runs in 2)"/></testcase>
	</testsuite>`)

	durations, _, err := reportDurations([]string{path}, []string{"example.com/one"})
	s.NoError(err)
	s.Empty(durations)
}

func (s *reportsSuite) TestReportDurationsRejectReportsThatDisagreeOnTheShardCount() {
	one := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestOne" time="0">` +
		`<skipped message="Skipping TestOne in test shard 1/2 (it runs in 2)"/></testcase></testsuite>`)
	other := s.writeReport(`<testsuite name="example.com/one"><testcase name="TestOne" time="0">` +
		`<skipped message="Skipping TestOne in test shard 1/3 (it runs in 2)"/></testcase></testsuite>`)

	_, _, err := reportDurations([]string{one, other}, []string{"example.com/one"})
	s.ErrorContains(err, "disagree on the shard count")
}

func (s *reportsSuite) TestReportsRequireAtLeastOneFile() {
	_, _, err := reportDurations(nil, []string{"example.com/one"})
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
