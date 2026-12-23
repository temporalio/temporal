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
	"gopkg.in/yaml.v3"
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

func (s *reportsSuite) TestReportDurations() {
	root := filepath.Join("testdata", "reports")
	entries, err := os.ReadDir(root)
	s.NoError(err)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		s.Run(entry.Name(), func(s *reportsSuite) {
			dir := filepath.Join(root, entry.Name())
			files, err := filepath.Glob(filepath.Join(dir, "shard-*.xml"))
			s.NoError(err)
			s.NotEmpty(files, "no shard-*.xml files in %s", dir)

			wantPath := filepath.Join(dir, "want.yaml")
			data, err := os.ReadFile(wantPath)
			s.NoError(err)
			var want struct {
				Packages  []string                   `yaml:"packages"`
				Units     map[string]map[string]bool `yaml:"units"`
				Durations []struct {
					Package string  `yaml:"package"`
					Test    string  `yaml:"test"`
					Seconds float64 `yaml:"seconds"`
				} `yaml:"durations"`
			}
			s.NoError(yaml.Unmarshal(data, &want), "parsing %s", wantPath)
			wantDurations := make(map[testUnit]float64, len(want.Durations))
			for _, duration := range want.Durations {
				wantDurations[testUnit{pkg: duration.Package, name: duration.Test}] = duration.Seconds
			}

			packages := make(map[string]bool)
			for _, pkg := range want.Packages {
				packages[pkg] = true
			}
			var artifacts []github.FetchedArtifact
			for _, file := range files {
				artifacts = append(artifacts, github.FetchedArtifact{Paths: []string{file}})
			}
			durations, err := reportDurations(artifacts, packages, want.Units)
			s.NoError(err)
			s.Equal(wantDurations, durations)
		})
	}
}

func (s *reportsSuite) TestReportDurationsIgnoreSkippedTestcases() {
	path := s.writeReport(`<testsuite name="example.com/one">
	  <testcase name="TestPlain" time="11"><skipped message="requires a database"/></testcase>
	  <testcase name="TestOther" time="5" />
	</testsuite>`)

	durations, err := reportDurations([]github.FetchedArtifact{{Paths: []string{path}}}, map[string]bool{"example.com/one": false}, nil)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{pkg: "example.com/one"}: 5}, durations)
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

	combine, err := parseVariantWeight(weightMax)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{pkg, "TestSlowOnCassandra"}: 10, {pkg, "TestEverywhere"}: 4, {pkg, "TestOnlyHere"}: 6}, combine(variants))

	combine, err = parseVariantWeight(weightMean)
	s.NoError(err)
	s.Equal(map[testUnit]float64{{pkg, "TestSlowOnCassandra"}: 6, {pkg, "TestEverywhere"}: 4, {pkg, "TestOnlyHere"}: 6}, combine(variants))

	_, err = parseVariantWeight("median")
	s.ErrorContains(err, `unknown variant weight "median"`)
}

func (s *reportsSuite) TestDurationAfterAddingAReport() {
	const pkg = "example.com/one"
	r := newReports(map[string]bool{pkg: true})
	s.NoError(r.addFile(s.writeReport(`<testsuite name="example.com/one">
		<testcase name="TestOne/child" time="3"/>
		<testcase name="TestTwo/child" time="7"/>
	</testsuite>`)))

	seconds, ok := r.duration(pkg, "TestOne")
	s.True(ok)
	s.InDelta(3.0, seconds, 1e-9)
	seconds, ok = r.duration(pkg, "TestTwo")
	s.True(ok)
	s.InDelta(7.0, seconds, 1e-9)

	s.NoError(r.addFile(s.writeReport(`<testsuite name="example.com/one">
		<testcase name="TestOne/child/grandchild" time="5"/>
	</testsuite>`)))
	seconds, ok = r.duration(pkg, "TestOne")
	s.True(ok)
	s.InDelta(5.0, seconds, 1e-9)
}

func (s *reportsSuite) TestReportsRequireAtLeastOneFile() {
	_, err := reportDurations([]github.FetchedArtifact{{}}, nil, nil)
	s.ErrorContains(err, "no JUnit XML files")
}
