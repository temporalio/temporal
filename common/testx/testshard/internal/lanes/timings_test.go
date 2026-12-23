package lanes_test

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type timingsSuite struct {
	parallelsuite.Suite[*timingsSuite]
}

func TestTimings(t *testing.T) {
	parallelsuite.Run(t, &timingsSuite{})
}

func (s *timingsSuite) TestTimingsRoundTripAndAreDeterministic() {
	path := filepath.Join(s.T().TempDir(), lanes.TimingsFile)
	timingTable := map[string]lanes.Timings{
		"functional": {
			"example.com/one": {Tests: map[string]int64{"Suite/TestB": 2000, "Suite/TestA": 1500}},
			"example.com/two": {MS: 30},
		},
		"unit": {"example.com/three": {Tests: map[string]int64{}}},
	}
	s.NoError(lanes.WriteTimings(path, timingTable))
	first, err := os.ReadFile(path)
	s.NoError(err)
	s.Contains(string(first), "DO NOT EDIT")

	got, err := lanes.ReadTimings(path)
	s.NoError(err)
	s.Equal(timingTable, got)
	s.True(got["functional"].IsSplit("example.com/one"))
	s.Equal(int64(30), got["functional"].WholeMs("example.com/two"))
	s.Equal(timingTable["functional"].Tests("example.com/one"), got["functional"].Tests("example.com/one"))

	s.NoError(lanes.WriteTimings(path, got))
	second, err := os.ReadFile(path)
	s.NoError(err)
	s.Equal(string(first), string(second))
}

func (s *timingsSuite) TestReadTimingsMissingFileHasNoTimings() {
	timingTable, err := lanes.ReadTimings(filepath.Join(s.T().TempDir(), lanes.TimingsFile))
	s.NoError(err)
	s.Empty(timingTable)
}

func (s *timingsSuite) TestReadTimingsRejectsInvalidEntries() {
	for _, tc := range []struct {
		name, entry, want string
	}{
		{"both kinds", "{ms: 1, tests: {TestOne: 1}}", "exactly one of ms and tests"},
		{"both kinds with null", "{ms: null, tests: {}}", "exactly one of ms and tests"},
		{"neither kind", "{}", "exactly one of ms and tests"},
		{"null package", "null", "exactly one of ms and tests"},
		{"unknown key", "{ms: 1, extra: true}", "unknown package timing field"},
		{"duplicate key", "{ms: 1, ms: 2}", "already defined"},
		{"invalid package", "1", "cannot unmarshal"},
		{"null tests", "{tests: null}", "tests must be a map"},
		{"invalid tests", "{tests: [1]}", "tests must be a map"},
		{"zero package time", "{ms: 0}", "weight must be positive: 0"},
		{"negative package time", "{ms: -1}", "weight must be positive: -1"},
		{"fractional package time", "{ms: 1.5}", "weight must be an integer"},
		{"null package time", "{ms: null}", "weight must be an integer"},
		{"zero test time", "{tests: {TestOne: 0}}", `test "TestOne": weight must be positive: 0`},
		{"negative test time", "{tests: {TestOne: -1}}", `test "TestOne": weight must be positive: -1`},
		{"null test time", "{tests: {TestOne: null}}", `test "TestOne": weight must be an integer`},
		{"legacy format", "{TestOne: 10, TestTwo: 20}", "unsupported timings format: regenerate it with optimize-test-sharding"},
	} {
		s.Run(tc.name, func(s *timingsSuite) {
			path := filepath.Join(s.T().TempDir(), lanes.TimingsFile)
			data := "lanes: {functional: {example.com/one: " + tc.entry + "}}"
			s.NoError(os.WriteFile(path, []byte(data), 0o600))
			_, err := lanes.ReadTimings(path)
			s.ErrorContains(err, tc.want)
		})
	}
}

func (s *timingsSuite) TestReadTimingsRejectsUnknownTopLevelKey() {
	path := filepath.Join(s.T().TempDir(), lanes.TimingsFile)
	s.NoError(os.WriteFile(path, []byte("other: {}"), 0o600))
	_, err := lanes.ReadTimings(path)
	s.ErrorContains(err, "field other not found")
}
