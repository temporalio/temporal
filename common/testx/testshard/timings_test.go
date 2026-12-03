package testshard_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
)

type timingsSuite struct {
	parallelsuite.Suite[*timingsSuite]
}

func TestTimings(t *testing.T) {
	parallelsuite.Run(t, &timingsSuite{})
}

func (s *timingsSuite) TestAssignerPlacesTimedUnitsByLongestProcessingTime() {
	timings := testshard.Timings{"example.com/one": {"A": 9, "B": 7, "C": 6, "D": 5, "E": 5}, "example.com/two": {"F": 4}}
	a := testshard.NewAssigner(2, timings)

	// Heaviest first, each onto the least loaded shard: A→0, B→1, C→1 (loads 9, 13), D→0 (14, 13),
	// E→1 (14, 18), F→0 (18, 18).
	s.Equal(0, a.Shard("example.com/one", "A"))
	s.Equal(1, a.Shard("example.com/one", "B"))
	s.Equal(1, a.Shard("example.com/one", "C"))
	s.Equal(0, a.Shard("example.com/one", "D"))
	s.Equal(1, a.Shard("example.com/one", "E"))
	s.Equal(0, a.Shard("example.com/two", "F"))
	s.Equal([]int64{18, 18}, a.Loads(timings))
}

func (s *timingsSuite) TestAssignerIsDeterministic() {
	timings := testshard.Timings{"p": {}}
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		timings["p"][name] = 10 // Equal weights: only the tie-breaking rules decide.
	}
	want := testshard.NewAssigner(3, timings).Assigned()
	for range 20 {
		s.Equal(want, testshard.NewAssigner(3, timings).Assigned())
	}
}

func (s *timingsSuite) TestAssignerHashesUnitsWithoutATiming() {
	a := testshard.NewAssigner(5, testshard.Timings{"p": {"timed": 100}})
	s.Equal(testshard.Index("new", 5), a.Shard("p", "new"))
	s.Equal(testshard.Index("timed", 5), testshard.NewAssigner(5, nil).Shard("p", "timed"))
	s.Equal(testshard.Index("new", 5), a.Shard("other", "new"))
}

func (s *timingsSuite) TestTimingsRoundTripAndAreDeterministic() {
	path := filepath.Join(s.T().TempDir(), testshard.TimingsFile)
	lanes := map[string]testshard.Timings{
		"functional": {"example.com/one": {"Suite/TestB": 2000, "Suite/TestA": 1500}},
		"xdc":        {"example.com/two": {"TestC": 30}},
	}
	s.NoError(testshard.WriteTimings(path, lanes))
	first, err := os.ReadFile(path)
	s.NoError(err)
	s.Contains(string(first), "DO NOT EDIT")

	got, err := testshard.ReadTimings(path)
	s.NoError(err)
	s.Equal(lanes, got)

	s.NoError(testshard.WriteTimings(path, got))
	second, err := os.ReadFile(path)
	s.NoError(err)
	s.Equal(string(first), string(second))
}

func (s *timingsSuite) TestReadTimingsMissingFileHasNoTimings() {
	lanes, err := testshard.ReadTimings(filepath.Join(s.T().TempDir(), testshard.TimingsFile))
	s.NoError(err)
	s.Empty(lanes)
}

func (s *timingsSuite) TestFromEnvForPackageUsesTheLaneTimings(parallelsuite.Sequential) {
	const one, two = "example.com/one", "example.com/two"
	dir := s.T().TempDir()
	config := filepath.Join(dir, "test-shard.yml")
	s.NoError(os.WriteFile(config, []byte("lanes: {a: {packages: [example.com/one, example.com/two]}}"), 0600))
	timings := testshard.Timings{one: {"Heavy": 100, "Light": 1}, two: {"Middle": 60}}
	s.NoError(testshard.WriteTimings(testshard.TimingsPath(config), map[string]testshard.Timings{"a": timings}))
	s.T().Setenv(testshard.ConfigFileEnv, config)
	s.T().Setenv("TESTSHARD_COUNT", "2")

	// The lane's packages share the shards: Heavy→0, Middle→1, Light→1.
	for index, owns := range map[string]struct{ one, two []string }{
		"0": {one: []string{"Heavy"}},
		"1": {one: []string{"Light"}, two: []string{"Middle"}},
	} {
		s.T().Setenv("TESTSHARD_INDEX", index)
		first, err := testshard.FromEnvForPackage(one)
		s.NoError(err)
		second, err := testshard.FromEnvForPackage(two)
		s.NoError(err)
		for _, name := range []string{"Heavy", "Light"} {
			s.Equal(contains(owns.one, name), first.ShouldRunTest(name), "%s on shard %s", name, index)
		}
		s.Equal(contains(owns.two, "Middle"), second.ShouldRunTest("Middle"), "Middle on shard %s", index)
	}
}

func contains(names []string, name string) bool {
	for _, n := range names {
		if n == name {
			return true
		}
	}
	return false
}

// randomTimings returns a table of up to 60 units over a few packages, with weights in [1, 1e6].
func randomTimings(r *rand.Rand) testshard.Timings {
	timings := make(testshard.Timings)
	for range r.IntN(61) {
		pkg := fmt.Sprintf("example.com/p%d", r.IntN(3))
		if timings[pkg] == nil {
			timings[pkg] = make(map[string]int64)
		}
		timings[pkg][fmt.Sprintf("Test%d/Test%d", r.IntN(1000), r.IntN(1000))] = 1 + r.Int64N(1_000_000)
	}
	return timings
}

func (s *timingsSuite) TestAssignPlacesEveryTimedUnitOnExactlyOneShard() {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		assigned := testshard.Assign(timings, shards)
		s.Len(assigned, len(timings))
		for pkg, units := range timings {
			s.Len(assigned[pkg], len(units))
			for name := range units {
				shard, ok := assigned[pkg][name]
				s.True(ok, "%s %s", pkg, name)
				s.True(shard >= 0 && shard < shards, "%s %s got shard %d of %d", pkg, name, shard, shards)
			}
		}
	}
}

func (s *timingsSuite) TestAssignIgnoresTheOrderThatUnitsWereInserted() {
	r := rand.New(rand.NewPCG(3, 4))
	for range 100 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		want := testshard.Assign(timings, shards)

		reordered := make(testshard.Timings)
		pkgs := make([]string, 0, len(timings))
		for pkg := range timings {
			pkgs = append(pkgs, pkg)
		}
		r.Shuffle(len(pkgs), func(i, j int) { pkgs[i], pkgs[j] = pkgs[j], pkgs[i] })
		for _, pkg := range pkgs {
			names := make([]string, 0, len(timings[pkg]))
			for name := range timings[pkg] {
				names = append(names, name)
			}
			r.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
			reordered[pkg] = make(map[string]int64)
			for _, name := range names {
				reordered[pkg][name] = timings[pkg][name]
			}
		}
		s.Equal(want, testshard.Assign(reordered, shards))
	}
}

// The busiest shard of any list schedule is at most the mean load plus the heaviest unit.
func (s *timingsSuite) TestAssignKeepsTheBusiestShardWithinTheListSchedulingBound() {
	r := rand.New(rand.NewPCG(5, 6))
	for range 200 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		var sum, heaviest int64
		for _, units := range timings {
			for _, weight := range units {
				sum += weight
				heaviest = max(heaviest, weight)
			}
		}
		loads := testshard.NewAssigner(shards, timings).Loads(timings)
		s.Len(loads, shards)
		// busiest <= sum/shards + heaviest, multiplied through by shards to stay in integers.
		s.LessOrEqual(slices.Max(loads)*int64(shards), sum+heaviest*int64(shards))
	}
}
