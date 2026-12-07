package lanes_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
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

func (s *timingsSuite) TestAssignerPlacesTimedUnitsByLongestProcessingTime() {
	timings := lanes.Timings{"example.com/one": {"A": 9, "B": 7, "C": 6, "D": 5, "E": 5}, "example.com/two": {"F": 4}}
	a := lanes.NewAssigner(2, timings)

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
	timings := lanes.Timings{"p": {}}
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		timings["p"][name] = 10 // Equal weights: only the tie-breaking rules decide.
	}
	want := map[string]map[string]int{"p": {"a": 0, "b": 1, "c": 2, "d": 0, "e": 1, "f": 2, "g": 0, "h": 1}}
	for range 20 {
		s.Equal(want, shardAssignments(lanes.NewAssigner(3, timings), timings))
	}
}

func (s *timingsSuite) TestAssignerHashesUnitsWithoutATiming() {
	a := lanes.NewAssigner(5, lanes.Timings{"p": {"timed": 100}})
	s.Equal(lanes.Index("new", 5), a.Shard("p", "new"))
	s.Equal(lanes.Index("timed", 5), lanes.NewAssigner(5, nil).Shard("p", "timed"))
	s.Equal(lanes.Index("new", 5), a.Shard("other", "new"))
}

func (s *timingsSuite) TestTimingsRoundTripAndAreDeterministic() {
	path := filepath.Join(s.T().TempDir(), lanes.TimingsFile)
	timingTable := map[string]lanes.Timings{
		"functional": {"example.com/one": {"Suite/TestB": 2000, "Suite/TestA": 1500}},
		"xdc":        {"example.com/two": {"TestC": 30}},
	}
	s.NoError(lanes.WriteTimings(path, timingTable))
	first, err := os.ReadFile(path)
	s.NoError(err)
	s.Contains(string(first), "DO NOT EDIT")

	got, err := lanes.ReadTimings(path)
	s.NoError(err)
	s.Equal(timingTable, got)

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

func (s *timingsSuite) TestReadTimingsRejectsNonpositiveWeights() {
	for name, weight := range map[string]int{"zero": 0, "negative": -1} {
		s.Run(name, func(s *timingsSuite) {
			path := filepath.Join(s.T().TempDir(), lanes.TimingsFile)
			data := fmt.Sprintf("lanes: {functional: {example.com/one: {TestSuite/TestA: %d}}}", weight)
			s.NoError(os.WriteFile(path, []byte(data), 0600))
			_, err := lanes.ReadTimings(path)
			s.ErrorContains(err, fmt.Sprintf(`lane "functional", package "example.com/one", test "TestSuite/TestA": weight must be positive: %d`, weight))
		})
	}
}

// randomTimings returns a table of up to 60 units over a few packages, with weights in [1, 1e6].
func randomTimings(r *rand.Rand) lanes.Timings {
	timings := make(lanes.Timings)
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
		assigned := lanes.Assign(timings, shards)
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
		want := shardAssignments(lanes.NewAssigner(shards, timings), timings)

		reordered := make(lanes.Timings)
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
		s.Equal(want, shardAssignments(lanes.NewAssigner(shards, reordered), timings))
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
		loads := lanes.NewAssigner(shards, timings).Loads(timings)
		s.Len(loads, shards)
		// busiest <= sum/shards + heaviest, multiplied through by shards to stay in integers.
		s.LessOrEqual(slices.Max(loads)*int64(shards), sum+heaviest*int64(shards))
	}
}

// shardAssignments returns the shard of every timed unit.
func shardAssignments(assigner *lanes.Assigner, timings lanes.Timings) map[string]map[string]int {
	assigned := make(map[string]map[string]int, len(timings))
	for pkg, units := range timings {
		assigned[pkg] = make(map[string]int, len(units))
		for name := range units {
			assigned[pkg][name] = assigner.Shard(pkg, name)
		}
	}
	return assigned
}
