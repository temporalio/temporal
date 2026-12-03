package testshard

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAssignerPlacesTimedUnitsByLongestProcessingTime(t *testing.T) {
	t.Parallel()
	timings := Timings{"example.com/one": {"A": 9, "B": 7, "C": 6, "D": 5, "E": 5}, "example.com/two": {"F": 4}}
	a := NewAssigner(2, timings)

	// Heaviest first, each onto the least loaded shard: A→0, B→1, C→1 (loads 9, 13), D→0 (14, 13),
	// E→1 (14, 18), F→0 (18, 18).
	require.Equal(t, 0, a.Shard("example.com/one", "A"))
	require.Equal(t, 1, a.Shard("example.com/one", "B"))
	require.Equal(t, 1, a.Shard("example.com/one", "C"))
	require.Equal(t, 0, a.Shard("example.com/one", "D"))
	require.Equal(t, 1, a.Shard("example.com/one", "E"))
	require.Equal(t, 0, a.Shard("example.com/two", "F"))
	require.Equal(t, []int64{18, 18}, a.Loads(timings))
}

func TestAssignerIsDeterministic(t *testing.T) {
	t.Parallel()
	timings := Timings{"p": {}}
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		timings["p"][name] = 10 // Equal weights: only the tie-breaking rules decide.
	}
	want := NewAssigner(3, timings).assigned
	for range 20 {
		require.Equal(t, want, NewAssigner(3, timings).assigned)
	}
}

func TestAssignerHashesUnitsWithoutATiming(t *testing.T) {
	t.Parallel()
	a := NewAssigner(5, Timings{"p": {"timed": 100}})
	require.Equal(t, Index("new", 5), a.Shard("p", "new"))
	require.Equal(t, Index("timed", 5), NewAssigner(5, nil).Shard("p", "timed"))
	require.Equal(t, Index("new", 5), a.Shard("other", "new"))
}

func TestTimingsRoundTripAndAreDeterministic(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), TimingsFile)
	lanes := map[string]Timings{
		"functional": {"example.com/one": {"Suite/TestB": 2000, "Suite/TestA": 1500}},
		"xdc":        {"example.com/two": {"TestC": 30}},
	}
	require.NoError(t, WriteTimings(path, lanes))
	first, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(first), "DO NOT EDIT")

	got, err := ReadTimings(path)
	require.NoError(t, err)
	require.Equal(t, lanes, got)

	require.NoError(t, WriteTimings(path, got))
	second, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, string(first), string(second))
}

func TestReadTimingsMissingFileHasNoTimings(t *testing.T) {
	t.Parallel()
	lanes, err := ReadTimings(filepath.Join(t.TempDir(), TimingsFile))
	require.NoError(t, err)
	require.Empty(t, lanes)
}

func TestFromEnvForPackageUsesTheLaneTimings(t *testing.T) {
	const one, two = "example.com/one", "example.com/two"
	dir := t.TempDir()
	config := filepath.Join(dir, "test-shard.yml")
	require.NoError(t, os.WriteFile(config, []byte("lanes: {a: {shards: 2, packages: [example.com/one, example.com/two]}}"), 0600))
	timings := Timings{one: {"Heavy": 100, "Light": 1}, two: {"Middle": 60}}
	require.NoError(t, WriteTimings(TimingsPath(config), map[string]Timings{"a": timings}))
	t.Setenv(ConfigFileEnv, config)
	t.Setenv("TESTSHARD_COUNT", "2")

	// The lane's packages share the shards: Heavy→0, Middle→1, Light→1.
	for index, owns := range map[string]struct{ one, two []string }{
		"0": {one: []string{"Heavy"}},
		"1": {one: []string{"Light"}, two: []string{"Middle"}},
	} {
		t.Setenv("TESTSHARD_INDEX", index)
		first, err := FromEnvForPackage(one)
		require.NoError(t, err)
		second, err := FromEnvForPackage(two)
		require.NoError(t, err)
		for _, name := range []string{"Heavy", "Light"} {
			require.Equal(t, contains(owns.one, name), first.ShouldRunTest(name), "%s on shard %s", name, index)
		}
		require.Equal(t, contains(owns.two, "Middle"), second.ShouldRunTest("Middle"), "Middle on shard %s", index)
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
func randomTimings(r *rand.Rand) Timings {
	timings := make(Timings)
	for range r.IntN(61) {
		pkg := fmt.Sprintf("example.com/p%d", r.IntN(3))
		if timings[pkg] == nil {
			timings[pkg] = make(map[string]int64)
		}
		timings[pkg][fmt.Sprintf("Test%d/Test%d", r.IntN(1000), r.IntN(1000))] = 1 + r.Int64N(1_000_000)
	}
	return timings
}

func TestAssignPlacesEveryTimedUnitOnExactlyOneShard(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		assigned := assign(timings, shards)
		require.Len(t, assigned, len(timings))
		for pkg, units := range timings {
			require.Len(t, assigned[pkg], len(units))
			for name := range units {
				shard, ok := assigned[pkg][name]
				require.True(t, ok, "%s %s", pkg, name)
				require.True(t, shard >= 0 && shard < shards, "%s %s got shard %d of %d", pkg, name, shard, shards)
			}
		}
	}
}

func TestAssignIgnoresTheOrderThatUnitsWereInserted(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	for range 100 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		want := assign(timings, shards)

		reordered := make(Timings)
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
		require.Equal(t, want, assign(reordered, shards))
	}
}

// The busiest shard of any list schedule is at most the mean load plus the heaviest unit.
func TestAssignKeepsTheBusiestShardWithinTheListSchedulingBound(t *testing.T) {
	t.Parallel()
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
		loads := NewAssigner(shards, timings).Loads(timings)
		require.Len(t, loads, shards)
		// busiest <= sum/shards + heaviest, multiplied through by shards to stay in integers.
		require.LessOrEqual(t, slices.Max(loads)*int64(shards), sum+heaviest*int64(shards))
	}
}
