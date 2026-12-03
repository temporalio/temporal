package testshard

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAssignerPlacesTimedUnitsByLongestProcessingTime(t *testing.T) {
	t.Parallel()
	timings := Timings{"example.com/one": {"A": 9, "B": 7, "C": 6, "D": 5, "E": 5}, "example.com/two": {"F": 4}}
	a := NewAssigner("salt", 2, timings)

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
	want := NewAssigner("salt", 3, timings).assigned
	for range 20 {
		require.Equal(t, want, NewAssigner("salt", 3, timings).assigned)
	}
}

func TestAssignerHashesUnitsWithoutATiming(t *testing.T) {
	t.Parallel()
	a := NewAssigner("salt", 5, Timings{"p": {"timed": 100}})
	require.Equal(t, Index("new", "salt", 5), a.Shard("p", "new"))
	require.Equal(t, Index("timed", "salt", 5), NewAssigner("salt", 5, nil).Shard("p", "timed"))
	require.Equal(t, Index("new", "salt", 5), a.Shard("other", "new"))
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
	require.NoError(t, os.WriteFile(config, []byte("lanes: {a: {shards: 2, salt: s, packages: [example.com/one, example.com/two]}}"), 0600))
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
