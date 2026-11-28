package main

import (
	"fmt"
	"log"
	"maps"
	"slices"

	"go.temporal.io/testx/testshard"
)

type testUnit struct {
	pkg  string
	name string
}

// updateSalt returns the lane with a better salt, if one beats the current salt by threshold.
// Identical test names in different packages hash to the same shard, so their durations add up.
func updateSalt(name string, lane testshard.Lane, samples map[testUnit][]float64, tries int, threshold float64) (testshard.Lane, bool, error) {
	pkgs := make(map[string]bool)
	for _, pkg := range lane.Packages {
		pkgs[pkg] = true
	}
	times := make(map[string]float64)
	seen := make(map[string]bool)
	for unit, samples := range samples {
		if !pkgs[unit.pkg] {
			continue
		}
		seen[unit.pkg] = true
		slices.Sort(samples)
		middle := len(samples) / 2
		median := samples[middle]
		if len(samples)%2 == 0 {
			median = (samples[middle-1] + median) / 2
		}
		times[unit.name] += median
	}
	for _, pkg := range lane.Packages {
		if !seen[pkg] {
			return lane, false, fmt.Errorf("no test durations for package %q", pkg)
		}
	}
	salt, ok := improvedSalt(name, lane.Salt, times, lane.Shards, tries, threshold)
	lane.Salt = salt
	return lane, ok, nil
}

func improvedSalt(target, current string, times map[string]float64, shards, tries int, threshold float64) (string, bool) {
	names := slices.Sorted(maps.Keys(times))
	currentMax := slices.Max(shardTotals(times, names, shards, current))
	best, bestMax := optimizeSalt(times, names, shards, tries)
	if currentMax == 0 || bestMax >= currentMax || (currentMax-bestMax)/currentMax < threshold {
		log.Printf("%s: keeping %q (busiest shard %.1fs)", target, current, currentMax)
		return current, false
	}
	log.Printf("%s: %q → %q (busiest shard %.1fs → %.1fs)", target, current, best, currentMax, bestMax)
	return best, true
}

func optimizeSalt(times map[string]float64, names []string, shards, tries int) (string, float64) {
	var best string
	var bestMax, bestSpread float64
	for i := range tries {
		salt := fmt.Sprintf("-salt-%d", i)
		totals := shardTotals(times, names, shards, salt)
		busiest := slices.Max(totals)
		spread := busiest - slices.Min(totals)
		if best == "" || busiest < bestMax || busiest == bestMax && spread < bestSpread {
			best, bestMax, bestSpread = salt, busiest, spread
		}
	}
	return best, bestMax
}

func shardTotals(times map[string]float64, names []string, shards int, salt string) []float64 {
	totals := make([]float64, shards)
	for _, name := range names {
		totals[testshard.Index(name, salt, shards)] += times[name]
	}
	return totals
}
