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

func updateSalts(config testshard.Config, selected []string, samples map[testUnit][]float64, shards, tries int, threshold float64) (bool, error) {
	durations := make(map[string]map[string]float64)
	for unit, samples := range samples {
		slices.Sort(samples)
		middle := len(samples) / 2
		median := samples[middle]
		if len(samples)%2 == 0 {
			median = (samples[middle-1] + median) / 2
		}
		if durations[unit.pkg] == nil {
			durations[unit.pkg] = make(map[string]float64)
		}
		durations[unit.pkg][unit.name] = median
	}
	for _, pkg := range selected {
		if len(durations[pkg]) == 0 {
			return false, fmt.Errorf("no test durations for package %q", pkg)
		}
	}

	groups := make(map[string]map[string]float64)
	changed := false
	for _, pkg := range selected {
		settings := config.Packages[pkg]
		if settings.Group != "" {
			if groups[settings.Group] == nil {
				groups[settings.Group] = make(map[string]float64)
			}
			for name, seconds := range durations[pkg] {
				// Identical test names in a group hash to the same shard.
				groups[settings.Group][name] += seconds
			}
			continue
		}
		if salt, ok := improvedSalt(pkg, settings.Salt, durations[pkg], shards, tries, threshold); ok {
			settings.Salt = salt
			config.Packages[pkg] = settings
			changed = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(groups)) {
		group := config.Groups[name]
		if salt, ok := improvedSalt(name, group.Salt, groups[name], shards, tries, threshold); ok {
			group.Salt = salt
			config.Groups[name] = group
			changed = true
		}
	}
	return changed, nil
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
