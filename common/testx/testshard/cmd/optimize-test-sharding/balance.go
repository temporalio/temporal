package main

import (
	"fmt"
	"log"
	"math"
	"slices"

	"go.temporal.io/testx/testshard"
)

type testUnit struct {
	pkg  string
	name string
}

// updateTimings returns the lane's timings from the samples, if they balance the shards better
// than the current timings do, or the lane has none. The current timings are scored on the new
// durations, with the hash placing tests that they do not know, so that a table that has
// only fallen a little behind the tests is left alone.
func updateTimings(name string, lane testshard.Lane, shards int, current testshard.Timings, samples map[testUnit][]float64, threshold float64) (testshard.Timings, bool, error) {
	pkgs := make(map[string]bool)
	for _, pkg := range lane.Packages {
		pkgs[pkg] = true
	}
	timings := make(testshard.Timings)
	for unit, durations := range samples {
		if !pkgs[unit.pkg] {
			continue
		}
		if timings[unit.pkg] == nil {
			timings[unit.pkg] = make(map[string]int64)
		}
		timings[unit.pkg][unit.name] = max(1, int64(math.Round(median(durations)*1000)))
	}
	// Samples from before and after a change of the sharding units can hold both a unit and one
	// nested in it. The outer unit's duration includes the inner one, and at run time the inner
	// test follows its parent.
	for pkg, units := range timings {
		for unit := range units {
			if nestedUnit(unit, func(outer string) bool { _, ok := units[outer]; return ok }) {
				delete(units, unit)
			}
		}
		timings[pkg] = units
	}
	for _, pkg := range lane.Packages {
		if len(timings[pkg]) == 0 {
			return current, false, fmt.Errorf("no test durations for package %q", pkg)
		}
	}
	newMax := slices.Max(testshard.NewAssigner(shards, timings).Loads(timings))
	if len(current) == 0 {
		log.Printf("%s: new timings (busiest shard %.1fs)", name, float64(newMax)/1000)
		return timings, true, nil
	}
	oldMax := slices.Max(testshard.NewAssigner(shards, current).Loads(timings))
	if oldMax == 0 || newMax >= oldMax || float64(oldMax-newMax)/float64(oldMax) < threshold {
		log.Printf("%s: keeping the timings (busiest shard %.1fs)", name, float64(oldMax)/1000)
		return current, false, nil
	}
	log.Printf("%s: new timings (busiest shard %.1fs → %.1fs)", name, float64(oldMax)/1000, float64(newMax)/1000)
	return timings, true, nil
}

func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}
