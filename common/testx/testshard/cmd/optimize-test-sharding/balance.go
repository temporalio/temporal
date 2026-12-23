package main

import (
	"fmt"
	"log"
	"maps"
	"math"
	"slices"
	"strings"

	"go.temporal.io/testx/testshard/internal/lanes"
)

type testUnit struct {
	pkg  string
	name string
}

// updateTimings returns the lane's timings from the samples, if they balance the shards better
// than the current timings do, or the lane has none. The current timings are scored on the new
// durations, with the hash placing tests that they do not know, so that a table that has
// only fallen a little behind the tests is left alone.
func updateTimings(name string, lane lanes.Lane, shards int, current lanes.Timings, samples map[testUnit][]float64, threshold float64) (lanes.Timings, bool, error) {
	timings := make(lanes.Timings)
	for unit, durations := range samples {
		if lane.Contains(unit.pkg) {
			recordTest(timings, unit, median(durations))
		}
	}
	// Samples from before and after a change of the sharding units can hold both a unit and one
	// nested in it. The outer unit's duration includes the inner one, and at run time the inner
	// test follows its parent.
	for _, timing := range timings {
		pruneNestedUnits(timing.Tests)
	}
	for pkg, timing := range current {
		if lane.Contains(pkg) && timing.MS > 0 && !timings.IsSplit(pkg) {
			timings[pkg] = timing
		}
	}
	if err := checkDurations(lane, timings); err != nil {
		return nil, false, err
	}
	newMax := slices.Max(lanes.NewPlan(shards, lane.Split, timings).Loads(timings))
	if len(current) == 0 {
		log.Printf("%s: new timings (busiest shard %.1fs)", name, float64(newMax)/1000)
		return timings, true, nil
	}
	oldMax := slices.Max(lanes.NewPlan(shards, lane.Split, current).Loads(timings))
	if oldMax == 0 || newMax >= oldMax || float64(oldMax-newMax)/float64(oldMax) < threshold {
		log.Printf("%s: keeping the timings (busiest shard %.1fs)", name, float64(oldMax)/1000)
		return current, false, nil
	}
	log.Printf("%s: new timings (busiest shard %.1fs → %.1fs)", name, float64(oldMax)/1000, float64(newMax)/1000)
	return timings, true, nil
}

func checkDurations(lane lanes.Lane, timings lanes.Timings) error {
	for _, pkg := range lane.Packages {
		if !strings.Contains(pkg, "...") && lane.Contains(pkg) && timings.WholeMs(pkg) == 0 && len(timings.Tests(pkg)) == 0 {
			return fmt.Errorf("no test durations for package %q", pkg)
		}
	}
	return nil
}

func recordTest(timings lanes.Timings, unit testUnit, seconds float64) {
	tests := timings.Tests(unit.pkg)
	if tests == nil {
		tests = make(map[string]int64)
		timings[unit.pkg] = lanes.PackageTiming{Tests: tests}
	}
	tests[unit.name] = max(1, int64(math.Round(seconds*1000)))
}

func pruneNestedUnits[V any](units map[string]V) {
	hasUnit := func(name string) bool {
		_, ok := units[name]
		return ok
	}
	for name := range units {
		if nestedUnit(name, hasUnit) {
			delete(units, name)
		}
	}
}

func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}

// balanceRatio returns how much busier the busiest shard is than the average one, when the units
// with the given durations in seconds are assigned by the timings. A ratio of 1 is a perfect
// balance. It reports false when there are no timings or no durations to judge.
func balanceRatio(shards int, mode lanes.SplitMode, timings lanes.Timings, units map[testUnit]float64) (float64, bool) {
	if len(timings) == 0 || len(units) == 0 || shards < 1 {
		return 0, false
	}
	observed := make(lanes.Timings)
	for unit, seconds := range units {
		recordTest(observed, unit, seconds)
	}
	loads := lanes.NewPlan(shards, mode, timings).Loads(observed)
	var sum int64
	for _, load := range loads {
		sum += load
	}
	if sum == 0 {
		return 0, false
	}
	return float64(slices.Max(loads)) * float64(shards) / float64(sum), true
}

// logBalance reports, for each variant, how well the timings in force balance its shards: the
// median across the sampled runs of the busiest shard's load over the mean.
func logBalance(lane string, ratios map[string][]float64) {
	for _, variant := range slices.Sorted(maps.Keys(ratios)) {
		log.Printf("%s: variant %s: the busiest shard is %.2f times the mean (median of %d runs)",
			lane, variant, median(ratios[variant]), len(ratios[variant]))
	}
}
