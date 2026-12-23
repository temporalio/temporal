package main

import (
	"fmt"
	"log"
	"maps"
	"math"
	"slices"

	"go.temporal.io/testx/testshard/internal/discover"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type testUnit struct {
	pkg  string
	name string
}

// candidateTimings selects the timing representation for each sampled package.
func candidateTimings(mode lanes.SplitMode, shards int, packages map[string]bool, units map[string]map[string]bool, observed lanes.Timings, minShare float64) (lanes.Timings, error) {
	if err := discover.CheckSplitAll(mode, packages); err != nil {
		return nil, err
	}
	if mode == lanes.SplitAll {
		for _, pkg := range slices.Sorted(maps.Keys(packages)) {
			if len(units[pkg]) == 0 {
				return nil, fmt.Errorf("package %s cannot be split: list mode found no units", pkg)
			}
		}
	}
	var total int64
	for _, timing := range observed {
		total += timing.MS
	}
	cutoff := minShare * float64(total) / float64(shards)
	candidate := make(lanes.Timings, len(observed))
	for pkg, timing := range observed {
		split := mode == lanes.SplitAll || (mode != lanes.SplitNone && packages[pkg] && len(units[pkg]) != 0 && float64(timing.MS) >= cutoff)
		if split {
			if timing.Tests == nil {
				timing.Tests = make(map[string]int64)
			}
			candidate[pkg] = lanes.PackageTiming{Tests: timing.Tests}
		} else {
			candidate[pkg] = lanes.PackageTiming{MS: timing.MS}
		}
	}
	return candidate, nil
}

// updateTimings keeps the current timings unless the candidate improves the busiest shard.
// Both plans use the same observations, with the hash placing units absent from their timings.
func updateTimings(name string, mode lanes.SplitMode, shards int, current, candidate, observed lanes.Timings) (lanes.Timings, bool) {
	newMax := slices.Max(lanes.NewPlan(shards, mode, candidate).Loads(observed))
	if len(current) == 0 {
		log.Printf("%s: new timings (busiest shard %.1fs)", name, float64(newMax)/1000)
		return candidate, true
	}
	oldMax := slices.Max(lanes.NewPlan(shards, mode, current).Loads(observed))
	if oldMax == 0 || float64(oldMax-newMax)/float64(oldMax) < minImprovement {
		log.Printf("%s: keeping the timings (busiest shard %.1fs)", name, float64(oldMax)/1000)
		return current, false
	}
	log.Printf("%s: new timings (busiest shard %.1fs → %.1fs)", name, float64(oldMax)/1000, float64(newMax)/1000)
	return candidate, true
}

func observedTimings[V any](samples map[testUnit]V, seconds func(V) float64) lanes.Timings {
	timings := make(lanes.Timings)
	for unit, sample := range samples {
		ms := max(1, int64(math.Round(seconds(sample)*1000)))
		timing := timings[unit.pkg]
		if unit.name == "" {
			timing.MS = ms
		} else {
			if timing.Tests == nil {
				timing.Tests = make(map[string]int64)
			}
			timing.Tests[unit.name] = ms
		}
		timings[unit.pkg] = timing
	}
	return timings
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
	observed := observedTimings(units, func(seconds float64) float64 { return seconds })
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
