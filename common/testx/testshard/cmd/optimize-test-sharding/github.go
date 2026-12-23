package main

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"

	"go.temporal.io/testx/github"
)

// runResult is what one workflow run says about the sharding units of a lane.
type runResult struct {
	// shards is the number of shards that the run had.
	shards int
	// variants holds the durations of each variant on its own, by variant name.
	variants map[string]map[testUnit]float64
}

// runDurations returns the durations of a run's sharding units. With requireAllShards, each
// variant of the run must have one artifact per shard.
func runDurations(ctx context.Context, repo string, id int64, pattern string, packages map[string]bool, units map[string]map[string]bool, requireAllShards bool) (runResult, error) {
	variants, cleanup, err := github.FetchRunVariants(ctx, repo, id, pattern, github.IsXML)
	defer cleanup()
	if err != nil && variants == nil {
		return runResult{}, err
	}

	// A unit is skipped by the shards that do not own it and timed by the one that does, so the
	// reports of all shards of a variant are read together. Variants, such as databases, run the
	// same tests with the same assignment, and each gets its own sample of a unit's duration.
	shards := 0
	perVariant := make(map[string]map[testUnit]float64)
	for _, variant := range variants {
		if variant.Err != nil {
			return runResult{}, variant.Err
		}
		variantShards := shardCount(variant.Artifacts)
		durations, err := reportDurations(variant.Artifacts, packages, units)
		if err == nil && requireAllShards {
			err = github.ValidateShardArtifacts(variant.Source(), variantShards)
		}
		if err == nil {
			shards, err = agreeOnShards(shards, variantShards)
		}
		if err != nil {
			return runResult{}, fmt.Errorf("variant %q: %w", variant.Name, err)
		}
		perVariant[variant.Name] = durations
	}
	return runResult{shards: shards, variants: perVariant}, nil
}

// shardCount uses the largest zero-based artifact index, or the artifact count
// when the names have no indexes.
func shardCount(artifacts []github.FetchedArtifact) int {
	count := len(artifacts)
	for _, artifact := range artifacts {
		if index, ok := github.ShardIndex(artifact.Artifact.Name); ok && index < math.MaxInt {
			count = max(count, index+1)
		}
	}
	return count
}

// agreeOnShards returns the shard count of the variants so far, once a variant with the next
// count joins them. A count of zero means that the variant did not say.
func agreeOnShards(current, next int) (int, error) {
	if next == 0 {
		return current, nil
	}
	if current != 0 && current != next {
		return 0, fmt.Errorf("variants disagree on the shard count: %d and %d", current, next)
	}
	return next, nil
}

// Ways to combine the durations that the variants of a run report for the same unit.
const (
	// weightMax uses the longest duration, which balances the shards of the slowest variant.
	// The workflow finishes when its slowest job does, so that variant sets the pace.
	weightMax = "max"
	// weightMean uses the average, which balances the shards of the average variant.
	weightMean = "mean"
)

type variantCombiner func(map[string]map[testUnit]float64) map[testUnit]float64

func parseVariantWeight(how string) (variantCombiner, error) {
	if how != weightMax && how != weightMean {
		return nil, fmt.Errorf("unknown variant weight %q, want %q or %q", how, weightMax, weightMean)
	}
	return func(variants map[string]map[testUnit]float64) map[testUnit]float64 {
		return combineVariants(variants, how == weightMean)
	}, nil
}

// combineVariants returns one duration per unit from the durations of each variant.
func combineVariants(variants map[string]map[testUnit]float64, mean bool) map[testUnit]float64 {
	sums := make(map[testUnit]float64)
	maxes := make(map[testUnit]float64)
	counts := make(map[testUnit]int)
	for _, variant := range slices.Sorted(maps.Keys(variants)) { // sorted so that the float sums are reproducible
		for unit, seconds := range variants[variant] {
			sums[unit] += seconds
			maxes[unit] = max(maxes[unit], seconds)
			counts[unit]++
		}
	}
	units := make(map[testUnit]float64, len(sums))
	for unit := range sums {
		if mean {
			units[unit] = sums[unit] / float64(counts[unit])
		} else {
			units[unit] = maxes[unit]
		}
	}
	return units
}
