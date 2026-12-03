package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go.temporal.io/testx/github"
)

var errNoMatchingArtifacts = errors.New("no matching artifacts")

// runResult is what one workflow run says about the sharding units of a lane.
type runResult struct {
	// units holds the duration of each unit in seconds, combined over the variants that ran it.
	units map[testUnit]float64
	// shards is the number of shards that the run had.
	shards int
	// variants holds the durations of each variant on its own, by variant name.
	variants map[string]map[testUnit]float64
}

// runDurations returns the durations of a run's sharding units. With requireAllShards, each
// variant of the run must have one artifact per shard.
func runDurations(ctx context.Context, repo string, id int64, pattern string, packages []string, requireAllShards bool, variantWeight string) (runResult, error) {
	artifacts, err := github.ListRunArtifacts(ctx, repo, id)
	if err != nil {
		return runResult{}, err
	}
	artifacts = github.LatestAttemptArtifacts(artifacts, pattern)
	if len(artifacts) == 0 {
		return runResult{}, fmt.Errorf("%w for %q", errNoMatchingArtifacts, pattern)
	}
	dir, err := os.MkdirTemp("", "testshard-run-*")
	if err != nil {
		return runResult{}, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// A unit is skipped by the shards that do not own it and timed by the one that does, so the
	// reports of all shards of a variant are read together. Variants, such as databases, run the
	// same tests with the same assignment, and each gets its own sample of a unit's duration.
	shards := 0
	perVariant := make(map[string]map[testUnit]float64)
	variants := groupByVariant(artifacts)
	for _, variant := range slices.Sorted(maps.Keys(variants)) {
		paths, err := fetchReports(ctx, repo, dir, variants[variant])
		if err != nil {
			return runResult{}, err
		}
		durations, variantShards, err := reportDurations(paths, packages)
		if err == nil && requireAllShards && variantShards != 0 {
			err = validateShardArtifacts(variants[variant], variantShards)
		}
		if err == nil {
			shards, err = agreeOnShards(shards, variantShards)
		}
		if err != nil {
			return runResult{}, fmt.Errorf("variant %q: %w", variant, err)
		}
		perVariant[variant] = durations
	}
	units, err := combineVariants(perVariant, variantWeight)
	if err != nil {
		return runResult{}, err
	}
	if len(units) == 0 {
		return runResult{}, errors.New("artifacts contain no durations for the configured packages")
	}
	return runResult{units: units, shards: shards, variants: perVariant}, nil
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

// fetchReports downloads the JUnit reports of the artifacts into directories under dir.
func fetchReports(ctx context.Context, repo, dir string, artifacts []github.Artifact) ([]string, error) {
	var paths []string
	for _, artifact := range artifacts {
		if artifact.Expired {
			return nil, fmt.Errorf("artifact %q expired", artifact.Name)
		}
		artifactDir := filepath.Join(dir, strconv.FormatInt(artifact.ID, 10))
		if err := os.Mkdir(artifactDir, 0o755); err != nil {
			return nil, err
		}
		files, err := github.FetchArtifactFiles(ctx, repo, artifact.ID, artifactDir, func(name string) bool {
			return strings.EqualFold(path.Ext(name), ".xml")
		})
		if err != nil {
			return nil, fmt.Errorf("artifact %q: %w", artifact.Name, err)
		}
		paths = append(paths, files...)
	}
	return paths, nil
}

// Ways to combine the durations that the variants of a run report for the same unit.
const (
	// weightMax uses the longest duration, which balances the shards of the slowest variant.
	// The workflow finishes when its slowest job does, so that variant sets the pace.
	weightMax = "max"
	// weightMean uses the average, which balances the shards of the average variant.
	weightMean = "mean"
)

// combineVariants returns one duration per unit from the durations of each variant.
func combineVariants(variants map[string]map[testUnit]float64, how string) (map[testUnit]float64, error) {
	if how != weightMax && how != weightMean {
		return nil, fmt.Errorf("unknown variant weight %q, want %q or %q", how, weightMax, weightMean)
	}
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
		if how == weightMax {
			units[unit] = maxes[unit]
		} else {
			units[unit] = sums[unit] / float64(counts[unit])
		}
	}
	return units, nil
}

// groupByVariant groups the artifacts of one run by what they share besides the shard index and
// the job: for example the database that the shards ran against.
func groupByVariant(artifacts []github.Artifact) map[string][]github.Artifact {
	variants := make(map[string][]github.Artifact)
	for _, artifact := range artifacts {
		name := artifact.Name
		if parts := strings.Split(name, "--"); len(parts) >= 5 {
			name = strings.Join(parts[4:], "--")
		}
		name = labeledShardIndex.ReplaceAllString(name, "-")
		name = tripleDash.ReplaceAllString(name, "--")
		variants[name] = append(variants[name], artifact)
	}
	return variants
}

var tripleDash = regexp.MustCompile(`-{3,}`)

var (
	labeledShardIndex  = regexp.MustCompile(`(?:^|[-_])shard[-_]?([0-9]+)(?:[-_]|$)`)
	trailingShardIndex = regexp.MustCompile(`[-_]([0-9]+)$`)
)

func validateShardArtifacts(artifacts []github.Artifact, count int) error {
	if len(artifacts) != count {
		return fmt.Errorf("expected %d shard artifacts, found %d", count, len(artifacts))
	}
	seen := make(map[int]string, count)
	for _, artifact := range artifacts {
		match := labeledShardIndex.FindStringSubmatch(artifact.Name)
		if match == nil {
			match = trailingShardIndex.FindStringSubmatch(artifact.Name)
		}
		if match == nil {
			return fmt.Errorf("artifact %q is missing a shard index", artifact.Name)
		}
		index, err := strconv.Atoi(match[1])
		if err != nil || index >= count {
			return fmt.Errorf("artifact %q has a shard index outside [0, %d)", artifact.Name, count)
		}
		if previous, ok := seen[index]; ok {
			return fmt.Errorf("multiple artifacts for shard %d: %q and %q", index, previous, artifact.Name)
		}
		seen[index] = artifact.Name
	}
	return nil
}
