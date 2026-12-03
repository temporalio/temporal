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

// runDurations returns the durations of a run's sharding units, and the number of shards that
// the run had. With requireAllShards, each variant of the run must have one artifact per shard.
func runDurations(ctx context.Context, repo string, id int64, pattern string, packages []string, requireAllShards bool) (map[testUnit]float64, int, error) {
	artifacts, err := github.ListRunArtifacts(ctx, repo, id)
	if err != nil {
		return nil, 0, err
	}
	artifacts = github.LatestAttemptArtifacts(artifacts, pattern)
	if len(artifacts) == 0 {
		return nil, 0, fmt.Errorf("%w for %q", errNoMatchingArtifacts, pattern)
	}
	variants := groupByVariant(artifacts)
	dir, err := os.MkdirTemp("", "testshard-run-*")
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// A unit is skipped by the shards that do not own it and timed by the one that does, so the
	// reports of all shards of a variant are read together. Variants, such as databases, run the
	// same tests with the same assignment, and each gets its own sample of a unit's duration.
	shards := 0
	sums := make(map[testUnit]float64)
	counts := make(map[testUnit]int)
	for _, variant := range slices.Sorted(maps.Keys(variants)) {
		var paths []string
		for _, artifact := range variants[variant] {
			if artifact.Expired {
				return nil, 0, fmt.Errorf("artifact %q expired", artifact.Name)
			}
			artifactDir := filepath.Join(dir, strconv.FormatInt(artifact.ID, 10))
			if err := os.Mkdir(artifactDir, 0o755); err != nil {
				return nil, 0, err
			}
			files, err := github.FetchArtifactFiles(ctx, repo, artifact.ID, artifactDir, func(name string) bool {
				return strings.EqualFold(path.Ext(name), ".xml")
			})
			if err != nil {
				return nil, 0, fmt.Errorf("artifact %q: %w", artifact.Name, err)
			}
			paths = append(paths, files...)
		}
		durations, variantShards, err := reportDurations(paths, packages)
		if err != nil {
			return nil, 0, fmt.Errorf("variant %q: %w", variant, err)
		}
		if requireAllShards && variantShards != 0 {
			if err := validateShardArtifacts(variants[variant], variantShards); err != nil {
				return nil, 0, fmt.Errorf("variant %q: %w", variant, err)
			}
		}
		if variantShards != 0 {
			if shards != 0 && shards != variantShards {
				return nil, 0, fmt.Errorf("variants disagree on the shard count: %d and %d", shards, variantShards)
			}
			shards = variantShards
		}
		for unit, seconds := range durations {
			sums[unit] += seconds
			counts[unit]++
		}
	}
	if len(sums) == 0 {
		return nil, 0, errors.New("artifacts contain no durations for the configured packages")
	}
	units := make(map[testUnit]float64, len(sums))
	for unit, sum := range sums {
		units[unit] = sum / float64(counts[unit])
	}
	return units, shards, nil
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
		variants[name] = append(variants[name], artifact)
	}
	return variants
}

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
