package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"go.temporal.io/testx/github"
)

var errNoMatchingArtifacts = errors.New("no matching artifacts")

func runDurations(ctx context.Context, repo string, id int64, pattern string, packages []string, expectedShards int) (map[testUnit]float64, error) {
	artifacts, err := github.ListRunArtifacts(ctx, repo, id)
	if err != nil {
		return nil, err
	}
	artifacts = github.LatestAttemptArtifacts(artifacts, pattern)
	if len(artifacts) == 0 {
		return nil, fmt.Errorf("%w for %q", errNoMatchingArtifacts, pattern)
	}
	if expectedShards > 0 {
		if err := validateShardArtifacts(artifacts, expectedShards); err != nil {
			return nil, err
		}
	}

	dir, err := os.MkdirTemp("", "testshard-run-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// A unit is skipped by the shards that do not own it and timed by the one that does, so
	// the reports of all shards have to be read together.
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
	units, err := reportDurations(paths, packages)
	if err != nil {
		return nil, err
	}
	if len(units) == 0 {
		return nil, errors.New("artifacts contain no durations for the configured packages")
	}
	return units, nil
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
