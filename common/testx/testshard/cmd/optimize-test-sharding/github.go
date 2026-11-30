package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"

	"go.temporal.io/testx/github"
)

var errNoMatchingArtifacts = errors.New("no matching artifacts")

func successfulRuns(ctx context.Context, repo, workflow, branch, event, created string, limit int) ([]int64, error) {
	runs, err := github.ListRuns(ctx, github.RunListOptions{
		Repo:     repo,
		Workflow: workflow,
		Branch:   branch,
		Event:    event,
		Status:   "success",
		Created:  created,
		Limit:    limit,
	})
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, errors.New("no successful workflow runs in the sampling window")
	}
	ids := make([]int64, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.DatabaseID)
	}
	return ids, nil
}

func runDurations(ctx context.Context, repo string, id int64, pattern string, packages []string, depth, expectedShards int) (map[testUnit]float64, error) {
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

	units := make(map[testUnit]float64)
	for _, artifact := range artifacts {
		if artifact.Expired {
			return nil, fmt.Errorf("artifact %q expired", artifact.Name)
		}
		durations, err := artifactDurations(ctx, repo, artifact.ID, packages, depth)
		if err != nil {
			return nil, fmt.Errorf("artifact %q: %w", artifact.Name, err)
		}
		for unit, seconds := range durations {
			units[unit] += seconds
		}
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

func artifactDurations(ctx context.Context, repo string, id int64, packages []string, depth int) (map[testUnit]float64, error) {
	dir, err := os.MkdirTemp("", "testshard-artifact-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	paths, err := github.FetchArtifactFiles(ctx, repo, id, dir, func(name string) bool {
		return strings.EqualFold(path.Ext(name), ".xml")
	})
	if err != nil {
		return nil, err
	}
	return reportDurations(paths, packages, depth)
}
