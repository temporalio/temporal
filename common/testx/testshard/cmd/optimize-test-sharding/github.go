package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/testx/github"
)

var errNoMatchingArtifacts = errors.New("no matching artifacts")

// currentRepository returns the repository to sample: GITHUB_REPOSITORY in Actions and,
// elsewhere, the repository of the working directory.
func currentRepository(ctx context.Context) (string, error) {
	if repo := os.Getenv("GITHUB_REPOSITORY"); repo != "" {
		return repo, nil
	}
	cmd := exec.CommandContext(ctx, "gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner")
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("finding the current repository: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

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
	artifacts = selectArtifacts(artifacts, pattern)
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

func selectArtifacts(artifacts []github.Artifact, pattern string) []github.Artifact {
	type match struct {
		artifact github.Artifact
		group    string
		attempt  int
	}
	var matches []match
	latestAttempts := make(map[string]int)
	for _, artifact := range artifacts {
		if ok, _ := path.Match(pattern, artifact.Name); !ok {
			continue
		}
		// Temporal's artifact names identify reruns of the same matrix job.
		entry := match{artifact: artifact}
		if parsed, ok := github.ParseArtifactName(artifact.Name); ok && parsed.Type == "junit-xml" {
			entry.group, entry.attempt = parsed.NameSuffix, parsed.RunAttempt
			latestAttempts[entry.group] = max(latestAttempts[entry.group], entry.attempt)
		}
		matches = append(matches, entry)
	}
	var selected []github.Artifact
	for _, entry := range matches {
		if entry.attempt == 0 || entry.attempt == latestAttempts[entry.group] {
			selected = append(selected, entry.artifact)
		}
	}
	slices.SortFunc(selected, func(a, b github.Artifact) int { return strings.Compare(a.Name, b.Name) })
	return selected
}

func artifactDurations(ctx context.Context, repo string, id int64, packages []string, depth int) (map[testUnit]float64, error) {
	var err error
	for attempt := range 3 {
		var durations map[testUnit]float64
		durations, err = downloadArtifact(ctx, repo, id, packages, depth)
		if err == nil {
			return durations, nil
		}
		if attempt == 2 {
			break
		}
		timer := time.NewTimer(5 * time.Second << attempt)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, fmt.Errorf("download failed after 3 attempts: %w", err)
}

func downloadArtifact(ctx context.Context, repo string, id int64, packages []string, depth int) (map[testUnit]float64, error) {
	dir, err := os.MkdirTemp("", "testshard-artifact-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	zipPath, err := github.DownloadArtifact(ctx, repo, id, dir)
	if err != nil {
		return nil, err
	}
	paths, err := github.ExtractArtifactFiles(zipPath, dir, func(name string) bool {
		return strings.EqualFold(path.Ext(name), ".xml")
	})
	if err != nil {
		return nil, err
	}
	return reportDurations(paths, packages, depth)
}
