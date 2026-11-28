package main

import (
	"archive/zip"
	"context"
	"encoding/json"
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
)

var errNoMatchingArtifacts = errors.New("no matching artifacts")

type githubClient struct {
	repo string
}

func (c githubClient) successfulRuns(ctx context.Context, workflow, branch, event, created string, limit int) ([]int64, error) {
	args := []string{"run", "list", "--workflow", workflow, "--event", event,
		"--created", created, "--status", "success", "--limit", strconv.Itoa(limit), "--json", "databaseId"}
	if branch != "" {
		args = append(args, "--branch", branch)
	}
	if c.repo != "" {
		args = append(args, "--repo", c.repo)
	}
	var runs []struct {
		ID int64 `json:"databaseId"`
	}
	if err := ghJSON(ctx, &runs, args...); err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, errors.New("no successful workflow runs in the sampling window")
	}
	ids := make([]int64, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.ID)
	}
	return ids, nil
}

type artifact struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Expired bool   `json:"expired"`
}

func (c githubClient) apiPath(suffix string) string {
	repo := c.repo
	if repo == "" {
		repo = "{owner}/{repo}"
	}
	return "repos/" + repo + "/actions/" + suffix
}

func (c githubClient) runDurations(ctx context.Context, id int64, pattern string, packages []string, depth, expectedShards int) (map[testUnit]float64, error) {
	var artifacts []artifact
	for page := 1; ; page++ {
		var response struct {
			Artifacts []artifact `json:"artifacts"`
		}
		endpoint := c.apiPath(fmt.Sprintf("runs/%d/artifacts?per_page=100&page=%d", id, page))
		if err := ghJSON(ctx, &response, "api", endpoint); err != nil {
			return nil, err
		}
		artifacts = append(artifacts, response.Artifacts...)
		if len(response.Artifacts) < 100 {
			break
		}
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
		durations, err := c.artifactDurations(ctx, artifact.ID, packages, depth)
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

func validateShardArtifacts(artifacts []artifact, count int) error {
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

func selectArtifacts(artifacts []artifact, pattern string) []artifact {
	type match struct {
		artifact artifact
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
		parts := strings.SplitN(artifact.Name, "--", 5)
		entry := match{artifact: artifact}
		if len(parts) == 5 && parts[0] == "junit-xml" {
			if attempt, err := strconv.Atoi(parts[3]); err == nil && attempt > 0 {
				entry.group, entry.attempt = parts[4], attempt
				latestAttempts[entry.group] = max(latestAttempts[entry.group], attempt)
			}
		}
		matches = append(matches, entry)
	}
	var selected []artifact
	for _, entry := range matches {
		if entry.attempt == 0 || entry.attempt == latestAttempts[entry.group] {
			selected = append(selected, entry.artifact)
		}
	}
	slices.SortFunc(selected, func(a, b artifact) int { return strings.Compare(a.Name, b.Name) })
	return selected
}

func (c githubClient) artifactDurations(ctx context.Context, id int64, packages []string, depth int) (map[testUnit]float64, error) {
	var err error
	for attempt := range 3 {
		var durations map[testUnit]float64
		durations, err = c.downloadArtifact(ctx, id, packages, depth)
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

func (c githubClient) downloadArtifact(ctx context.Context, id int64, packages []string, depth int) (map[testUnit]float64, error) {
	file, err := os.CreateTemp("", "testshard-artifact-*.zip")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	download, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	cmd := exec.CommandContext(download, "gh", "api", c.apiPath(fmt.Sprintf("artifacts/%d/zip", id)))
	cmd.Stdout = file
	cmd.Stderr = os.Stderr
	err = cmd.Run()
	closeErr := file.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	report, err := zip.OpenReader(file.Name())
	if err != nil {
		return nil, err
	}
	defer func() { _ = report.Close() }()
	return reportDurations(report.File, packages, depth)
}

func ghJSON(ctx context.Context, target any, args ...string) error {
	cmd := exec.CommandContext(ctx, "gh", args...)
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("gh %s: %w", args[0], err)
	}
	return json.Unmarshal(data, target)
}
