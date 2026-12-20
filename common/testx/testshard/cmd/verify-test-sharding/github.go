package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strconv"

	"go.temporal.io/testx/github"
)

func verifyRun(ctx context.Context, output io.Writer, runID, pattern string, packages []string, expected map[string]map[string]bool) error {
	id, err := strconv.ParseInt(runID, 10, 64)
	if err != nil || id < 1 {
		return fmt.Errorf("-run or GITHUB_RUN_ID must be a positive GitHub Actions run ID, got %q", runID)
	}
	if _, err := path.Match(pattern, ""); err != nil {
		return fmt.Errorf("invalid artifact pattern %q: %w", pattern, err)
	}
	repo, err := github.CurrentRepository(ctx)
	if err != nil {
		return err
	}
	artifacts, err := github.ListRunArtifacts(ctx, repo, id)
	if err != nil {
		return err
	}
	artifacts, err = github.LatestAttemptArtifacts(artifacts, pattern)
	if err != nil {
		return err
	}
	if len(artifacts) == 0 {
		return fmt.Errorf("run %d has no artifacts matching %q", id, pattern)
	}
	dir, err := os.MkdirTemp("", "verify-test-sharding-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	return verifyArtifacts(ctx, output, repo, dir, github.GroupByVariant(artifacts), packages, expected)
}

func verifyArtifacts(ctx context.Context, output io.Writer, repo, dir string, variants map[string][]github.Artifact, packages []string, expected map[string]map[string]bool) error {
	failed := false
	var readErrors []error
	for _, variant := range slices.Sorted(maps.Keys(variants)) {
		reports, err := readArtifacts(ctx, repo, dir, variants[variant])
		if err != nil {
			readErrors = append(readErrors, fmt.Errorf("variant %q: %w", variant, err))
			continue
		}
		if printVerification(output, variant, reports, packages, expected) != nil {
			failed = true
		}
	}
	if len(readErrors) > 0 {
		return errors.Join(readErrors...)
	}
	if failed {
		return errVerification
	}
	return nil
}

func readArtifacts(ctx context.Context, repo, dir string, artifacts []github.Artifact) ([]shardReport, error) {
	reports := make([]shardReport, 0, len(artifacts))
	for _, artifact := range artifacts {
		paths, err := github.FetchArtifacts(ctx, repo, dir, []github.Artifact{artifact}, isXML)
		if err != nil {
			return nil, err
		}
		report, err := readShardReport(artifact.Name, paths)
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	return reports, nil
}
