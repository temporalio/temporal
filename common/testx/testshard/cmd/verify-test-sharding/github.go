package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/testshard/internal/lanes"
)

func verifyRun(ctx context.Context, output io.Writer, runID, pattern string, lane lanes.Lane, expected map[string]map[string]bool) error {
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
	variants, cleanup, err := github.FetchRunVariants(ctx, repo, id, pattern, github.IsXML)
	defer cleanup()
	if errors.Is(err, github.ErrNoMatchingArtifacts) {
		return fmt.Errorf("run %d has no artifacts matching %q", id, pattern)
	}
	if err != nil && variants == nil {
		return err
	}

	return verifyArtifacts(output, variants, lane, expected)
}

func verifyArtifacts(output io.Writer, variants []github.VariantArtifacts, lane lanes.Lane, expected map[string]map[string]bool) error {
	failed := false
	var readErrors []error
	for _, variant := range variants {
		reports, err := readArtifacts(variant)
		if err != nil {
			readErrors = append(readErrors, fmt.Errorf("variant %q: %w", variant.Name, err))
			continue
		}
		if printVerification(output, variant.Name, reports, lane, expected) != nil {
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

func readArtifacts(variant github.VariantArtifacts) ([]shardReport, error) {
	reports := make([]shardReport, 0, len(variant.Artifacts))
	for _, artifact := range variant.Artifacts {
		report, err := readShardReport(artifact.Artifact.Name, artifact.Paths)
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	if variant.Err != nil {
		return nil, variant.Err
	}
	return reports, nil
}
