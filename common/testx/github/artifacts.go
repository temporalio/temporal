package github

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v5"
)

const (
	artifactDownloadTimeout = 60 * time.Second
	artifactFetchAttempts   = 3
	artifactFetchBackoff    = 5 * time.Second
	artifactFetchFactor     = 2
)

// Artifact represents a downloadable GitHub Actions artifact.
type Artifact struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	Expired   bool      `json:"expired"`
}

// ArtifactName is an artifact name using the repository's
// type--run ID--job ID--run attempt--name suffix convention.
type ArtifactName struct {
	Type       string
	RunID      string
	JobID      string
	RunAttempt int
	NameSuffix string
}

// ParseArtifactName parses the repository's workflow artifact naming convention. When the name
// is incomplete, it returns false while preserving any fields that could be parsed.
func ParseArtifactName(name string) (ArtifactName, bool) {
	parts := strings.Split(name, "--")
	if len(parts) < 3 {
		return ArtifactName{}, false
	}
	parsed := ArtifactName{
		Type:  parts[0],
		RunID: parts[1],
		JobID: parts[2],
	}
	if len(parts) < 5 {
		return parsed, false
	}
	parsed.NameSuffix = strings.Join(parts[4:], "--")
	runAttempt, err := strconv.Atoi(parts[3])
	if err != nil || runAttempt < 1 {
		return parsed, false
	}
	parsed.RunAttempt = runAttempt
	return parsed, true
}

// ListRunArtifacts retrieves artifacts for a GitHub Actions workflow run.
func ListRunArtifacts(ctx context.Context, repo string, githubActionsRunID int64) ([]Artifact, error) {
	var artifacts []Artifact

	page := 1
	for {
		var response struct {
			Artifacts []Artifact `json:"artifacts"`
		}
		endpoint := fmt.Sprintf("/repos/%s/actions/runs/%d/artifacts?per_page=100&page=%d", repo, githubActionsRunID, page)
		if err := getJSON(ctx, endpoint, &response); err != nil {
			return nil, fmt.Errorf("failed to fetch artifacts page %d for GitHub Actions run %d: %w", page, githubActionsRunID, err)
		}

		if len(response.Artifacts) == 0 {
			break
		}

		artifacts = append(artifacts, response.Artifacts...)
		if len(response.Artifacts) < 100 {
			break
		}

		page++
	}

	return artifacts, nil
}

// DownloadArtifact downloads a single GitHub Actions artifact zip file.
func DownloadArtifact(ctx context.Context, repo string, artifactID int64, outputDir string) (string, error) {
	return api.downloadArtifact(ctx, repo, artifactID, outputDir)
}

func (a *apiEndpoint) downloadArtifact(ctx context.Context, repo string, artifactID int64, outputDir string) (string, error) {
	endpoint := fmt.Sprintf("/repos/%s/actions/artifacts/%d/zip", repo, artifactID)
	downloadCtx, cancel := context.WithTimeout(ctx, artifactDownloadTimeout)
	defer cancel()
	response, err := a.get(downloadCtx, endpoint)
	if err != nil {
		return "", fmt.Errorf("failed to download artifact %d: %w", artifactID, err)
	}
	defer func() { _ = response.Body.Close() }()

	tempFile, err := os.CreateTemp(outputDir, fmt.Sprintf("artifact-%d-*.zip", artifactID))
	if err != nil {
		return "", fmt.Errorf("failed to create artifact %d file: %w", artifactID, err)
	}
	tempPath := tempFile.Name()
	defer func() { _ = os.Remove(tempPath) }()

	if _, err := io.Copy(tempFile, response.Body); err != nil {
		_ = tempFile.Close()
		return "", fmt.Errorf("failed to write artifact %d: %w", artifactID, err)
	}
	if err := tempFile.Close(); err != nil {
		return "", fmt.Errorf("failed to close artifact %d file: %w", artifactID, err)
	}

	zipPath := filepath.Join(outputDir, fmt.Sprintf("artifact-%d.zip", artifactID))
	if err := os.Rename(tempPath, zipPath); err != nil {
		return "", fmt.Errorf("failed to finalize artifact %d: %w", artifactID, err)
	}

	return zipPath, nil
}

// ExtractArtifactFiles extracts files selected by include from an artifact zip.
// Later entries with the same base name overwrite earlier ones.
func ExtractArtifactFiles(zipPath, outputDir string, include func(string) bool) ([]string, error) {
	return extractArtifactFiles(zipPath, outputDir, include, false)
}

func extractArtifactFiles(zipPath, outputDir string, include func(string) bool, rejectDuplicates bool) ([]string, error) {
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open zip file %s: %w", zipPath, err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			fmt.Printf("Warning: Failed to close zip reader: %v\n", err)
		}
	}()

	var extractedFiles []string
	extracted := make(map[string]string)

	for _, f := range r.File {
		// Skip directories
		if f.FileInfo().IsDir() {
			continue
		}

		if !include(f.Name) {
			continue
		}

		// Create extraction path
		extractPath := filepath.Join(outputDir, filepath.Base(f.Name))
		if rejectDuplicates {
			if other, ok := extracted[extractPath]; ok {
				err := fmt.Errorf("files %s and %s in %s have the same base name", other, f.Name, zipPath)
				return nil, backoff.Permanent(err)
			}
			extracted[extractPath] = f.Name
		}

		// Open file from zip
		rc, err := f.Open()
		if err != nil {
			return nil, fmt.Errorf("failed to open file %s in zip: %w", f.Name, err)
		}

		// Create output file
		outFile, err := os.Create(extractPath)
		if err != nil {
			_ = rc.Close()
			return nil, fmt.Errorf("failed to create output file %s: %w", extractPath, err)
		}

		// Copy content
		_, err = io.Copy(outFile, rc)
		if closeErr := rc.Close(); closeErr != nil {
			_ = outFile.Close()
			return nil, fmt.Errorf("failed to close zip file reader: %w", closeErr)
		}
		if closeErr := outFile.Close(); closeErr != nil {
			return nil, fmt.Errorf("failed to close output file: %w", closeErr)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to extract file %s: %w", f.Name, err)
		}

		extractedFiles = append(extractedFiles, extractPath)
	}

	return extractedFiles, nil
}

// LatestAttemptArtifacts returns the artifacts whose names match the glob pattern. When a job ran
// more than once, only the artifacts of its latest run attempt are kept. Jobs are identified by
// the artifact type and name suffix of the repository's naming convention; artifacts that do not
// follow it are always kept. The result is sorted by name. A malformed pattern returns an error.
func LatestAttemptArtifacts(artifacts []Artifact, pattern string) ([]Artifact, error) {
	if len(artifacts) == 0 {
		_, err := path.Match(pattern, "")
		return nil, err
	}
	type candidate struct {
		artifact Artifact
		job      string
		attempt  int
	}
	var candidates []candidate
	latest := make(map[string]int)
	for _, artifact := range artifacts {
		matches, err := path.Match(pattern, artifact.Name)
		if err != nil {
			return nil, err
		}
		if !matches {
			continue
		}
		entry := candidate{artifact: artifact}
		if parsed, ok := ParseArtifactName(artifact.Name); ok {
			entry.job, entry.attempt = parsed.Type+"--"+parsed.NameSuffix, parsed.RunAttempt
			latest[entry.job] = max(latest[entry.job], entry.attempt)
		}
		candidates = append(candidates, entry)
	}

	var selected []Artifact
	for _, entry := range candidates {
		if entry.attempt == 0 || entry.attempt == latest[entry.job] {
			selected = append(selected, entry.artifact)
		}
	}
	slices.SortFunc(selected, func(a, b Artifact) int { return strings.Compare(a.Name, b.Name) })
	return selected, nil
}

// FetchArtifactFiles downloads an artifact and extracts the files selected by include into
// outputDir. It rejects selected files with duplicate base names. Transient failures are
// retried with exponential backoff.
func FetchArtifactFiles(ctx context.Context, repo string, artifactID int64, outputDir string, include func(string) bool) ([]string, error) {
	return api.fetchArtifactFiles(ctx, repo, artifactID, outputDir, include)
}

func (a *apiEndpoint) fetchArtifactFiles(ctx context.Context, repo string, artifactID int64, outputDir string, include func(string) bool) ([]string, error) {
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval = artifactFetchBackoff
	policy.Multiplier = artifactFetchFactor
	return backoff.Retry(ctx, func() ([]string, error) {
		zipPath, err := a.downloadArtifact(ctx, repo, artifactID, outputDir)
		if err != nil {
			if status, ok := errors.AsType[*responseStatusError](err); ok {
				switch status.statusCode {
				case http.StatusNotFound, http.StatusGone:
					return nil, backoff.Permanent(err)
				}
			}
			return nil, err
		}
		return extractArtifactFiles(zipPath, outputDir, include, true)
	}, backoff.WithBackOff(policy), backoff.WithMaxTries(artifactFetchAttempts))
}

// FetchArtifacts downloads the files selected by include into subdirectories of dir named
// by artifact ID and returns their paths. It rejects expired artifacts.
func FetchArtifacts(ctx context.Context, repo, dir string, artifacts []Artifact, include func(string) bool) ([]string, error) {
	var paths []string
	for _, artifact := range artifacts {
		if artifact.Expired {
			return nil, fmt.Errorf("artifact %q expired", artifact.Name)
		}
		artifactDir := filepath.Join(dir, strconv.FormatInt(artifact.ID, 10))
		if err := os.Mkdir(artifactDir, 0o755); err != nil {
			return nil, err
		}
		files, err := FetchArtifactFiles(ctx, repo, artifact.ID, artifactDir, include)
		if err != nil {
			return nil, fmt.Errorf("artifact %q: %w", artifact.Name, err)
		}
		paths = append(paths, files...)
	}
	return paths, nil
}
