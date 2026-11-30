package github

import (
	"archive/zip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.temporal.io/testx/parallelsuite"
)

type artifactsSuite struct {
	parallelsuite.Suite[*artifactsSuite]
}

func TestArtifacts(t *testing.T) {
	parallelsuite.Run(t, &artifactsSuite{})
}

func (s *artifactsSuite) TestExtractArtifactFiles() {
	zipPath := filepath.Join(s.T().TempDir(), "artifact.zip")
	zipFile, err := os.Create(zipPath)
	s.NoError(err)
	writer := zip.NewWriter(zipFile)
	for name, content := range map[string]string{
		"reports/one.xml": "one",
		"two.XML":         "two",
		"ignored.txt":     "ignored",
	} {
		file, err := writer.Create(name)
		s.NoError(err)
		_, err = file.Write([]byte(content))
		s.NoError(err)
	}
	s.NoError(writer.Close())
	s.NoError(zipFile.Close())

	outputDir := s.T().TempDir()
	paths, err := ExtractArtifactFiles(zipPath, outputDir, func(name string) bool {
		return strings.EqualFold(filepath.Ext(name), ".xml")
	})
	s.NoError(err)
	s.ElementsMatch([]string{
		filepath.Join(outputDir, "one.xml"),
		filepath.Join(outputDir, "two.XML"),
	}, paths)
	one, err := os.ReadFile(filepath.Join(outputDir, "one.xml"))
	s.NoError(err)
	s.Equal("one", string(one))
	_, err = os.Stat(filepath.Join(outputDir, "ignored.txt"))
	s.ErrorIs(err, os.ErrNotExist)
}

func (s *artifactsSuite) TestParseArtifactName() {
	parsed, ok := ParseArtifactName("junit-xml--22373551837--64609560060--2--integration-0--Integration--functional-test")
	s.True(ok)
	s.Equal(ArtifactName{
		Type:       "junit-xml",
		RunID:      "22373551837",
		JobID:      "64609560060",
		RunAttempt: 2,
		NameSuffix: "integration-0--Integration--functional-test",
	}, parsed)

	parsed, ok = ParseArtifactName("junit-xml--1--2--invalid--mysql8--shard0--functional-test")
	s.False(ok)
	s.Equal(ArtifactName{
		Type:       "junit-xml",
		RunID:      "1",
		JobID:      "2",
		NameSuffix: "mysql8--shard0--functional-test",
	}, parsed)

	_, ok = ParseArtifactName("test-results")
	s.False(ok)
}

func (s *artifactsSuite) TestLatestAttemptArtifacts() {
	old := Artifact{ID: 1, Name: "junit-xml--10--job--1--db-shard0--functional-test"}
	current := Artifact{ID: 2, Name: "junit-xml--10--job--2--db-shard0--functional-test"}
	other := Artifact{ID: 3, Name: "junit-xml--10--job--1--db-shard1--functional-test"}
	ignored := Artifact{ID: 4, Name: "junit-xml--10--job--1--unit-test"}
	unconventional := Artifact{ID: 5, Name: "junit-xml-custom--functional-test"}

	selected := LatestAttemptArtifacts([]Artifact{old, ignored, current, other, unconventional}, "junit-xml*--functional-test")

	s.Equal([]Artifact{other, current, unconventional}, selected) // sorted by name
}

func (s *artifactsSuite) TestRetry() {
	s.Run("returns the first success", func(s *artifactsSuite) {
		calls := 0
		result, err := retry(context.Background(), 3, time.Millisecond, func() (string, error) {
			calls++
			if calls < 3 {
				return "", errors.New("transient")
			}
			return "ok", nil
		})
		s.NoError(err)
		s.Equal("ok", result)
		s.Equal(3, calls)
	})

	s.Run("gives up after the last attempt", func(s *artifactsSuite) {
		calls := 0
		_, err := retry(context.Background(), 2, time.Millisecond, func() (string, error) {
			calls++
			return "", errors.New("permanent")
		})
		s.ErrorContains(err, "failed after 2 attempts: permanent")
		s.Equal(2, calls)
	})

	s.Run("stops when the context ends", func(s *artifactsSuite) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		_, err := retry(ctx, 3, time.Hour, func() (string, error) {
			calls++
			return "", errors.New("transient")
		})
		s.ErrorIs(err, context.Canceled)
		s.Equal(1, calls)
	})
}
