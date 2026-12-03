package github

import (
	"archive/zip"
	"os"
	"path/filepath"
	"strings"
	"testing"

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

func (s *artifactsSuite) TestExtractArtifactFilesRejectsFilesWithTheSameBaseName() {
	zipPath := filepath.Join(s.T().TempDir(), "artifact.zip")
	zipFile, err := os.Create(zipPath)
	s.NoError(err)
	writer := zip.NewWriter(zipFile)
	for _, name := range []string{"pkg-one/junit.xml", "pkg-two/junit.xml"} {
		file, err := writer.Create(name)
		s.NoError(err)
		_, err = file.Write([]byte(name))
		s.NoError(err)
	}
	s.NoError(writer.Close())
	s.NoError(zipFile.Close())

	_, err = ExtractArtifactFiles(zipPath, s.T().TempDir(), func(string) bool { return true })
	s.ErrorContains(err, "have the same base name")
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
