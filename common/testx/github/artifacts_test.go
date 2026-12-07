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

func (s *artifactsSuite) TestGroupByVariantSeparatesDatabasesButNotShardsOrJobs() {
	artifacts := []Artifact{
		{Name: "junit-xml--10--11--1--cass_es--shard0--functional-test"},
		{Name: "junit-xml--10--12--1--cass_es--shard1--functional-test"},
		{Name: "junit-xml--10--13--1--sqlite--shard0--functional-test"},
		{Name: "junit-xml--10--14--1--sqlite--shard1--functional-test"},
	}
	s.Equal(map[string][]Artifact{
		"cass_es--functional-test": artifacts[:2],
		"sqlite--functional-test":  artifacts[2:],
	}, GroupByVariant(artifacts))
}

func (s *artifactsSuite) TestValidateShardArtifacts() {
	tests := []struct {
		name      string
		artifacts []Artifact
		wantErr   string
	}{
		{
			name:      "missing artifact",
			artifacts: []Artifact{{Name: "integration-junit-0"}},
			wantErr:   "expected 2 shard artifacts, found 1",
		},
		{
			name:      "trailing indices",
			artifacts: []Artifact{{Name: "integration-junit-0"}, {Name: "integration-junit-1"}},
		},
		{
			name: "labeled indices",
			artifacts: []Artifact{
				{Name: "junit-xml--10--11--2--cass-es--shard0--functional-test"},
				{Name: "junit-xml--10--12--2--cass-es--shard1--functional-test"},
			},
		},
		{
			name:      "duplicate index",
			artifacts: []Artifact{{Name: "junit-shard0-attempt1"}, {Name: "junit-shard0-attempt2"}},
			wantErr:   `multiple artifacts for shard 0: "junit-shard0-attempt1" and "junit-shard0-attempt2"`,
		},
		{
			name:      "index outside range",
			artifacts: []Artifact{{Name: "junit-0"}, {Name: "junit-2"}},
			wantErr:   `artifact "junit-2" has a shard index outside [0, 2)`,
		},
		{
			name:      "overflowing index",
			artifacts: []Artifact{{Name: "junit-0"}, {Name: "junit-99999999999999999999"}},
			wantErr:   `artifact "junit-99999999999999999999" has a shard index outside [0, 2)`,
		},
		{
			name:      "missing index",
			artifacts: []Artifact{{Name: "junit-0"}, {Name: "junit-report"}},
			wantErr:   `artifact "junit-report" is missing a shard index`,
		},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *artifactsSuite) {
			err := ValidateShardArtifacts(tt.artifacts, 2)
			if tt.wantErr == "" {
				s.NoError(err)
			} else {
				s.EqualError(err, tt.wantErr)
			}
		})
	}
}

func (s *artifactsSuite) TestShardIndex() {
	tests := []struct {
		name     string
		artifact string
		index    int
		ok       bool
	}{
		{name: "labeled index takes precedence", artifact: "junit-shard_3-10", index: 3, ok: true},
		{name: "trailing index", artifact: "junit_2", index: 2, ok: true},
		{name: "missing index", artifact: "junit-report"},
		{name: "overflowing index", artifact: "junit-99999999999999999999"},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *artifactsSuite) {
			index, ok := ShardIndex(tt.artifact)
			s.Equal(tt.ok, ok)
			if ok {
				s.Equal(tt.index, index)
			}
		})
	}
}

func (s *artifactsSuite) TestFetchArtifactsRejectsExpiredArtifacts() {
	dir := s.T().TempDir()
	paths, err := FetchArtifacts(s.Context(), "owner/repo", dir, []Artifact{
		{ID: 1, Name: "test-report", Expired: true},
	}, func(string) bool { return true })
	s.EqualError(err, `artifact "test-report" expired`)
	s.Nil(paths)
	_, err = os.Stat(filepath.Join(dir, "1"))
	s.ErrorIs(err, os.ErrNotExist)
}
