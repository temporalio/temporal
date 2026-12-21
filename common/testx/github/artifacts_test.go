package github

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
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
	paths, err := ExtractArtifactFiles(zipPath, outputDir, IsXML)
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

func (s *artifactsSuite) TestExtractArtifactFilesOverwritesFilesWithTheSameBaseName() {
	zipPath := filepath.Join(s.T().TempDir(), "artifact.zip")
	s.NoError(os.WriteFile(zipPath, s.zipWithFiles("pkg-one/junit.xml", "pkg-two/junit.xml"), 0o600))

	outputDir := s.T().TempDir()
	paths, err := ExtractArtifactFiles(zipPath, outputDir, func(string) bool { return true })
	s.NoError(err)
	extracted := filepath.Join(outputDir, "junit.xml")
	s.Equal([]string{extracted, extracted}, paths)
	content, err := os.ReadFile(extracted)
	s.NoError(err)
	s.Equal("pkg-two/junit.xml", string(content))
}

func (s *artifactsSuite) TestFetchArtifactFilesRejectsDuplicateBaseNamesWithoutRetrying() {
	s.Synctest(func(s *artifactsSuite) {
		archive := s.zipWithFiles("pkg-one/junit.xml", "pkg-two/junit.xml")
		attempts := 0
		client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			attempts++
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader(archive)),
			}, nil
		})}
		endpoint := testEndpoint("https://api.example.test", client)

		paths, err := endpoint.fetchArtifactFiles(s.Context(), "owner/repo", 1, s.T().TempDir(), func(string) bool { return true })
		s.ErrorContains(err, "have the same base name")
		s.Nil(paths)
		s.Equal(1, attempts)
	})
}

func (s *artifactsSuite) TestFetchArtifactFilesRetriesOnlyTransientHTTPFailures() {
	for _, tc := range []struct {
		status   int
		attempts int
	}{
		{status: http.StatusNotFound, attempts: 1},
		{status: http.StatusGone, attempts: 1},
		{status: http.StatusTooManyRequests, attempts: 3},
		{status: http.StatusServiceUnavailable, attempts: 3},
	} {
		s.Run(http.StatusText(tc.status), func(s *artifactsSuite) {
			s.Synctest(func(s *artifactsSuite) {
				attempts := 0
				status := fmt.Sprintf("%d %s", tc.status, http.StatusText(tc.status))
				client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
					attempts++
					return &http.Response{
						StatusCode: tc.status,
						Status:     status,
						Body:       io.NopCloser(strings.NewReader("test response")),
					}, nil
				})}
				endpoint := testEndpoint("https://api.example.test", client)

				_, err := endpoint.fetchArtifactFiles(s.Context(), "owner/repo", 1, s.T().TempDir(), func(string) bool { return true })
				s.ErrorContains(err, "GitHub returned "+status)
				s.Equal(tc.attempts, attempts)
			})
		})
	}
}

func (s *artifactsSuite) zipWithFiles(names ...string) []byte {
	var archive bytes.Buffer
	writer := zip.NewWriter(&archive)
	for _, name := range names {
		file, err := writer.Create(name)
		s.NoError(err)
		_, err = io.WriteString(file, name)
		s.NoError(err)
	}
	s.NoError(writer.Close())
	return archive.Bytes()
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

	selected, err := LatestAttemptArtifacts([]Artifact{old, ignored, current, other, unconventional}, "junit-xml*--functional-test")

	s.NoError(err)
	s.Equal([]Artifact{other, current, unconventional}, selected) // sorted by name
}

func (s *artifactsSuite) TestLatestAttemptArtifactsRejectsInvalidPatterns() {
	s.Run("with artifacts", func(s *artifactsSuite) {
		_, err := LatestAttemptArtifacts([]Artifact{{Name: "unrelated"}}, "junit-xml*[")
		s.ErrorIs(err, path.ErrBadPattern)
	})
	s.Run("without artifacts", func(s *artifactsSuite) {
		_, err := LatestAttemptArtifacts(nil, "junit-xml*[")
		s.ErrorIs(err, path.ErrBadPattern)
	})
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

func (s *artifactsSuite) TestGroupByVariantWithTrailingShardIndices() {
	artifacts := []Artifact{{Name: "x-junit-0"}, {Name: "x-junit-1"}}
	s.Equal(map[string][]Artifact{"x-junit": artifacts}, GroupByVariant(artifacts))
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

func (s *artifactsSuite) TestFetchRunVariants() {
	postgres := Artifact{ID: 1, Name: "junit-xml--10--11--1--postgres-shard0"}
	mysql0 := Artifact{ID: 2, Name: "junit-xml--10--12--1--mysql-shard0"}
	mysql1 := Artifact{ID: 3, Name: "junit-xml--10--13--1--mysql-shard1"}
	mysqlRerun := Artifact{ID: 4, Name: "junit-xml--10--14--2--mysql-shard0"}
	expired := Artifact{ID: 5, Name: "junit-xml--10--15--1--expired-shard0", Expired: true}
	archive := s.zipWithFiles("reports/junit.xml", "retry.XML", "ignored.txt")

	for _, tc := range []struct {
		name         string
		pattern      string
		artifacts    []Artifact
		want         []VariantArtifacts
		wantErr      error
		wantFetchErr string
	}{
		{
			name:      "no matching artifacts",
			pattern:   "junit-xml--*",
			artifacts: []Artifact{{ID: 6, Name: "unrelated"}},
			wantErr:   ErrNoMatchingArtifacts,
		},
		{
			name:    "invalid pattern",
			pattern: "junit-xml--*[",
			wantErr: path.ErrBadPattern,
		},
		{
			name:      "group and sort variants and clean up their files",
			pattern:   "junit-xml--*",
			artifacts: []Artifact{mysql1, postgres, mysql0},
			want: []VariantArtifacts{
				{Name: "mysql-", Artifacts: []FetchedArtifact{{Artifact: mysql0}, {Artifact: mysql1}}},
				{Name: "postgres-", Artifacts: []FetchedArtifact{{Artifact: postgres}}},
			},
		},
		{
			name:      "keep only the latest attempt of each job",
			pattern:   "junit-xml--*",
			artifacts: []Artifact{mysqlRerun, mysql0, mysql1},
			want: []VariantArtifacts{
				{Name: "mysql-", Artifacts: []FetchedArtifact{{Artifact: mysql1}, {Artifact: mysqlRerun}}},
			},
		},
		{
			name:      "keep other variants and clean up after a fetch error",
			pattern:   "junit-xml--*",
			artifacts: []Artifact{expired, mysql0},
			want: []VariantArtifacts{
				{Name: "expired-", Artifacts: []FetchedArtifact{}, Err: errors.New(`artifact "junit-xml--10--15--1--expired-shard0" expired`)},
				{Name: "mysql-", Artifacts: []FetchedArtifact{{Artifact: mysql0}}},
			},
			wantFetchErr: `variant "expired-": artifact "junit-xml--10--15--1--expired-shard0" expired`,
		},
	} {
		s.Run(tc.name, func(s *artifactsSuite) {
			const listPath = "/repos/owner/repo/actions/runs/10/artifacts"
			response, err := json.Marshal(map[string][]Artifact{"artifacts": tc.artifacts})
			s.NoError(err)
			var requests []string
			endpoint := testHandlerEndpoint(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.URL.Path)
				if r.URL.Path == listPath {
					_, _ = w.Write(response)
					return
				}
				_, _ = w.Write(archive)
			})

			variants, cleanup, err := endpoint.fetchRunVariants(s.Context(), "owner/repo", 10, tc.pattern, IsXML)
			defer cleanup()
			if tc.wantFetchErr == "" {
				s.ErrorIs(err, tc.wantErr)
			} else {
				s.EqualError(err, tc.wantFetchErr)
			}
			if tc.wantErr == path.ErrBadPattern {
				s.Empty(requests)
				s.Nil(variants)
				return
			}
			wantRequests := []string{listPath}
			if len(tc.want) != 0 {
				wantRequests = append(wantRequests, s.checkFetchedVariants(tc.want, variants, cleanup)...)
			} else {
				s.Nil(variants)
			}
			s.Equal(wantRequests, requests)
		})
	}
}

func (s *artifactsSuite) checkFetchedVariants(want, got []VariantArtifacts, cleanup func()) []string {
	s.T().Helper()
	s.Len(got, len(want))
	paths := got[len(got)-1].Paths()
	s.NotEmpty(paths)
	dir := filepath.Dir(filepath.Dir(paths[0]))
	var requests []string
	for i, variant := range want {
		var allPaths []string
		source := make([]Artifact, 0, len(variant.Artifacts))
		for j, fetched := range variant.Artifacts {
			id := strconv.FormatInt(fetched.Artifact.ID, 10)
			requests = append(requests, "/repos/owner/repo/actions/artifacts/"+id+"/zip")
			paths := []string{filepath.Join(dir, id, "junit.xml"), filepath.Join(dir, id, "retry.XML")}
			variant.Artifacts[j].Paths = paths
			allPaths = append(allPaths, paths...)
			source = append(source, fetched.Artifact)
		}
		s.Equal(allPaths, got[i].Paths())
		s.Equal(source, got[i].Source())
		for _, filename := range allPaths {
			s.FileExists(filename)
		}
	}
	s.Equal(want, got)
	cleanup()
	_, err := os.Stat(dir)
	s.ErrorIs(err, os.ErrNotExist)
	return requests
}
