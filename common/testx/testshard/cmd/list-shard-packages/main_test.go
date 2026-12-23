package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type listSuite struct {
	parallelsuite.Suite[*listSuite]
}

func TestListShardPackages(t *testing.T) {
	parallelsuite.Run(t, &listSuite{})
}

func (s *listSuite) TestShardPackages() {
	const included = "example.com/z\nexample.com/c\nexample.com/b\nexample.com/a\nexample.com/a\n"
	const excluded = "example.com/z\n"
	timings := lanes.Timings{
		"example.com/a": {MS: 30},
		"example.com/b": {MS: 20},
		"example.com/c": {Tests: map[string]int64{"TestOne": 10}},
	}
	for _, tc := range []struct {
		name  string
		mode  lanes.SplitMode
		index int
		want  []string
	}{
		{"whole owner and split", lanes.SplitAuto, 0, []string{"example.com/a", "example.com/c"}},
		{"other owner and split", lanes.SplitAuto, 1, []string{"example.com/b", "example.com/c"}},
		{"all split and sorted", lanes.SplitAll, 0, []string{"example.com/a", "example.com/b", "example.com/c"}},
		{"empty shard", lanes.SplitNone, 3, nil},
	} {
		s.Run(tc.name, func(s *listSuite) {
			count := 2
			if tc.index == 3 {
				count = 4
			}
			plan := lanes.NewPlan(count, tc.mode, timings)
			s.Equal(tc.want, shardPackages(included, excluded, plan, tc.index))
		})
	}
}

func (s *listSuite) TestRun() {
	const pkg = "example.com/repo/p"
	file := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(file, []byte(`lanes:
  oss:
    packages: [example.com/repo/...]
    exclude: [example.com/repo/ignored/...]
    tags: [test_dep]
`), 0o600))
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(file), map[string]lanes.Timings{
		"oss": {pkg: {MS: 1}},
	}))
	for _, tc := range []struct {
		name, index, stdout, stderr string
		status                      int
	}{
		{name: "owner", index: "0", stdout: pkg + "\n"},
		{name: "empty", index: "1", status: 3, stderr: `lane "oss" has no packages on shard 1 of 2`},
		{name: "invalid index", index: "2", status: 2, stderr: "an index in [0, count)"},
	} {
		s.Run(tc.name, func(s *listSuite) {
			var stdout, stderr bytes.Buffer
			goList := func(_ context.Context, tags, patterns []string) (string, error) {
				require.Equal(s.T(), []string{"test_dep"}, tags)
				if len(patterns) == 1 && patterns[0] == "example.com/repo/..." {
					return pkg + "\nexample.com/repo/ignored/child\n", nil
				}
				require.Equal(s.T(), []string{"example.com/repo/ignored/..."}, patterns)
				return "example.com/repo/ignored/child\n", nil
			}
			args := []string{"-lane", "oss", "-file", file, "-count", "2", "-index", tc.index}
			s.Equal(tc.status, run(s.Context(), args, &stdout, &stderr, goList))
			s.Equal(tc.stdout, stdout.String())
			if tc.stderr == "" {
				s.Empty(stderr.String())
			} else {
				s.Contains(stderr.String(), tc.stderr)
			}
		})
	}
}

func (s *listSuite) TestReadsShardEnvironment(parallelsuite.Sequential) {
	s.T().Setenv("TESTSHARD_INDEX", "0")
	s.T().Setenv("TESTSHARD_COUNT", "1")
	file := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(file, []byte("lanes: {oss: {packages: [example.com/p]}}"), 0o600))
	goList := func(_ context.Context, _, patterns []string) (string, error) {
		if len(patterns) == 0 {
			return "", nil
		}
		return "example.com/p\n", nil
	}
	var stdout, stderr bytes.Buffer
	s.Equal(0, run(s.Context(), []string{"-lane", "oss", "-file", file}, &stdout, &stderr, goList))
	s.Equal("example.com/p\n", stdout.String())
	s.Empty(stderr.String())
}
