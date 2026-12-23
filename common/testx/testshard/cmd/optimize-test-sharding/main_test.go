package main

import (
	"context"
	"os"
	"path"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type optimizeSuite struct {
	parallelsuite.Suite[*optimizeSuite]
}

func TestOptimize(t *testing.T) {
	parallelsuite.Run(t, &optimizeSuite{})
}

func (s *optimizeSuite) TestConfiguredTimingsDropRemovedLanes() {
	config := lanes.Config{Lanes: map[string]lanes.Lane{"functional": {}, "integration": {}, "new": {}}}
	current := map[string]lanes.Timings{
		"functional":  {"example.com/one": {Tests: map[string]int64{"TestOne": 1000}}},
		"integration": {"example.com/two": {Tests: map[string]int64{"TestTwo": 2000}}},
		"removed":     {"example.com/three": {Tests: map[string]int64{"TestThree": 3000}}},
	}

	got, changed := configuredTimings(config, current)
	s.Equal(map[string]lanes.Timings{"functional": current["functional"], "integration": current["integration"]}, got)
	s.True(changed)
}

func (s *optimizeSuite) TestRunRejectsInvalidArtifactPatternsBeforeNetworkCalls() {
	for _, tc := range []struct {
		name string
		lane string
		args []string
	}{
		{name: "flag", lane: "functional", args: []string{"-artifact-pattern", "junit-xml*["}},
		{name: "lane default", lane: "broken["},
	} {
		s.Run(tc.name, func(s *optimizeSuite) {
			file := filepath.Join(s.T().TempDir(), "test-shard.yml")
			s.NoError(os.WriteFile(file, []byte("lanes:\n  \""+tc.lane+"\":\n    packages: [example.com/one]\n"), 0o600))
			args := append([]string{"-file", file, "-workflow", "test.yml"}, tc.args...)
			ctx, cancel := context.WithCancel(s.Context())
			cancel()

			err := run(ctx, args)
			s.ErrorIs(err, path.ErrBadPattern)
		})
	}
}
