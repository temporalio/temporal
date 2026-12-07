package testshard_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type timingsSuite struct {
	parallelsuite.Suite[*timingsSuite]
}

func TestTimings(t *testing.T) {
	parallelsuite.Run(t, &timingsSuite{})
}

func (s *timingsSuite) TestFromEnvForPackageUsesTheLaneTimings(parallelsuite.Sequential) {
	const one, two = "example.com/one", "example.com/two"
	dir := s.T().TempDir()
	config := filepath.Join(dir, "test-shard.yml")
	s.NoError(os.WriteFile(config, []byte("lanes: {a: {packages: [example.com/one, example.com/two]}}"), 0600))
	timings := lanes.Timings{one: {"Heavy": 100, "Light": 1}, two: {"Middle": 60}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(config), map[string]lanes.Timings{"a": timings}))
	s.T().Setenv(testshard.ConfigFileEnv, config)
	s.T().Setenv("TESTSHARD_COUNT", "2")

	// The lane's packages share the shards: Heavy→0, Middle→1, Light→1.
	for index, owns := range map[string]struct{ one, two []string }{
		"0": {one: []string{"Heavy"}},
		"1": {one: []string{"Light"}, two: []string{"Middle"}},
	} {
		s.T().Setenv("TESTSHARD_INDEX", index)
		first, err := testshard.FromEnvForPackage(one)
		s.NoError(err)
		second, err := testshard.FromEnvForPackage(two)
		s.NoError(err)
		for _, name := range []string{"Heavy", "Light"} {
			s.Equal(contains(owns.one, name), testshard.ShouldRunTest(first, name), "%s on shard %s", name, index)
		}
		s.Equal(contains(owns.two, "Middle"), testshard.ShouldRunTest(second, "Middle"), "Middle on shard %s", index)
	}

	s.T().Setenv("TESTSHARD_COUNT", "")
	s.T().Setenv(testshard.ConfigFileEnv, "missing.yml")
	shard, err := testshard.FromEnvForPackage(one)
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}

func contains(names []string, name string) bool {
	return slices.Contains(names, name)
}
