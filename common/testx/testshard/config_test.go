package testshard_test

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type configSuite struct {
	parallelsuite.Suite[*configSuite]
}

func TestConfig(t *testing.T) {
	parallelsuite.Run(t, &configSuite{})
}

func (s *configSuite) TestTestBinaryShardUsesManifestPackage(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.T().Setenv(testshard.ConfigFileEnv, path)
	s.T().Setenv("TESTSHARD_COUNT", "5")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: [go.temporal.io/testx/testshard]}}"), 0600))
	timings := lanes.Timings{"go.temporal.io/testx/testshard": {"TestOne": 1}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"a": timings}))
	shard, err := testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.ShardWith(1, 5, "go.temporal.io/testx/testshard", timings), shard)

	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: [go.temporal.io/testx/testshard/subpackage]}}"), 0600))
	shard, err = testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}
