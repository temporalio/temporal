package testshard_test

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
)

type configSuite struct {
	parallelsuite.Suite[*configSuite]
}

func TestConfig(t *testing.T) {
	parallelsuite.Run(t, &configSuite{})
}

func (s *configSuite) TestPackageSettings(parallelsuite.Sequential) {
	const one, two = "example.com/project/one", "example.com/project/two"
	root := s.T().TempDir()
	path := filepath.Join(root, ".github", "test-shard.yml")
	s.NoError(os.MkdirAll(filepath.Dir(path), 0755))
	s.NoError(os.WriteFile(path, []byte(`lanes:
  first: {packages: [example.com/project/one]}
  second: {packages: [example.com/project/two]}
`), 0600))
	s.NoError(testshard.WriteTimings(testshard.TimingsPath(path), map[string]testshard.Timings{"first": {one: {"TestOne": 1}}, "second": {two: {"TestTwo": 1}}}))
	work := filepath.Join(root, "one")
	s.NoError(os.Mkdir(work, 0755))
	s.T().Chdir(work)
	s.T().Setenv("TESTSHARD_CONFIG_FILE", "")
	s.T().Setenv("TESTSHARD_COUNT", "5")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	shard, err := testshard.FromEnvForPackage(one)
	s.NoError(err)
	s.Equal(testshard.ShardWith(1, 5, one, testshard.Timings{one: {"TestOne": 1}}), shard)

	override := filepath.Join(root, "override.yml")
	s.NoError(os.WriteFile(override, []byte("lanes:\n  other: {packages: [example.com/project/two]}\n"), 0600))
	overrideTimings := filepath.Join(root, testshard.TimingsFile)
	s.NoError(testshard.WriteTimings(overrideTimings, map[string]testshard.Timings{"other": {two: {"TestOverride": 1}}}))
	s.T().Setenv("TESTSHARD_CONFIG_FILE", override)
	shard, err = testshard.FromEnvForPackage(two)
	s.NoError(err)
	s.Equal(testshard.ShardWith(1, 5, two, testshard.Timings{two: {"TestOverride": 1}}), shard)

	s.NoError(os.Remove(overrideTimings))
	_, err = testshard.FromEnvForPackage(two)
	s.ErrorContains(err, "no timings for lane")
	_, err = testshard.FromEnvForPackage(one)
	s.ErrorContains(err, "no sharding settings for package")

	s.T().Setenv("TESTSHARD_COUNT", "")
	s.T().Setenv("TESTSHARD_CONFIG_FILE", "missing.yml")
	shard, err = testshard.FromEnvForPackage(one)
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}

func (s *configSuite) TestLanePackagesShareShards(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(`lanes:
  integration:
    packages: [example.com/one, example.com/two]
`), 0600))
	timings := testshard.Timings{"example.com/one": {"TestOne": 1}, "example.com/two": {"TestTwo": 1}}
	s.NoError(testshard.WriteTimings(testshard.TimingsPath(path), map[string]testshard.Timings{"integration": timings}))
	s.T().Setenv("TESTSHARD_CONFIG_FILE", path)
	s.T().Setenv("TESTSHARD_COUNT", "5")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		shard, err := testshard.FromEnvForPackage(pkg)
		s.NoError(err)
		s.Equal(testshard.ShardWith(1, 5, pkg, timings), shard)
	}
}

func (s *configSuite) TestReadConfigRejectsInvalidLanes() {
	for name, tc := range map[string]struct{ yaml, want string }{
		"no lanes":           {"lanes: {}", "at least one lane"},
		"no packages":        {"lanes: {a: {shards: 2}}", "at least one package"},
		"package in 2 lanes": {"lanes: {a: {shards: 2, packages: [p]}, b: {shards: 2, packages: [p]}}", "is in lanes"},
	} {
		s.Run(name, func(s *configSuite) {
			path := filepath.Join(s.T().TempDir(), "test-shard.yml")
			s.NoError(os.WriteFile(path, []byte(tc.yaml), 0600))
			_, err := testshard.ReadConfig(path)
			s.ErrorContains(err, tc.want)
		})
	}
}

func (s *configSuite) TestTestBinaryShardUsesManifestPackage(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.T().Setenv(testshard.ConfigFileEnv, path)
	s.T().Setenv("TESTSHARD_COUNT", "5")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: [go.temporal.io/testx/testshard]}}"), 0600))
	timings := testshard.Timings{"go.temporal.io/testx/testshard": {"TestOne": 1}}
	s.NoError(testshard.WriteTimings(testshard.TimingsPath(path), map[string]testshard.Timings{"a": timings}))
	shard, err := testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.ShardWith(1, 5, "go.temporal.io/testx/testshard", timings), shard)

	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: [go.temporal.io/testx/testshard/subpackage]}}"), 0600))
	shard, err = testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}
