package testshard_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type shardSuite struct {
	parallelsuite.Suite[*shardSuite]
}

func TestShard(t *testing.T) {
	parallelsuite.Run(t, &shardSuite{})
}

func (s *shardSuite) TestFromEnv(parallelsuite.Sequential) {
	for _, tc := range []struct {
		name    string
		total   string
		index   string
		want    testshard.Shard
		wantErr string
	}{
		{name: "unset"},
		{name: "total missing", index: "1"},
		{name: "index missing", total: "4"},
		{name: "one shard", total: "1", index: "0", want: shardOf(0, 1, "")},
		{name: "first shard", total: "4", index: "0", want: shardOf(0, 4, "")},
		{name: "last shard", total: "4", index: "3", want: shardOf(3, 4, "")},
		{name: "malformed total", total: "four", index: "0", wantErr: `parsing TESTSHARD_COUNT: strconv.Atoi: parsing "four": invalid syntax`},
		{name: "zero total", total: "0", index: "0", wantErr: "TESTSHARD_COUNT must be positive: 0"},
		{name: "negative total", total: "-1", index: "0", wantErr: "TESTSHARD_COUNT must be positive: -1"},
		{name: "malformed index", total: "4", index: "first", wantErr: `parsing TESTSHARD_INDEX: strconv.Atoi: parsing "first": invalid syntax`},
		{name: "negative index", total: "4", index: "-1", wantErr: "TESTSHARD_INDEX out of bounds: -1 must be in [0, 4)"},
		{name: "index equal to total", total: "4", index: "4", wantErr: "TESTSHARD_INDEX out of bounds: 4 must be in [0, 4)"},
	} {
		s.RunSequential(tc.name, func(s *shardSuite) {
			s.T().Setenv("TESTSHARD_COUNT", tc.total)
			s.T().Setenv("TESTSHARD_INDEX", tc.index)
			shard, err := testshard.FromEnv()
			if tc.wantErr != "" {
				s.EqualError(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(tc.want, shard)
		})
	}
}

func (s *shardSuite) TestTestBinaryShardUsesManifestPackage(parallelsuite.Sequential) {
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

func (s *shardSuite) TestFromEnvForPackageUsesTheLaneTimings(parallelsuite.Sequential) {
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
			s.Equal(slices.Contains(owns.one, name), testshard.ShouldRunTest(first, name), "%s on shard %s", name, index)
		}
		s.Equal(slices.Contains(owns.two, "Middle"), testshard.ShouldRunTest(second, "Middle"), "Middle on shard %s", index)
	}

	s.T().Setenv("TESTSHARD_COUNT", "")
	s.T().Setenv(testshard.ConfigFileEnv, "missing.yml")
	shard, err := testshard.FromEnvForPackage(one)
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}

func (s *shardSuite) TestShouldRunTestOwner(parallelsuite.Sequential) {
	for _, tc := range []struct {
		name  string
		owner string
	}{
		{name: "TestSuite/TestMethod", owner: "3"},
		{name: "TestSkipUnlessInShardProcess", owner: "2"},
	} {
		s.RunSequential(tc.name, func(s *shardSuite) {
			s.T().Setenv("TESTSHARD_COUNT", "4")
			for _, index := range []string{"0", "1", "2", "3"} {
				s.T().Setenv("TESTSHARD_INDEX", index)
				shard, err := testshard.FromEnv()
				s.NoError(err)
				s.Equal(index == tc.owner, testshard.ShouldRunTest(shard, tc.name))
			}
		})
	}
}

func (s *shardSuite) TestSkipUnlessInShardInheritsSelection() {
	selected := shardOf(0, 1, "")
	other := shardOf(0, 4, "")
	name := s.T().Name() + "/suite"
	s.False(testshard.ShouldRunTest(other, name), "the other shard must not own the test")
	s.RunSequential("suite", func(s *shardSuite) {
		t := s.T() // Not usable after the nested Run.
		selected.SkipUnlessInShard(t)
		s.RunSequential("nested", func(s *shardSuite) {
			t := s.T()
			t.Cleanup(func() {
				require.False(t, t.Skipped(), "a selected parent's descendants must stay on its shard")
			})
			other.SkipUnlessInShard(t)
		})
		t.Cleanup(func() {
			require.False(t, t.Skipped(), "the first sharding decision must be retained")
		})
		other.SkipUnlessInShard(t)
	})
	s.RunSequential("selection is removed", func(s *shardSuite) {
		s.False(testshard.ShouldRunTest(other, name), "selection must be removed when its test finishes")
	})
}

func (s *shardSuite) TestSkipUnlessInShardProcess() {
	if os.Getenv("TESTX_SKIP_PROCESS") == "" {
		return
	}
	if os.Getenv(testshard.ConfigFileEnv) != "" {
		testshard.SkipUnlessInTestShard(s.T())
	} else {
		testshard.SkipUnlessInShard(s.T())
	}
	s.T().Log("test body ran")
}

func (s *shardSuite) TestSkipUnlessInShard() {
	for _, tc := range []struct {
		name     string
		total    string
		index    string
		manifest bool
		wantRun  bool
		wantErr  string
	}{
		{name: "disabled", wantRun: true},
		{name: "owns test", total: "4", index: "2", wantRun: true},
		{name: "other shard", total: "4", index: "1"},
		{name: "manifest owns test", total: "4", index: "2", manifest: true, wantRun: true},
		{name: "manifest assigns another shard", total: "4", index: "1", manifest: true},
		{name: "misconfigured", total: "0", index: "0", wantErr: "TESTSHARD_COUNT must be positive: 0"},
	} {
		s.Run(tc.name, func(s *shardSuite) {
			executable, err := os.Executable()
			s.NoError(err)
			cmd := exec.CommandContext(s.T().Context(), executable, "-test.run=^TestShard$/^TestSkipUnlessInShardProcess$", "-test.v")
			configFile := ""
			if tc.manifest {
				configFile = filepath.Join(s.T().TempDir(), "test-shard.yml")
				s.NoError(os.WriteFile(configFile, []byte("lanes: {a: {packages: [go.temporal.io/testx/testshard]}}"), 0600))
				s.NoError(lanes.WriteTimings(lanes.TimingsPath(configFile), map[string]lanes.Timings{"a": {"go.temporal.io/testx/testshard": {"Other": 1}}}))
			}
			cmd.Env = append(os.Environ(), "TESTX_SKIP_PROCESS=1",
				"TESTSHARD_COUNT="+tc.total, "TESTSHARD_INDEX="+tc.index, testshard.ConfigFileEnv+"="+configFile)
			output, err := cmd.CombinedOutput()
			if tc.wantErr != "" {
				s.Error(err, "%s", output)
				s.Contains(string(output), tc.wantErr)
				s.NotContains(string(output), "panic:")
				return
			}
			s.NoError(err, "%s", output)
			if tc.wantRun {
				s.Contains(string(output), "test body ran")
			} else {
				s.NotContains(string(output), "test body ran")
			}
		})
	}
}

// shardOf returns the shard that fromEnvWithoutTimings builds for a package without timings.
func shardOf(index, total int, pkg string) testshard.Shard {
	return testshard.ShardWith(index, total, pkg, nil)
}
