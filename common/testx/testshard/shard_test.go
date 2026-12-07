package testshard_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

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
	name := s.T().Name()
	s.RunSequential("suite", func(s *shardSuite) {
		t := s.T() // Not usable after the nested Run.
		selected.SkipUnlessInShard(t)
		s.RunSequential("nested", func(s *shardSuite) {
			t := s.T()
			t.Cleanup(func() {
				if t.Skipped() {
					t.Error("a selected parent's descendants must stay on its shard")
				}
			})
			other.SkipUnlessInShard(t)
		})
		t.Cleanup(func() {
			if t.Skipped() {
				t.Error("the first sharding decision must be retained")
			}
		})
		other.SkipUnlessInShard(t)
	})
	s.RunSequential("selection is removed", func(s *shardSuite) {
		s.False(testshard.AlreadySelected(name+"/suite"), "selection must be removed when its test finishes")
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
