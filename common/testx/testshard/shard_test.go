package testshard

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFromEnv(t *testing.T) {
	for _, tc := range []struct {
		name    string
		total   string
		index   string
		want    Shard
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
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TESTSHARD_COUNT", tc.total)
			t.Setenv("TESTSHARD_INDEX", tc.index)
			shard, err := FromEnv()
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, shard)
		})
	}
}

func TestShouldRunTestOwner(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner string
	}{
		{name: "TestSuite/TestMethod", owner: "3"},
		{name: "TestSkipUnlessInShardProcess", owner: "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TESTSHARD_COUNT", "4")
			for _, index := range []string{"0", "1", "2", "3"} {
				t.Setenv("TESTSHARD_INDEX", index)
				shard, err := FromEnv()
				require.NoError(t, err)
				require.Equal(t, index == tc.owner, shard.ShouldRunTest(tc.name))
			}
		})
	}
}

func TestSkipUnlessInShardInheritsSelection(t *testing.T) {
	t.Parallel()
	selected := shardOf(0, 1, "")
	other := shardOf(0, 4, "")
	t.Run("suite", func(t *testing.T) {
		selected.SkipUnlessInShard(t)
		t.Run("nested", func(t *testing.T) {
			t.Cleanup(func() { require.False(t, t.Skipped(), "a selected parent's descendants must stay on its shard") })
			other.SkipUnlessInShard(t)
		})
		t.Cleanup(func() { require.False(t, t.Skipped(), "the first sharding decision must be retained") })
		other.SkipUnlessInShard(t)
	})
	require.False(t, alreadySelected(t.Name()+"/suite"), "selection must be removed when its test finishes")
}

func TestSkipUnlessInShardProcess(t *testing.T) {
	if os.Getenv("TESTX_SKIP_PROCESS") == "" {
		return
	}
	if os.Getenv(ConfigFileEnv) != "" {
		SkipUnlessInTestShard(t)
	} else {
		SkipUnlessInShard(t)
	}
	t.Log("test body ran")
}

func TestSkipUnlessInShard(t *testing.T) {
	t.Parallel()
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
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			executable, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestSkipUnlessInShardProcess$", "-test.v")
			configFile := ""
			if tc.manifest {
				configFile = filepath.Join(t.TempDir(), "test-shard.yml")
				require.NoError(t, os.WriteFile(configFile, []byte("lanes: {a: {shards: 4, packages: [go.temporal.io/testx/testshard]}}"), 0600))
				require.NoError(t, WriteTimings(TimingsPath(configFile), map[string]Timings{"a": {"go.temporal.io/testx/testshard": {"Other": 1}}}))
			}
			cmd.Env = append(os.Environ(), "TESTX_SKIP_PROCESS=1",
				"TESTSHARD_COUNT="+tc.total, "TESTSHARD_INDEX="+tc.index, ConfigFileEnv+"="+configFile)
			output, err := cmd.CombinedOutput()
			if tc.wantErr != "" {
				require.Error(t, err, "%s", output)
				require.Contains(t, string(output), tc.wantErr)
				require.NotContains(t, string(output), "panic:")
				return
			}
			require.NoError(t, err, "%s", output)
			if tc.wantRun {
				require.Contains(t, string(output), "test body ran")
			} else {
				require.NotContains(t, string(output), "test body ran")
			}
		})
	}
}

// shardOf returns the shard that FromEnv builds for a package without timings.
func shardOf(index, total int, pkg string) Shard {
	return shardWith(index, total, pkg, nil)
}

// shardWith returns the shard that FromEnvForPackage builds for a lane with the timings.
func shardWith(index, total int, pkg string, timings Timings) Shard {
	return Shard{index: index, total: total, pkg: pkg, assigner: NewAssigner(total, timings)}
}
