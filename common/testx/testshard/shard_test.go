package testshard_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

var (
	testPackage  = reflect.TypeFor[testshard.Shard]().PkgPath()
	testManifest = "lanes: {a: {packages: [" + testPackage + "]}}"
)

type shardSuite struct {
	parallelsuite.Suite[*shardSuite]
}

func TestShard(t *testing.T) {
	parallelsuite.Run(t, &shardSuite{})
}

func (s *shardSuite) TestFromTestEnv(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(testManifest), 0600))
	timings := lanes.Timings{testPackage: {Tests: map[string]int64{"TestOne": 1}}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"a": timings}))
	s.T().Setenv(lanes.ConfigFileEnv, path)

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
		{name: "one shard", total: "1", index: "0", want: testshard.ShardWith(0, 1, testPackage, timings)},
		{name: "first shard", total: "4", index: "0", want: testshard.ShardWith(0, 4, testPackage, timings)},
		{name: "last shard", total: "4", index: "3", want: testshard.ShardWith(3, 4, testPackage, timings)},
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
			shard, err := testshard.FromTestEnvUncached()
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
	s.T().Setenv(lanes.ConfigFileEnv, path)
	s.T().Setenv("TESTSHARD_COUNT", "5")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	s.NoError(os.WriteFile(path, []byte(testManifest), 0600))
	timings := lanes.Timings{testPackage: {Tests: map[string]int64{"TestOne": 1}}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"a": timings}))
	shard, err := testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.ShardWith(1, 5, testPackage, timings), shard)

	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: ["+testPackage+"/subpackage]}}"), 0600))
	shard, err = testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}

func (s *shardSuite) TestInvalidIndexTakesPrecedenceOverMissingTimings(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(testManifest), 0600))
	s.T().Setenv(lanes.ConfigFileEnv, path)
	s.T().Setenv("TESTSHARD_COUNT", "4")
	s.T().Setenv("TESTSHARD_INDEX", "4")

	_, err := testshard.FromTestEnvUncached()
	s.EqualError(err, "TESTSHARD_INDEX out of bounds: 4 must be in [0, 4)")
}

func (s *shardSuite) TestTestBinaryShardUsesLaneTimings(parallelsuite.Sequential) {
	const other = "example.com/other"
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: ["+testPackage+", "+other+"]}}"), 0600))
	timings := lanes.Timings{testPackage: {Tests: map[string]int64{"Heavy": 100, "Light": 1}}, other: {Tests: map[string]int64{"Middle": 60}}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"a": timings}))
	s.T().Setenv(lanes.ConfigFileEnv, path)
	s.T().Setenv("TESTSHARD_COUNT", "2")
	s.T().Setenv("TESTSHARD_INDEX", "1")

	// The lane's packages share the shards: Heavy→0, Middle→1, Light→1.
	shard, err := testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(0, testshard.IndexForTest(shard, "Heavy"))
	s.Equal(1, testshard.IndexForTest(shard, "Light"))
	plan, _, err := lanes.PackagePlan(other, 2)
	s.NoError(err)
	s.Equal(1, plan.Shard(other, "Middle"))

	s.T().Setenv("TESTSHARD_COUNT", "")
	s.T().Setenv(lanes.ConfigFileEnv, "missing.yml")
	shard, err = testshard.FromTestEnvUncached()
	s.NoError(err)
	s.Equal(testshard.Shard{}, shard)
}

func (s *shardSuite) TestHashOwners() {
	shard := testshard.ShardWith(0, 4, testPackage, lanes.Timings{testPackage: {Tests: map[string]int64{"TestOther": 1}}})
	s.Equal(3, testshard.IndexForTest(shard, "TestSuite/TestMethod"))
	s.Equal(2, testshard.IndexForTest(shard, "TestSkipUnlessInShardProcess"))
}

func (s *shardSuite) TestSkipUnlessInShardInheritsSelection() {
	selected := testshard.ShardWith(0, 1, testPackage, nil)
	name := s.T().Name() + "/suite"
	other := testshard.ShardWith(2, 3, testPackage, lanes.Timings{testPackage: {Tests: map[string]int64{name: 1, name + "/nested": 1}}})
	s.RunSequential("suite", func(s *shardSuite) {
		t := s.T() // Not usable after the nested Run.
		testshard.SkipUnlessInShardForTest(selected, t)
		s.RunSequential("nested", func(s *shardSuite) {
			t := s.T()
			t.Cleanup(func() {
				require.False(t, t.Skipped(), "a selected parent's descendants must stay on its shard")
			})
			testshard.SkipUnlessInShardForTest(other, t)
		})
		t.Cleanup(func() {
			require.False(t, t.Skipped(), "the first sharding decision must be retained")
		})
		testshard.SkipUnlessInShardForTest(other, t)
	})
	s.RunSequential("selection is removed", func(s *shardSuite) {
		s.False(testshard.AlreadySelected(name), "selection must be removed when its test finishes")
	})
}

func (s *shardSuite) TestSkipUnlessInShardProcess() {
	if os.Getenv("TESTX_SKIP_PROCESS") == "" {
		return
	}
	testshard.SkipUnlessInTestShard(s.T())
	testshard.SkipUnlessInTestShard(s.T())
	s.T().Log("test body ran")
	s.Run("nested", func(s *shardSuite) {
		testshard.SkipUnlessInTestShard(s.T())
		s.T().Log("nested body ran")
	})
}

func (s *shardSuite) TestNoManifestFailsWhenShardingRequested() {
	dir, err := filepath.EvalSymlinks(s.T().TempDir())
	s.NoError(err)
	executable, err := os.Executable()
	s.NoError(err)
	cmd := exec.CommandContext(s.Context(), executable, "-test.run=^TestShard$/^TestSkipUnlessInShardProcess$", "-test.v")
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), "TESTX_SKIP_PROCESS=1",
		"TESTSHARD_COUNT=4", "TESTSHARD_INDEX=1", lanes.ConfigFileEnv+"=")
	output, err := cmd.CombinedOutput()
	s.Error(err, "%s", output)
	s.Contains(string(output), fmt.Sprintf("sharding was requested through TESTSHARD_COUNT/TESTSHARD_INDEX but no test sharding manifest was found in %q or its parents", dir))
	s.Contains(string(output), ".github/test-shard.yml")
	s.Contains(string(output), "Set TESTSHARD_CONFIG_FILE to specify a manifest")
	s.NotContains(string(output), "test body ran")
}

func (s *shardSuite) TestSkipUnlessInShardWithoutTimingsFile() {
	const total = 4
	const name = "TestShard/TestSkipUnlessInShardProcess"
	owner := lanes.Index(testPackage, total)
	other := (owner + 1) % total
	configFile := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(configFile, []byte(testManifest), 0600))
	for _, tc := range []struct {
		name  string
		index int
		want  string
	}{
		{name: "owner", index: owner, want: "test body ran"},
		{name: "other shard", index: other, want: lanes.SkipMessage(name, other+1, total, owner+1)},
	} {
		s.Run(tc.name, func(s *shardSuite) {
			executable, err := os.Executable()
			s.NoError(err)
			cmd := exec.CommandContext(s.Context(), executable, "-test.run=^TestShard$/^TestSkipUnlessInShardProcess$", "-test.v")
			cmd.Env = append(cmd.Environ(), "TESTX_SKIP_PROCESS=1",
				"TESTSHARD_COUNT="+strconv.Itoa(total), "TESTSHARD_INDEX="+strconv.Itoa(tc.index), lanes.ConfigFileEnv+"="+configFile)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			s.NoError(err, "%s%s", stderr.String(), stdout)
			s.Contains(string(stdout), tc.want)
			s.Equal(fmt.Sprintf("No timings file at %q. Lane %q is sharded by package path hash. Run optimize-test-sharding on recent runs to balance it.\n",
				lanes.TimingsPath(configFile), "a"), stderr.String())
		})
	}
}

func (s *shardSuite) TestSkipUnlessInShard() {
	missingConfig := filepath.Join(s.T().TempDir(), "missing.yml")
	for _, tc := range []struct {
		name    string
		total   string
		index   string
		unit    string
		wholeMs int64
		wantRun bool
		want    string
		wantErr string
	}{
		{name: "disabled", wantRun: true},
		{name: "owns untimed test", total: "4", index: "2", unit: "Other", wantRun: true},
		{name: "another shard owns untimed test", total: "4", index: "1", unit: "Other", want: "Skipping TestShard/TestSkipUnlessInShardProcess in test shard 2/4 (it runs in 3)"},
		{name: "owns timed test", total: "4", index: "0", unit: "TestShard/TestSkipUnlessInShardProcess", wantRun: true},
		{name: "another shard owns timed test", total: "4", index: "2", unit: "TestShard/TestSkipUnlessInShardProcess", want: "Skipping TestShard/TestSkipUnlessInShardProcess in test shard 3/4 (it runs in 1)"},
		{name: "owns whole package", total: "4", index: "0", wholeMs: 1, wantRun: true},
		{name: "another shard owns whole package", total: "4", index: "2", wholeMs: 1, want: "Skipping TestShard/TestSkipUnlessInShardProcess in test shard 3/4 (it runs in 1)"},
		{name: "misconfigured", total: "0", index: "0", wantErr: "TESTSHARD_COUNT must be positive: 0"},
		{name: "explicit manifest missing", total: "4", index: "0", wantErr: "open " + missingConfig + ":"},
	} {
		s.Run(tc.name, func(s *shardSuite) {
			executable, err := os.Executable()
			s.NoError(err)
			cmd := exec.CommandContext(s.Context(), executable, "-test.run=^TestShard$/^TestSkipUnlessInShardProcess$", "-test.v")
			configFile := missingConfig
			if tc.unit != "" || tc.wholeMs != 0 {
				configFile = filepath.Join(s.T().TempDir(), "test-shard.yml")
				s.NoError(os.WriteFile(configFile, []byte(testManifest), 0600))
				timing := lanes.PackageTiming{MS: tc.wholeMs}
				if tc.unit != "" {
					timing.Tests = map[string]int64{tc.unit: 1}
				}
				s.NoError(lanes.WriteTimings(lanes.TimingsPath(configFile), map[string]lanes.Timings{"a": {testPackage: timing}}))
			}
			cmd.Env = append(os.Environ(), "TESTX_SKIP_PROCESS=1",
				"TESTSHARD_COUNT="+tc.total, "TESTSHARD_INDEX="+tc.index, lanes.ConfigFileEnv+"="+configFile)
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
				s.Contains(string(output), "nested body ran")
			} else {
				s.NotContains(string(output), "test body ran")
				s.NotContains(string(output), "nested body ran")
				s.Contains(string(output), tc.want)
			}
		})
	}
}

func (s *shardSuite) TestListMode() {
	const conflict = "TESTSHARD_LIST_FILE cannot be combined with TESTSHARD_COUNT or TESTSHARD_INDEX"
	const unit = "TestShard/TestListModeProcess"
	for _, tc := range []struct {
		name     string
		manifest string
		count    string
		index    string
		want     map[string]map[string]bool
		wantErr  string
	}{
		{
			name:     "only outermost calls",
			manifest: testManifest,
			want:     map[string]map[string]bool{testPackage: {unit: true}},
		},
		{name: "package outside manifest", manifest: "lanes: {a: {packages: [example.com/other]}}"},
		{name: "missing manifest", wantErr: "no test sharding manifest was found"},
		{name: "conflicts with shard count", count: "2", wantErr: conflict},
		{name: "conflicts with shard index", index: "0", wantErr: conflict},
	} {
		s.Run(tc.name, func(s *shardSuite) {
			dir := s.T().TempDir()
			if tc.manifest != "" {
				path := filepath.Join(dir, lanes.DefaultConfigFile)
				s.NoError(os.MkdirAll(filepath.Dir(path), 0o755))
				s.NoError(os.WriteFile(path, []byte(tc.manifest), 0o600))
			}
			listFile := filepath.Join(dir, "units.tsv")
			executable, err := os.Executable()
			s.NoError(err)
			cmd := exec.CommandContext(s.Context(), executable, "-test.run=^TestShard$/^TestListModeProcess$", "-test.v")
			cmd.Dir = dir
			cmd.Env = append(cmd.Environ(), "TESTX_LIST_PROCESS=1", testshard.ListFileEnv+"="+listFile,
				"TESTSHARD_COUNT="+tc.count, "TESTSHARD_INDEX="+tc.index, lanes.ConfigFileEnv+"=")
			output, err := cmd.CombinedOutput()
			switch {
			case tc.wantErr != "":
				s.Error(err, "%s", output)
				s.Contains(string(output), tc.wantErr)
				s.NoFileExists(listFile)
			case tc.want == nil:
				s.NoError(err, "%s", output)
				s.Contains(string(output), "nested test ran")
				s.NoFileExists(listFile)
			default:
				s.NoError(err, "%s", output)
				s.Contains(string(output), "Listing "+unit+" for test sharding")
				s.NotContains(string(output), "nested test ran")
				s.Empty(slices.Collect(lanes.ParseSkips(string(output))))
				units, err := lanes.ReadUnits(listFile)
				s.NoError(err)
				s.Equal(tc.want, units)
			}
		})
	}
}

// TestListModeProcess is the suite method exercised by TestListMode in a child process.
func (s *shardSuite) TestListModeProcess() {
	if os.Getenv("TESTX_LIST_PROCESS") == "" {
		return
	}
	s.Run("nested", func(s *shardSuite) {
		testshard.SkipUnlessInTestShard(s.T())
		s.T().Log("nested test ran")
	})
}
