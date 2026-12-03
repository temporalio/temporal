package testshard

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPackageSettings(t *testing.T) {
	const one, two = "example.com/project/one", "example.com/project/two"
	root := t.TempDir()
	path := filepath.Join(root, ".github", "test-shard.yml")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, []byte(`lanes:
  first: {shards: 5, packages: [example.com/project/one]}
  second: {shards: 5, packages: [example.com/project/two]}
`), 0600))
	require.NoError(t, WriteTimings(TimingsPath(path), map[string]Timings{"first": {one: {"TestOne": 1}}, "second": {two: {"TestTwo": 1}}}))
	work := filepath.Join(root, "one")
	require.NoError(t, os.Mkdir(work, 0755))
	t.Chdir(work)
	t.Setenv("TESTSHARD_CONFIG_FILE", "")
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	shard, err := FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, shardWith(1, 5, one, Timings{one: {"TestOne": 1}}), shard)

	override := filepath.Join(root, "override.yml")
	require.NoError(t, os.WriteFile(override, []byte("lanes:\n  other: {shards: 5, packages: [example.com/project/two]}\n"), 0600))
	overrideTimings := filepath.Join(root, TimingsFile)
	require.NoError(t, WriteTimings(overrideTimings, map[string]Timings{"other": {two: {"TestOverride": 1}}}))
	t.Setenv("TESTSHARD_CONFIG_FILE", override)
	shard, err = FromEnvForPackage(two)
	require.NoError(t, err)
	require.Equal(t, shardWith(1, 5, two, Timings{two: {"TestOverride": 1}}), shard)

	require.NoError(t, os.Remove(overrideTimings))
	_, err = FromEnvForPackage(two)
	require.ErrorContains(t, err, "no timings for lane")
	_, err = FromEnvForPackage(one)
	require.ErrorContains(t, err, "no sharding settings for package")

	t.Setenv("TESTSHARD_COUNT", "")
	t.Setenv("TESTSHARD_CONFIG_FILE", "missing.yml")
	shard, err = FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}

func TestLanePackagesShareShards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.yml")
	require.NoError(t, os.WriteFile(path, []byte(`lanes:
  integration:
    shards: 5
    packages: [example.com/one, example.com/two]
`), 0600))
	timings := Timings{"example.com/one": {"TestOne": 1}, "example.com/two": {"TestTwo": 1}}
	require.NoError(t, WriteTimings(TimingsPath(path), map[string]Timings{"integration": timings}))
	t.Setenv("TESTSHARD_CONFIG_FILE", path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		shard, err := FromEnvForPackage(pkg)
		require.NoError(t, err)
		require.Equal(t, shardWith(1, 5, pkg, timings), shard)
	}
}

func TestReadConfigRejectsInvalidLanes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ yaml, want string }{
		"no lanes":           {"lanes: {}", "at least one lane"},
		"no shards":          {"lanes: {a: {packages: [p]}}", "positive shard count"},
		"no packages":        {"lanes: {a: {shards: 2}}", "at least one package"},
		"package in 2 lanes": {"lanes: {a: {shards: 2, packages: [p]}, b: {shards: 2, packages: [p]}}", "is in lanes"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "test-shard.yml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0600))
			_, err := ReadConfig(path)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestTestBinaryShardUsesManifestPackage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.yml")
	t.Setenv(ConfigFileEnv, path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	require.NoError(t, os.WriteFile(path, []byte("lanes: {a: {shards: 5, packages: [go.temporal.io/testx/testshard]}}"), 0600))
	timings := Timings{"go.temporal.io/testx/testshard": {"TestOne": 1}}
	require.NoError(t, WriteTimings(TimingsPath(path), map[string]Timings{"a": timings}))
	shard, err := fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, shardWith(1, 5, "go.temporal.io/testx/testshard", timings), shard)

	require.NoError(t, os.WriteFile(path, []byte("lanes: {a: {shards: 5, packages: [go.temporal.io/testx/testshard/subpackage]}}"), 0600))
	shard, err = fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}
