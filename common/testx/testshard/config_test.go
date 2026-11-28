package testshard

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPackageSalt(t *testing.T) {
	const one, two = "example.com/project/one", "example.com/project/two"
	root := t.TempDir()
	path := filepath.Join(root, ".github", "test-shard.yml")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, []byte(`lanes:
  first: {shards: 5, salt: first, packages: [example.com/project/one]}
  second: {shards: 5, salt: second, packages: [example.com/project/two]}
`), 0600))
	work := filepath.Join(root, "one")
	require.NoError(t, os.Mkdir(work, 0755))
	t.Chdir(work)
	t.Setenv("TESTSHARD_CONFIG_FILE", "")
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	shard, err := FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "first"}, shard)

	override := filepath.Join(root, "override.yml")
	require.NoError(t, os.WriteFile(override, []byte("lanes:\n  other: {shards: 5, salt: override, packages: [example.com/project/two]}\n"), 0600))
	t.Setenv("TESTSHARD_CONFIG_FILE", override)
	shard, err = FromEnvForPackage(two)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "override"}, shard)
	_, err = FromEnvForPackage(one)
	require.ErrorContains(t, err, "no sharding salt for package")

	t.Setenv("TESTSHARD_COUNT", "")
	t.Setenv("TESTSHARD_CONFIG_FILE", "missing.yml")
	shard, err = FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}

func TestLanePackagesShareSalt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.yml")
	require.NoError(t, os.WriteFile(path, []byte(`lanes:
  integration:
    shards: 5
    salt: shared
    packages: [example.com/one, example.com/two]
`), 0600))
	t.Setenv("TESTSHARD_CONFIG_FILE", path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		shard, err := FromEnvForPackage(pkg)
		require.NoError(t, err)
		require.Equal(t, Shard{index: 1, total: 5, salt: "shared"}, shard)
	}
}

func TestReadConfigRejectsInvalidLanes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ yaml, want string }{
		"no lanes":           {"lanes: {}", "at least one lane"},
		"no shards":          {"lanes: {a: {salt: s, packages: [p]}}", "positive shard count"},
		"no salt":            {"lanes: {a: {shards: 2, packages: [p]}}", "requires a salt"},
		"no packages":        {"lanes: {a: {shards: 2, salt: s}}", "at least one package"},
		"package in 2 lanes": {"lanes: {a: {shards: 2, salt: s, packages: [p]}, b: {shards: 2, salt: s, packages: [p]}}", "is in lanes"},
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

func TestWriteSaltsKeepsCommentsAndOtherFields(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "test-shard.yml")
	require.NoError(t, os.WriteFile(path, []byte(`# Sharded CI lanes.
lanes:
  functional:
    shards: 5 # matches the CI job count
    salt: old
    packages: [example.com/one]
  xdc:
    shards: 3
    salt: keep
    packages: [example.com/two]
`), 0600))
	require.NoError(t, WriteSalts(path, map[string]string{"functional": "new"}))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(data), "# Sharded CI lanes.")
	require.Contains(t, string(data), "# matches the CI job count")
	config, err := ReadConfig(path)
	require.NoError(t, err)
	require.Equal(t, Config{Lanes: map[string]Lane{
		"functional": {Shards: 5, Salt: "new", Packages: []string{"example.com/one"}},
		"xdc":        {Shards: 3, Salt: "keep", Packages: []string{"example.com/two"}},
	}}, config)
}

func TestTestBinaryShardUsesManifestPackage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.yml")
	t.Setenv(ConfigFileEnv, path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	require.NoError(t, os.WriteFile(path, []byte("lanes: {a: {shards: 5, salt: matched, packages: [go.temporal.io/testx/testshard]}}"), 0600))
	shard, err := fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "matched"}, shard)

	require.NoError(t, os.WriteFile(path, []byte("lanes: {a: {shards: 5, salt: other, packages: [go.temporal.io/testx/testshard/subpackage]}}"), 0600))
	shard, err = fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}
