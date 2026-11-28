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
	path := filepath.Join(root, ".github", "test-shard.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"example.com/project/one":{"salt":"first"},"example.com/project/two":{"salt":"second"}}}`), 0600))
	work := filepath.Join(root, "one")
	require.NoError(t, os.Mkdir(work, 0755))
	t.Chdir(work)
	t.Setenv("TESTSHARD_CONFIG_FILE", "")
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	shard, err := FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "first"}, shard)

	override := filepath.Join(root, "override.json")
	require.NoError(t, os.WriteFile(override, []byte(`{"packages":{"example.com/project/two":{"salt":"override"}}}`), 0600))
	t.Setenv("TESTSHARD_CONFIG_FILE", override)
	shard, err = FromEnvForPackage(two)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "override"}, shard)
	_, err = FromEnvForPackage(one)
	require.ErrorContains(t, err, "no sharding salt for package")

	t.Setenv("TESTSHARD_COUNT", "")
	t.Setenv("TESTSHARD_CONFIG_FILE", "missing.json")
	shard, err = FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}

func TestWriteConfigPreservesOtherPackages(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "test-shard.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"example.com/one":{"salt":"old"},"example.com/two":{"salt":"second"}}}`), 0600))
	config, err := ReadConfig(path)
	require.NoError(t, err)
	settings := config.Packages["example.com/one"]
	settings.Salt = "new"
	config.Packages["example.com/one"] = settings
	require.NoError(t, WriteConfig(path, config))
	got, err := ReadConfig(path)
	require.NoError(t, err)
	require.Equal(t, Config{Packages: map[string]PackageConfig{
		"example.com/one": {Salt: "new"},
		"example.com/two": {Salt: "second"},
	}}, got)
}

func TestGroupSaltByPackage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"packages": {
			"example.com/one": {"group": "integration"},
			"example.com/two": {"group": "integration"}
		},
		"groups": {"integration": {"salt": "shared"}}
	}`), 0600))
	t.Setenv("TESTSHARD_CONFIG_FILE", path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		shard, err := FromEnvForPackage(pkg)
		require.NoError(t, err)
		require.Equal(t, Shard{index: 1, total: 5, salt: "shared"}, shard)
	}
}

func TestTestBinaryShardUsesManifestPackage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test-shard.json")
	t.Setenv(ConfigFileEnv, path)
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"go.temporal.io/testx/testshard":{"salt":"matched"}}}`), 0600))
	shard, err := fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "matched"}, shard)

	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"go.temporal.io/testx/testshard/subpackage":{"salt":"other"}}}`), 0600))
	shard, err = fromTestEnv()
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}
