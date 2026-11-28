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
	path := filepath.Join(root, DefaultSaltFile)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"example.com/project/one":"first","example.com/project/two":"second"}}`), 0600))
	work := filepath.Join(root, "one")
	require.NoError(t, os.Mkdir(work, 0755))
	t.Chdir(work)
	t.Setenv(SaltFileEnv, "")
	t.Setenv("TESTSHARD_COUNT", "5")
	t.Setenv("TESTSHARD_INDEX", "1")

	shard, err := FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "first"}, shard)

	override := filepath.Join(root, "override.json")
	require.NoError(t, os.WriteFile(override, []byte(`{"packages":{"example.com/project/two":"override"}}`), 0600))
	t.Setenv(SaltFileEnv, override)
	shard, err = FromEnvForPackage(two)
	require.NoError(t, err)
	require.Equal(t, Shard{index: 1, total: 5, salt: "override"}, shard)
	_, err = FromEnvForPackage(one)
	require.ErrorContains(t, err, "no sharding salt for package")

	t.Setenv("TESTSHARD_COUNT", "")
	t.Setenv(SaltFileEnv, "missing.json")
	shard, err = FromEnvForPackage(one)
	require.NoError(t, err)
	require.Equal(t, Shard{}, shard)
}

func TestWriteSaltsPreservesOtherPackages(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "salts.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"packages":{"example.com/one":"old","example.com/two":"second"}}`), 0600))
	salts, err := ReadSalts(path)
	require.NoError(t, err)
	salts.Packages["example.com/one"] = "new"
	require.NoError(t, WriteSalts(path, salts))
	got, err := ReadSalts(path)
	require.NoError(t, err)
	require.Equal(t, Salts{Packages: map[string]string{"example.com/one": "new", "example.com/two": "second"}}, got)
}
