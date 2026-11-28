package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/testshard"
)

func TestUpdateSaltUsesPackageMedians(t *testing.T) {
	t.Parallel()
	const pkg, other = "example.com/one", "example.com/two"
	salt := "old"
	first, second := "TestOne", "TestTwo"
	for testshard.Index(first, salt, 2) != testshard.Index(second, salt, 2) {
		salt += "x"
	}
	lane := testshard.Lane{Shards: 2, Salt: salt, Packages: []string{pkg}}
	samples := map[testUnit][]float64{
		{pkg, first}:   {1, 1000, 1},
		{pkg, second}:  {2, 2, 2},
		{other, first}: {10},
	}
	got, changed, err := updateSalt("functional", lane, samples, 100, 0.1)
	require.NoError(t, err)
	require.True(t, changed)
	require.NotEqual(t, testshard.Index(first, got.Salt, 2), testshard.Index(second, got.Salt, 2))
	require.Equal(t, lane.Packages, got.Packages)
}

func TestUpdateSaltBalancesLaneAcrossPackages(t *testing.T) {
	t.Parallel()
	const one, two = "example.com/one", "example.com/two"
	const first, second = "TestOne", "TestTwo"
	salt := "old"
	for testshard.Index(first, salt, 2) != testshard.Index(second, salt, 2) {
		salt += "x"
	}
	lane := testshard.Lane{Shards: 2, Salt: salt, Packages: []string{one, two}}
	samples := map[testUnit][]float64{{one, first}: {10}, {two, second}: {11}}

	got, changed, err := updateSalt("integration", lane, samples, 100, 0.1)
	require.NoError(t, err)
	require.True(t, changed)
	require.NotEqual(t, testshard.Index(first, got.Salt, 2), testshard.Index(second, got.Salt, 2))
}

func TestUpdateSaltRequiresDurationsForEveryPackage(t *testing.T) {
	t.Parallel()
	lane := testshard.Lane{Shards: 2, Salt: "old", Packages: []string{"example.com/one", "example.com/two"}}
	_, _, err := updateSalt("functional", lane, map[testUnit][]float64{{"example.com/one", "TestOne"}: {1}}, 10, 0.1)
	require.ErrorContains(t, err, `no test durations for package "example.com/two"`)
}

func TestWriteGitHubOutputs(t *testing.T) {
	out := filepath.Join(t.TempDir(), "output")
	t.Setenv("GITHUB_OUTPUT", out)
	require.NoError(t, writeGitHubOutputs(".github/test-shard.yml", true))
	data, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, "file=.github/test-shard.yml\nchanged=true\n", string(data))

	t.Setenv("GITHUB_OUTPUT", "")
	require.NoError(t, writeGitHubOutputs(".github/test-shard.yml", false))
}
