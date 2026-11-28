package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/testshard"
)

func TestUpdateSaltsUsesPackageMedians(t *testing.T) {
	t.Parallel()
	const pkg, other = "example.com/one", "example.com/two"
	salt := "old"
	first, second := "TestOne", "TestTwo"
	for testshard.Index(first, salt, 2) != testshard.Index(second, salt, 2) {
		salt += "x"
	}
	config := testshard.Config{Packages: map[string]testshard.PackageConfig{pkg: {Salt: salt}, other: {Salt: "keep"}}}
	samples := map[testUnit][]float64{
		{pkg, first}:   {1, 1000, 1},
		{pkg, second}:  {2, 2, 2},
		{other, first}: {10},
	}
	changed, err := updateSalts(config, []string{pkg}, samples, 2, 100, 0.1)
	require.NoError(t, err)
	require.True(t, changed)
	salt = config.Packages[pkg].Salt
	require.NotEqual(t, testshard.Index(first, salt, 2), testshard.Index(second, salt, 2))
	require.Equal(t, "keep", config.Packages[other].Salt)
}

func TestUpdateSaltsBalancesGroupAcrossPackages(t *testing.T) {
	t.Parallel()
	const one, two = "example.com/one", "example.com/two"
	const first, second = "TestOne", "TestTwo"
	salt := "old"
	for testshard.Index(first, salt, 2) != testshard.Index(second, salt, 2) {
		salt += "x"
	}
	config := testshard.Config{
		Packages: map[string]testshard.PackageConfig{one: {Group: "integration"}, two: {Group: "integration"}},
		Groups:   map[string]testshard.GroupConfig{"integration": {Salt: salt}, "other": {Salt: "keep"}},
	}
	samples := map[testUnit][]float64{{one, first}: {10}, {two, second}: {11}}

	selected, err := selectPackages(config, "", "integration")
	require.NoError(t, err)
	changed, err := updateSalts(config, selected, samples, 2, 100, 0.1)
	require.NoError(t, err)
	require.True(t, changed)
	salt = config.Groups["integration"].Salt
	require.NotEqual(t, testshard.Index(first, salt, 2), testshard.Index(second, salt, 2))
	require.Equal(t, "keep", config.Groups["other"].Salt)
}
