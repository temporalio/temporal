package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/testshard"
)

func TestUpdateSaltsUsesPackageMedians(t *testing.T) {
	t.Parallel()
	const pkg, other = "example.com/one", "example.com/two"
	salts := testshard.Salts{Packages: map[string]string{pkg: "old", other: "keep"}}
	first, second := "TestOne", "TestTwo"
	for testshard.Index(first, salts.Packages[pkg], 2) != testshard.Index(second, salts.Packages[pkg], 2) {
		salts.Packages[pkg] += "x"
	}
	samples := map[testUnit][]float64{
		{pkg, first}:   {1, 1000, 1},
		{pkg, second}:  {2, 2, 2},
		{other, first}: {10},
	}
	changed, err := updateSalts(salts, []string{pkg}, samples, 2, 100, 0.1)
	require.NoError(t, err)
	require.True(t, changed)
	require.NotEqual(t, testshard.Index(first, salts.Packages[pkg], 2), testshard.Index(second, salts.Packages[pkg], 2))
	require.Equal(t, "keep", salts.Packages[other])
}
