package main

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard"
)

type balanceSuite struct {
	parallelsuite.Suite[*balanceSuite]
}

func TestBalance(t *testing.T) {
	parallelsuite.Run(t, &balanceSuite{})
}

func (s *balanceSuite) TestUpdateSaltUsesPackageMedians() {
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
	s.NoError(err)
	s.True(changed)
	s.NotEqual(testshard.Index(first, got.Salt, 2), testshard.Index(second, got.Salt, 2))
	s.Equal(lane.Packages, got.Packages)
}

func (s *balanceSuite) TestUpdateSaltBalancesLaneAcrossPackages() {
	const one, two = "example.com/one", "example.com/two"
	const first, second = "TestOne", "TestTwo"
	salt := "old"
	for testshard.Index(first, salt, 2) != testshard.Index(second, salt, 2) {
		salt += "x"
	}
	lane := testshard.Lane{Shards: 2, Salt: salt, Packages: []string{one, two}}
	samples := map[testUnit][]float64{{one, first}: {10}, {two, second}: {11}}

	got, changed, err := updateSalt("integration", lane, samples, 100, 0.1)
	s.NoError(err)
	s.True(changed)
	s.NotEqual(testshard.Index(first, got.Salt, 2), testshard.Index(second, got.Salt, 2))
}

func (s *balanceSuite) TestUpdateSaltRequiresDurationsForEveryPackage() {
	lane := testshard.Lane{Shards: 2, Salt: "old", Packages: []string{"example.com/one", "example.com/two"}}
	_, _, err := updateSalt("functional", lane, map[testUnit][]float64{{"example.com/one", "TestOne"}: {1}}, 10, 0.1)
	s.ErrorContains(err, `no test durations for package "example.com/two"`)
}
