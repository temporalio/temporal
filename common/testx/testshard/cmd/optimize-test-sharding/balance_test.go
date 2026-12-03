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

func (s *balanceSuite) TestUpdateTimingsUsesMedianMilliseconds() {
	const pkg = "example.com/one"
	lane := testshard.Lane{Shards: 2, Packages: []string{pkg}}
	samples := map[testUnit][]float64{
		{pkg, "TestOne"}:     {1, 1000, 2},
		{pkg, "TestTwo"}:     {2, 4},
		{"other", "TestOne"}: {10},
	}

	got, changed, err := updateTimings("functional", lane, nil, samples, 0.1)
	s.NoError(err)
	s.True(changed)
	s.Equal(testshard.Timings{pkg: {"TestOne": 2000, "TestTwo": 3000}}, got)
}

func (s *balanceSuite) TestUpdateTimingsBalancesTheLaneAcrossPackages() {
	const one, two = "example.com/one", "example.com/two"
	lane := testshard.Lane{Shards: 2, Packages: []string{one, two}}
	samples := map[testUnit][]float64{{one, "TestOne"}: {10}, {two, "TestTwo"}: {11}}

	got, changed, err := updateTimings("integration", lane, nil, samples, 0.1)
	s.NoError(err)
	s.True(changed)
	assigner := testshard.NewAssigner(lane.Shards, got)
	s.NotEqual(assigner.Shard(one, "TestOne"), assigner.Shard(two, "TestTwo"))
}

func (s *balanceSuite) TestUpdateTimingsKeepsTimingsThatStillBalance() {
	const pkg = "example.com/one"
	lane := testshard.Lane{Shards: 2, Packages: []string{pkg}}
	current := testshard.Timings{pkg: {"TestOne": 10000, "TestTwo": 10000}}
	samples := map[testUnit][]float64{{pkg, "TestOne"}: {10.1}, {pkg, "TestTwo"}: {9.9}}

	got, changed, err := updateTimings("functional", lane, current, samples, 0.05)
	s.NoError(err)
	s.False(changed)
	s.Equal(current, got)
}

func (s *balanceSuite) TestUpdateTimingsReplacesTimingsThatNoLongerBalance() {
	const pkg = "example.com/one"
	lane := testshard.Lane{Shards: 2, Packages: []string{pkg}}
	// The old table put the two heaviest tests of today on the same shard.
	current := testshard.Timings{pkg: {"TestOne": 1000, "TestTwo": 1000, "TestThree": 1000, "TestFour": 1000}}
	samples := map[testUnit][]float64{
		{pkg, "TestOne"}: {1}, {pkg, "TestTwo"}: {1}, {pkg, "TestThree"}: {50}, {pkg, "TestFour"}: {50},
	}
	assigner := testshard.NewAssigner(lane.Shards, current)
	s.Equal(assigner.Shard(pkg, "TestThree"), assigner.Shard(pkg, "TestFour"), "the fixture needs the heavy tests on one shard")

	got, changed, err := updateTimings("functional", lane, current, samples, 0.05)
	s.NoError(err)
	s.True(changed)
	updated := testshard.NewAssigner(lane.Shards, got)
	s.NotEqual(updated.Shard(pkg, "TestThree"), updated.Shard(pkg, "TestFour"))
}

func (s *balanceSuite) TestUpdateTimingsRequiresDurationsForEveryPackage() {
	lane := testshard.Lane{Shards: 2, Packages: []string{"example.com/one", "example.com/two"}}
	_, _, err := updateTimings("functional", lane, nil, map[testUnit][]float64{{"example.com/one", "TestOne"}: {1}}, 0.1)
	s.ErrorContains(err, `no test durations for package "example.com/two"`)
}

func (s *balanceSuite) TestUpdateTimingsDropsUnitsNestedInAnotherUnit() {
	const pkg = "example.com/one"
	lane := testshard.Lane{Shards: 2, Packages: []string{pkg}}
	samples := map[testUnit][]float64{
		{pkg, "TestSuite/TestMethod"}:       {10},
		{pkg, "TestSuite/TestMethod/inner"}: {4},
		{pkg, "TestSuite/TestOther"}:        {3},
	}

	got, _, err := updateTimings("functional", lane, nil, samples, 0.1)
	s.NoError(err)
	s.Equal(testshard.Timings{pkg: {"TestSuite/TestMethod": 10000, "TestSuite/TestOther": 3000}}, got)
}

func (s *balanceSuite) TestOptimizeLaneLeavesALaneWithOneShardAlone() {
	current := testshard.Timings{"example.com/one": {"TestOne": 1}}
	got, changed, err := optimizeLane(s.T().Context(), "", nil, "functional", testshard.Lane{Shards: 1, Packages: []string{"example.com/one"}}, current, laneOptions{})
	s.NoError(err)
	s.False(changed)
	s.Equal(current, got)
}
