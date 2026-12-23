package main

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type balanceSuite struct {
	parallelsuite.Suite[*balanceSuite]
}

func TestBalance(t *testing.T) {
	parallelsuite.Run(t, &balanceSuite{})
}

func (s *balanceSuite) TestUpdateTimingsUsesMedianMilliseconds() {
	const pkg = "example.com/one"
	lane := lanes.Lane{Packages: []string{pkg}}
	samples := map[testUnit][]float64{
		{pkg, "TestOne"}:     {1, 1000, 2},
		{pkg, "TestTwo"}:     {2, 4},
		{"other", "TestOne"}: {10},
	}

	got, changed, err := updateTimings("functional", lane, 2, nil, samples, 0.1)
	s.NoError(err)
	s.True(changed)
	s.Equal(lanes.Timings{pkg: {Tests: map[string]int64{"TestOne": 2000, "TestTwo": 3000}}}, got)
}

func (s *balanceSuite) TestUpdateTimingsBalancesTheLaneAcrossPackages() {
	const one, two = "example.com/one", "example.com/two"
	lane := lanes.Lane{Packages: []string{one, two}}
	samples := map[testUnit][]float64{{one, "TestOne"}: {10}, {two, "TestTwo"}: {11}}

	got, changed, err := updateTimings("integration", lane, 2, nil, samples, 0.1)
	s.NoError(err)
	s.True(changed)
	plan := lanes.NewPlan(2, lanes.SplitAuto, got)
	s.NotEqual(plan.Shard(one, "TestOne"), plan.Shard(two, "TestTwo"))
}

func (s *balanceSuite) TestUpdateTimingsKeepsTimingsThatStillBalance() {
	const pkg = "example.com/one"
	lane := lanes.Lane{Packages: []string{pkg}}
	current := lanes.Timings{pkg: {Tests: map[string]int64{"TestOne": 10000, "TestTwo": 10000}}}
	samples := map[testUnit][]float64{{pkg, "TestOne"}: {10.1}, {pkg, "TestTwo"}: {9.9}}

	got, changed, err := updateTimings("functional", lane, 2, current, samples, 0.05)
	s.NoError(err)
	s.False(changed)
	s.Equal(current, got)
}

func (s *balanceSuite) TestUpdateTimingsReplacesTimingsThatNoLongerBalance() {
	const pkg = "example.com/one"
	lane := lanes.Lane{Packages: []string{pkg}}
	// The old table put the two heaviest tests of today on the same shard.
	current := lanes.Timings{pkg: {Tests: map[string]int64{"TestOne": 1000, "TestTwo": 1000, "TestThree": 1000, "TestFour": 1000}}}
	samples := map[testUnit][]float64{
		{pkg, "TestOne"}: {1}, {pkg, "TestTwo"}: {1}, {pkg, "TestThree"}: {50}, {pkg, "TestFour"}: {50},
	}
	plan := lanes.NewPlan(2, lanes.SplitAuto, current)
	s.Equal(plan.Shard(pkg, "TestThree"), plan.Shard(pkg, "TestFour"), "the fixture needs the heavy tests on one shard")

	got, changed, err := updateTimings("functional", lane, 2, current, samples, 0.05)
	s.NoError(err)
	s.True(changed)
	updated := lanes.NewPlan(2, lanes.SplitAuto, got)
	s.NotEqual(updated.Shard(pkg, "TestThree"), updated.Shard(pkg, "TestFour"))
}

func (s *balanceSuite) TestUpdateTimingsRequiresDurationsForEveryPackage() {
	lane := lanes.Lane{Packages: []string{"example.com/one", "example.com/two"}}
	current := lanes.Timings{"example.com/one": {Tests: map[string]int64{"TestOne": 1000}}}
	got, changed, err := updateTimings("functional", lane, 2, current, map[testUnit][]float64{{"example.com/one", "TestOne"}: {1}}, 0.1)
	s.ErrorContains(err, `no test durations for package "example.com/two"`)
	s.Nil(got)
	s.False(changed)
}

func (s *balanceSuite) TestUpdateTimingsDropsUnitsNestedInAnotherUnit() {
	const pkg = "example.com/one"
	lane := lanes.Lane{Packages: []string{pkg}}
	samples := map[testUnit][]float64{
		{pkg, "TestSuite/TestMethod"}:       {10},
		{pkg, "TestSuite/TestMethod/inner"}: {4},
		{pkg, "TestSuite/TestOther"}:        {3},
	}

	got, _, err := updateTimings("functional", lane, 2, nil, samples, 0.1)
	s.NoError(err)
	s.Equal(lanes.Timings{pkg: {Tests: map[string]int64{"TestSuite/TestMethod": 10000, "TestSuite/TestOther": 3000}}}, got)
}

func (s *balanceSuite) TestBalanceRatioIsTheBusiestShardOverTheMean() {
	const pkg = "example.com/one"
	timings := lanes.Timings{pkg: {Tests: map[string]int64{"A": 10, "B": 10, "C": 10}}}
	// With two shards, A→0, B→1, C→0. A variant where C is cheap and A is dear loads shard 0 more.
	units := map[testUnit]float64{{pkg, "A"}: 6, {pkg, "B"}: 1, {pkg, "C"}: 1}

	ratio, ok := balanceRatio(2, lanes.SplitAuto, timings, units)
	s.True(ok)
	s.InDelta(7.0*2/8.0, ratio, 1e-9)

	even := map[testUnit]float64{{pkg, "A"}: 2, {pkg, "B"}: 2, {pkg, "C"}: 2}
	ratio, ok = balanceRatio(3, lanes.SplitAuto, timings, even)
	s.True(ok)
	s.InDelta(1.0, ratio, 1e-9)

	_, ok = balanceRatio(2, lanes.SplitAuto, nil, units)
	s.False(ok, "there is nothing to judge without timings")
}
