package lanes_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type planSuite struct {
	parallelsuite.Suite[*planSuite]
}

func TestPlan(t *testing.T) {
	parallelsuite.Run(t, &planSuite{})
}

func (s *planSuite) TestSchedulesWholePackagesAndTestsTogether() {
	const one, two = "example.com/one", "example.com/two"
	timings := lanes.Timings{
		one: {Tests: map[string]int64{"A": 9, "B": 7, "C": 6, "D": 5, "E": 5}},
		two: {MS: 4},
	}
	plan := lanes.NewPlan(2, lanes.SplitAuto, timings)

	// Heaviest first, each onto the least loaded shard: A→0, B→1, C→1 (loads 9, 13), D→0 (14, 13),
	// E→1 (14, 18), package two→0 (18, 18).
	s.Equal(map[string]int{"A": 0, "B": 1, "C": 1, "D": 0, "E": 1}, testOwners(plan, one, timings.Tests(one)))
	s.Equal(0, plan.Shard(two, "AnyTest"))
	s.Equal([]int64{18, 18}, plan.Loads(timings))
}

func (s *planSuite) TestDeterministicTies() {
	const one, two = "example.com/one", "example.com/two"
	timings := lanes.Timings{
		two: {MS: 10},
		one: {Tests: map[string]int64{"C": 10, "A": 10, "B": 10}},
	}
	for range 20 {
		plan := lanes.NewPlan(3, lanes.SplitAuto, timings)
		s.Equal(map[string]int{"A": 0, "B": 1, "C": 2}, testOwners(plan, one, timings.Tests(one)))
		s.Equal(0, plan.Shard(two, "AnyTest"))
	}
}

func (s *planSuite) TestOwnership() {
	const whole, split, unknown = "example.com/whole", "example.com/split", "example.com/unknown"
	const timed, untimed = "TestTimed", "TestUntimed"
	const shards = 3
	timings := lanes.Timings{whole: {MS: 20}, split: {Tests: map[string]int64{timed: 10}}}
	for _, tc := range []struct {
		name, pkg, test string
		mode            lanes.SplitMode
		split           bool
		owner           int
	}{
		{"auto whole", whole, untimed, lanes.SplitAuto, false, 0},
		{"auto timed test", split, timed, lanes.SplitAuto, true, 1},
		{"auto untimed test", split, untimed, lanes.SplitAuto, true, lanes.Index(untimed, shards)},
		{"auto unknown package", unknown, timed, lanes.SplitAuto, false, lanes.Index(unknown, shards)},
		{"all with package timing", whole, timed, lanes.SplitAll, true, lanes.Index(timed, shards)},
		{"all unknown package", unknown, untimed, lanes.SplitAll, true, lanes.Index(untimed, shards)},
		{"all timed test", split, timed, lanes.SplitAll, true, 0},
		{"none with test timings", split, untimed, lanes.SplitNone, false, 1},
		{"none with unknown package", unknown, untimed, lanes.SplitNone, false, lanes.Index(unknown, shards)},
	} {
		s.Run(tc.name, func(s *planSuite) {
			plan := lanes.NewPlan(shards, tc.mode, timings)
			s.Equal(tc.split, plan.Split(tc.pkg))
			s.Equal(tc.owner, plan.Shard(tc.pkg, tc.test))
			for i := range shards {
				s.Equal(i == tc.owner, plan.Owns(i, tc.pkg, tc.test))
				s.Equal(tc.split || i == tc.owner, plan.RunsPackage(i, tc.pkg))
			}
		})
	}
}

func (s *planSuite) TestEveryTestHasExactlyOneOwner() {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		for _, mode := range []lanes.SplitMode{"", lanes.SplitAuto, lanes.SplitAll, lanes.SplitNone} {
			plan := lanes.NewPlan(shards, mode, timings)
			for i := range 5 {
				pkg := fmt.Sprintf("example.com/p%d", i)
				names := append(slices.Collect(maps.Keys(timings.Tests(pkg))), "TestUntimed", "TestUntimed/Subtest")
				for _, name := range names {
					s.requireSingleOwner(plan, shards, pkg, name)
				}
			}
		}
	}
}

func (s *planSuite) requireSingleOwner(plan *lanes.Plan, shards int, pkg, name string) {
	var owners []int
	for shard := range shards {
		if plan.Owns(shard, pkg, name) {
			owners = append(owners, shard)
		}
	}
	s.Len(owners, 1, "%s %s", pkg, name)
	s.True(plan.RunsPackage(owners[0], pkg))
}

func (s *planSuite) TestLoadsPlaceUnknownUnitsAndSpreadWholeObservations() {
	const whole, unknown = "example.com/whole", "example.com/unknown"
	const shards = 3
	observed := lanes.Timings{
		whole:   {MS: 10},
		unknown: {Tests: map[string]int64{"TestOne": 6}},
	}
	auto := make([]int64, shards)
	auto[lanes.Index(whole, shards)] += 10
	auto[lanes.Index(unknown, shards)] += 6
	s.Equal(auto, lanes.NewPlan(shards, lanes.SplitAuto, nil).Loads(observed))

	all := []int64{4, 3, 3}
	all[lanes.Index("TestOne", shards)] += 6
	s.Equal(all, lanes.NewPlan(shards, lanes.SplitAll, nil).Loads(observed))
}

func (s *planSuite) TestSplittingTheHeaviestPackageReducesTheBusiestShard() {
	const heavy = "example.com/heavy"
	whole := lanes.Timings{heavy: {MS: 730}, "example.com/next": {MS: 637}}
	for i := range 40 {
		whole[fmt.Sprintf("example.com/small%d", i)] = lanes.PackageTiming{MS: 20}
	}
	split := maps.Clone(whole)
	tests := make(map[string]int64, 10)
	for i := range 10 {
		tests[fmt.Sprintf("Test%d", i)] = 73
	}
	split[heavy] = lanes.PackageTiming{Tests: tests}
	wholeLoads := lanes.NewPlan(4, lanes.SplitAuto, whole).Loads(whole)
	splitLoads := lanes.NewPlan(4, lanes.SplitAuto, split).Loads(split)
	s.Less(slices.Max(splitLoads), slices.Max(wholeLoads))
}

// The busiest shard of any list schedule is at most the mean load plus the heaviest unit.
func (s *planSuite) TestBusiestShardStaysWithinTheListSchedulingBound() {
	r := rand.New(rand.NewPCG(5, 6))
	for range 200 {
		timings, shards := randomTimings(r), 1+r.IntN(20)
		var sum, heaviest int64
		for _, timing := range timings {
			sum += timing.MS
			heaviest = max(heaviest, timing.MS)
			for _, weight := range timing.Tests {
				sum += weight
				heaviest = max(heaviest, weight)
			}
		}
		loads := lanes.NewPlan(shards, lanes.SplitAuto, timings).Loads(timings)
		s.Len(loads, shards)
		// busiest <= sum/shards + heaviest, multiplied through by shards to stay in integers.
		s.LessOrEqual(slices.Max(loads)*int64(shards), sum+heaviest*int64(shards))
	}
}

// randomTimings returns up to 60 test units and a whole package with weights in [1, 1e6].
func randomTimings(r *rand.Rand) lanes.Timings {
	timings := lanes.Timings{"example.com/p3": {MS: 1 + r.Int64N(1_000_000)}}
	for range r.IntN(61) {
		pkg := fmt.Sprintf("example.com/p%d", r.IntN(3))
		if !timings.IsSplit(pkg) {
			timings[pkg] = lanes.PackageTiming{Tests: make(map[string]int64)}
		}
		timings.Tests(pkg)[fmt.Sprintf("Test%d/Test%d", r.IntN(1000), r.IntN(1000))] = 1 + r.Int64N(1_000_000)
	}
	return timings
}

// testOwners returns the shard of every timed test in a package.
func testOwners(plan *lanes.Plan, pkg string, tests map[string]int64) map[string]int {
	owners := make(map[string]int, len(tests))
	for name := range tests {
		owners[name] = plan.Shard(pkg, name)
	}
	return owners
}
