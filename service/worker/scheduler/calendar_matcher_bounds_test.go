package scheduler

import (
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestMatchersEquivalentForValidRanges(t *testing.T) {
	cases := []struct {
		name     string
		ranges   []*schedulepb.Range
		lo, hi   int
		isYearly bool
	}{
		{name: "single", ranges: []*schedulepb.Range{{Start: 5}}, lo: 0, hi: 59},
		{name: "span", ranges: []*schedulepb.Range{{Start: 3, End: 17}}, lo: 0, hi: 59},
		{name: "step", ranges: []*schedulepb.Range{{Start: 1, End: 59, Step: 7}}, lo: 0, hi: 59},
		{name: "end before start", ranges: []*schedulepb.Range{{Start: 9, End: 2}}, lo: 0, hi: 59},
		{name: "multi", ranges: []*schedulepb.Range{{Start: 0, End: 4}, {Start: 30, End: 59, Step: 15}}, lo: 0, hi: 59},
		{name: "year single", ranges: []*schedulepb.Range{{Start: 2024}}, lo: 1990, hi: 2110, isYearly: true},
		{name: "year step", ranges: []*schedulepb.Range{{Start: 2001, End: 2100, Step: 4}}, lo: 1990, hi: 2110, isYearly: true},
		{name: "year multi", ranges: []*schedulepb.Range{{Start: 2000, End: 2003}, {Start: 2050, End: 2060, Step: 5}}, lo: 1990, hi: 2110, isYearly: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, m := prePRMakeBitMatcher(tc.ranges), makeBitMatcher(tc.ranges)
			if tc.isYearly {
				want, m = prePRMakeYearMatcher(tc.ranges), makeYearMatcher(tc.ranges)
			}
			for v := tc.lo; v <= tc.hi; v++ {
				require.Equal(t, want(v), m(v), "value %d", v)
			}
		})
	}
}

func TestMatchersBoundedForInvalidRanges(t *testing.T) {
	type matcherKind int
	const (
		both matcherKind = iota
		bitOnly
		yearOnly
	)
	// Negative starts diverge: the bit matcher clamps them to 0 (pre-PR it panicked), the
	// year matcher keeps the step sequence (pre-PR behavior, which must be preserved).
	cases := []struct {
		name  string
		only  matcherKind
		r     *schedulepb.Range
		match []int
		miss  []int
	}{
		{name: "negative start", r: &schedulepb.Range{Start: -1}, match: []int{0}, miss: []int{1, 59}},
		{name: "negative start into range", only: bitOnly, r: &schedulepb.Range{Start: -10, End: 5, Step: 3}, match: []int{0, 3}, miss: []int{1, 2, 4, 5}},
		{name: "negative start into range", only: yearOnly, r: &schedulepb.Range{Start: -10, End: 5, Step: 3}, match: []int{2, 5}, miss: []int{0, 1, 3, 4}},
		{name: "negative step", r: &schedulepb.Range{Start: 0, End: 10, Step: -1}, match: []int{0, 5, 10}, miss: []int{11}},
		{name: "huge end", r: &schedulepb.Range{Start: 0, End: math.MaxInt32}, match: []int{0, 59}},
		{name: "huge start", r: &schedulepb.Range{Start: math.MaxInt32}, miss: []int{0, 59}},
		{name: "full int32", only: bitOnly, r: &schedulepb.Range{Start: math.MinInt32, End: math.MaxInt32, Step: math.MaxInt32}, match: []int{0}, miss: []int{1, 2, 59}},
		{name: "full int32", only: yearOnly, r: &schedulepb.Range{Start: math.MinInt32, End: math.MaxInt32, Step: math.MaxInt32}, miss: []int{0, 1, 2, 59}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ranges := []*schedulepb.Range{tc.r}
			var matchers []func([]*schedulepb.Range) func(int) bool
			if tc.only != yearOnly {
				matchers = append(matchers, makeBitMatcher)
			}
			if tc.only != bitOnly {
				matchers = append(matchers, makeYearMatcher)
			}
			for _, mk := range matchers {
				var m func(int) bool
				alloc := allocDuring(func() { m = mk(ranges) })
				require.Less(t, alloc, uint64(64<<10))
				for _, v := range tc.match {
					require.True(t, m(v), "value %d", v)
				}
				for _, v := range tc.miss {
					require.False(t, m(v), "value %d", v)
				}
			}
		})
	}
}

func TestExcludeCalendarInvalidRangesCompile(t *testing.T) {
	sb := NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(1_209_600))
	cases := []struct {
		name string
		cal  *schedulepb.StructuredCalendarSpec
	}{
		{name: "year full int32", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: math.MinInt32, End: math.MaxInt32}}}},
		{name: "year negative step", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: 2000, End: 2001, Step: -1}}}},
		{name: "second negative", cal: &schedulepb.StructuredCalendarSpec{Second: []*schedulepb.Range{{Start: -1}}}},
		{name: "second negative step", cal: &schedulepb.StructuredCalendarSpec{Second: []*schedulepb.Range{{End: 10, Step: -1}}}},
		{name: "minute huge range", cal: &schedulepb.StructuredCalendarSpec{Minute: []*schedulepb.Range{{End: math.MaxInt32}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := &schedulepb.ScheduleSpec{
				Interval:                  []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{tc.cal},
			}
			var err error
			alloc := allocDuring(func() { _, err = sb.NewCompiledSpec(spec) })
			require.NoError(t, err)
			require.Less(t, alloc, uint64(1<<20))
		})
	}
}

func TestExcludeYearStillApplies(t *testing.T) {
	sb := NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(1_209_600))
	cs, err := sb.NewCompiledSpec(&schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(24 * time.Hour)}},
		ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{{
			Second:     []*schedulepb.Range{{Start: 0}},
			Minute:     []*schedulepb.Range{{Start: 0}},
			Hour:       []*schedulepb.Range{{Start: 0}},
			DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31}},
			Month:      []*schedulepb.Range{{Start: 1, End: 12}},
			DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
			Year:       []*schedulepb.Range{{Start: 2030, End: math.MaxInt32}},
		}},
	})
	require.NoError(t, err)
	require.False(t, cs.excluded(time.Date(2029, 6, 1, 0, 0, 0, 0, time.UTC)))
	require.True(t, cs.excluded(time.Date(2030, 6, 1, 0, 0, 0, 0, time.UTC)))
	require.True(t, cs.excluded(time.Date(2099, 6, 1, 0, 0, 0, 0, time.UTC)))
}

// Pre-PR stored years as int16, so out-of-range years wrapped onto real ones. Accepted
// divergence: such ranges are meaningless, and V1 computes next times in a SideEffect.
func TestYearMatcherDropsInt16Wraparound(t *testing.T) {
	ranges := []*schedulepb.Range{{Start: math.MaxUint16 + 1 + 2030}}
	require.True(t, prePRMakeYearMatcher(ranges)(2030))
	require.False(t, makeYearMatcher(ranges)(2030))
}

func allocDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}
