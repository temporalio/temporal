package scheduler

import (
	schedulepb "go.temporal.io/api/schedule/v1"
)

// Verbatim copies of the matchers before invalid-range handling (main@2092bafc7b), renamed
// with a prePR prefix. Reference for equivalence tests. Do not modify.

func prePRMakeBitMatcher(ranges []*schedulepb.Range) func(int) bool {
	var bits uint64
	add := func(i int) { bits |= 1 << i }
	prePRIterateRanges(ranges, add)
	return func(v int) bool { return (1<<v)&bits != 0 }
}

func prePRMakeYearMatcher(ranges []*schedulepb.Range) func(int) bool {
	if len(ranges) == 0 {
		// special case for year: all is represented as empty range list
		return func(int) bool { return true }
	}

	var values []int16
	add := func(i int) { values = append(values, int16(i)) }
	prePRIterateRanges(ranges, add)
	return func(v int) bool {
		for _, value := range values {
			if int(value) == v {
				return true
			}
		}
		return false
	}
}

func prePRIterateRanges(ranges []*schedulepb.Range, f func(i int)) {
	for _, r := range ranges {
		start, end, step := int(r.GetStart()), int(r.GetEnd()), int(r.GetStep())
		if step == 0 {
			step = 1
		}
		if end < start {
			end = start
		}
		for ; start <= end; start += step {
			f(start)
		}
	}
}
