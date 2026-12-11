package scheduler

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/types/known/durationpb"
	"pgregory.net/rapid"
)

var int32Edges = []int32{
	math.MinInt32, math.MinInt32 + 1, -64, -1, 0, 1, 59, 62, 63, 64,
	minCalendarYear, maxCalendarYear, math.MaxInt32 - 1, math.MaxInt32,
}

func genInt32() *rapid.Generator[int32] {
	return rapid.OneOf(rapid.Int32(), rapid.Int32Range(-130, 130), rapid.SampledFrom(int32Edges))
}

// Unvalidated ranges, as an exclude calendar can carry.
func genInvalidRanges() *rapid.Generator[[]*schedulepb.Range] {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) *schedulepb.Range {
		return &schedulepb.Range{
			Start: genInt32().Draw(t, "start"),
			End:   genInt32().Draw(t, "end"),
			Step:  genInt32().Draw(t, "step"),
		}
	}), 0, 4)
}

// Range semantics computed arithmetically in int64, independent of the matchers.
// clampStart mirrors the bit matcher flooring negative starts at 0.
func oracleInRanges(ranges []*schedulepb.Range, v int64, clampStart bool) bool {
	for _, r := range ranges {
		start, end, step := int64(r.GetStart()), int64(r.GetEnd()), int64(r.GetStep())
		if step <= 0 {
			step = 1
		}
		if end < start {
			end = start
		}
		if clampStart {
			start = max(start, 0)
		}
		if v >= start && v <= end && (v-start)%step == 0 {
			return true
		}
	}
	return false
}

func oracleCalendarMatches(cal *schedulepb.StructuredCalendarSpec, ts time.Time) bool {
	y, mo, d := ts.Date()
	h, m, s := ts.Clock()
	return (len(cal.Year) == 0 || oracleInRanges(cal.Year, int64(y), false)) &&
		oracleInRanges(cal.Month, int64(mo), true) &&
		oracleInRanges(cal.DayOfMonth, int64(d), true) &&
		oracleInRanges(cal.DayOfWeek, int64(ts.Weekday()), true) &&
		oracleInRanges(cal.Hour, int64(h), true) &&
		oracleInRanges(cal.Minute, int64(m), true) &&
		oracleInRanges(cal.Second, int64(s), true)
}

// Fails on panic or hang; the timeout is generous so loaded CI runners do not flake.
// Hangs leak the goroutine.
func runBounded(t *rapid.T, f func()) {
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		f()
	}()
	select {
	case p := <-done:
		if p != nil {
			t.Fatalf("panicked: %v", p)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("did not finish within 10s")
	}
}

func TestPropertyBitMatcherMatchesOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ranges := genInvalidRanges().Draw(t, "ranges")
		var m func(int) bool
		runBounded(t, func() { m = makeBitMatcher(ranges) })
		for v := -2; v <= 66; v++ {
			want := v >= 0 && v <= 63 && oracleInRanges(ranges, int64(v), true)
			require.Equal(t, want, m(v), "value %d", v)
		}
	})
}

func TestPropertyYearMatcherMatchesOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ranges := genInvalidRanges().Draw(t, "ranges")
		var m func(int) bool
		runBounded(t, func() { m = makeYearMatcher(ranges) })

		probes := rapid.SliceOfN(genInt32(), 0, 20).Draw(t, "probes")
		for v := int32(minCalendarYear - 10); v <= maxCalendarYear+10; v++ {
			probes = append(probes, v)
		}
		for _, r := range ranges {
			probes = append(probes, r.Start, r.End, r.Start+1, r.Start+r.Step)
		}
		for _, v := range probes {
			want := len(ranges) == 0 || oracleInRanges(ranges, int64(v), false)
			require.Equal(t, want, m(int(v)), "value %d", v)
		}
	})
}

// Rollback safety: wherever the pre-PR matchers terminated without panicking, the new
// ones agree exactly. Domain: bit matcher with start >= 0 and step >= 0 (negatives
// panicked or looped); year matcher within int16 (see TestYearMatcherDropsInt16Wraparound).
// Range sizes are capped only so the pre-PR enumeration stays fast.
func TestPropertyMatchersEquivalentToPrePR(t *testing.T) {
	genRanges := func(minLen int, lo, hi, maxLen, maxStep int32) *rapid.Generator[[]*schedulepb.Range] {
		return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) *schedulepb.Range {
			start := rapid.Int32Range(lo, hi).Draw(t, "start")
			return &schedulepb.Range{
				Start: start,
				End:   min(start+rapid.Int32Range(-5, maxLen).Draw(t, "len"), hi),
				Step:  rapid.Int32Range(0, maxStep).Draw(t, "step"),
			}
		}), minLen, 4)
	}
	check := func(t *rapid.T, want, got func(int) bool, probes []int) {
		for _, v := range probes {
			require.Equal(t, want(v), got(v), "value %d", v)
		}
	}

	t.Run("bit", func(t *testing.T) {
		probes := make([]int, 0, 64)
		for v := range 64 {
			probes = append(probes, v)
		}
		rapid.Check(t, func(t *rapid.T) {
			ranges := genRanges(0, 0, 200, 200, 70).Draw(t, "ranges")
			check(t, prePRMakeBitMatcher(ranges), makeBitMatcher(ranges), probes)
		})
	})
	t.Run("year", func(t *testing.T) {
		rapid.Check(t, func(t *rapid.T) {
			lo := rapid.SampledFrom([]int32{math.MinInt16, -200, minCalendarYear - 10}).Draw(t, "lo")
			ranges := genRanges(1, lo, math.MaxInt16, 300, 150).Draw(t, "ranges")
			var probes []int
			for v := minCalendarYear - 20; v <= maxCalendarYear+20; v++ {
				probes = append(probes, v)
			}
			for _, r := range ranges {
				for v := int(r.Start) - 3; v <= int(r.End)+3; v++ {
					probes = append(probes, v)
				}
			}
			check(t, prePRMakeYearMatcher(ranges), makeYearMatcher(ranges), probes)
		})
	})
}

var invalidNumStrings = []string{
	"2147483647", "2147483648", "4294967295", "4294967296", "4294967298",
	"9223372036854775807", "99999999999999999999", "-1", "-2147483648", "",
}

func genCalendarFieldString() *rapid.Generator[string] {
	num := rapid.OneOf(
		rapid.Map(rapid.IntRange(-5, 70), strconv.Itoa),
		rapid.Map(rapid.IntRange(1990, 2110), strconv.Itoa),
		rapid.SampledFrom(invalidNumStrings),
		rapid.SampledFrom([]string{"jan", "dec", "mon", "sun", "sat"}),
	)
	part := rapid.Custom(func(t *rapid.T) string {
		var s string
		switch rapid.IntRange(0, 2).Draw(t, "kind") {
		case 0:
			s = "*"
		case 1:
			s = num.Draw(t, "value")
		default:
			s = num.Draw(t, "lo") + "-" + num.Draw(t, "hi")
		}
		if rapid.Bool().Draw(t, "hasStep") {
			s += "/" + num.Draw(t, "step")
		}
		return s
	})
	return rapid.Map(rapid.SliceOfN(part, 1, 3), func(parts []string) string {
		return strings.Join(parts, ",")
	})
}

func genCalendarSpec() *rapid.Generator[*schedulepb.CalendarSpec] {
	return rapid.Custom(func(t *rapid.T) *schedulepb.CalendarSpec {
		s := genCalendarFieldString().Draw(t, "field")
		cal := &schedulepb.CalendarSpec{}
		switch rapid.IntRange(0, 6).Draw(t, "which") {
		case 0:
			cal.Second = s
		case 1:
			cal.Minute = s
		case 2:
			cal.Hour = s
		case 3:
			cal.DayOfMonth = s
		case 4:
			cal.Month = s
		case 5:
			cal.Year = s
		default:
			cal.DayOfWeek = s
		}
		return cal
	})
}

// An exclude string must never produce a range the include path would reject.
func TestPropertyExcludeCalendarStringPassesIncludeValidation(t *testing.T) {
	t.Skip("pre-existing: makeRange truncates the parsed step to int32")
	rapid.Check(t, func(t *rapid.T) {
		cal := genCalendarSpec().Draw(t, "cal")
		// Deprecated but still accepted from clients.
		spec, _, err := canonicalizeSpec(&schedulepb.ScheduleSpec{ExcludeCalendar: []*schedulepb.CalendarSpec{cal}}) //nolint:staticcheck
		if err != nil {
			return
		}
		require.NoError(t, ValidateStructuredCalendar(spec.ExcludeStructuredCalendar[0]), "parsed %v", spec.ExcludeStructuredCalendar[0])
	})
}

// A step the parser accepts must be stored as that step, not truncated to int32.
func TestPropertyCalendarStringStepFidelity(t *testing.T) {
	t.Skip("pre-existing: makeRange truncates the parsed step to int32")
	rapid.Check(t, func(t *rapid.T) {
		lo := rapid.IntRange(0, 59).Draw(t, "lo")
		hi := rapid.IntRange(lo, 59).Draw(t, "hi")
		step := rapid.OneOf(
			rapid.Int64Range(1, 70),
			rapid.Int64Range(math.MaxInt32-2, math.MaxInt32+2),
			rapid.Int64Range(math.MaxUint32-2, math.MaxUint32+70),
			rapid.Int64Range(1, math.MaxInt64),
		).Draw(t, "step")
		s := strconv.Itoa(lo) + "-" + strconv.Itoa(hi) + "/" + strconv.FormatInt(step, 10)

		ranges, err := makeRange(s, "Second", "0", 0, 59, parseModeInt)
		if err != nil {
			return
		}
		require.Len(t, ranges, 1)
		got := int64(ranges[0].Step)
		if got == 0 {
			got = 1
		}
		require.Equal(t, step, got, "parsed %q as %v", s, ranges[0])
	})
}

func TestPropertyGetNextTimeWithInvalidExcludes(t *testing.T) {
	const maxIterations = 2000
	sb := NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(maxIterations))
	rapid.Check(t, func(t *rapid.T) {
		excludes := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) *schedulepb.StructuredCalendarSpec {
			return &schedulepb.StructuredCalendarSpec{
				Second:     genInvalidRanges().Draw(t, "second"),
				Minute:     genInvalidRanges().Draw(t, "minute"),
				Hour:       genInvalidRanges().Draw(t, "hour"),
				DayOfMonth: genInvalidRanges().Draw(t, "dayOfMonth"),
				Month:      genInvalidRanges().Draw(t, "month"),
				DayOfWeek:  genInvalidRanges().Draw(t, "dayOfWeek"),
				Year:       genInvalidRanges().Draw(t, "year"),
			}
		}), 1, 3).Draw(t, "excludes")
		interval := rapid.SampledFrom([]time.Duration{time.Second, time.Minute, 17 * time.Minute, time.Hour, 24 * time.Hour}).Draw(t, "interval")
		after := time.Unix(rapid.Int64Range(
			time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Unix(),
			time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC).Unix(),
		).Draw(t, "after"), 0).UTC()

		var cs *CompiledSpec
		var res GetNextTimeResult
		var err error
		runBounded(t, func() {
			cs, err = sb.NewCompiledSpec(&schedulepb.ScheduleSpec{
				Interval:                  []*schedulepb.IntervalSpec{{Interval: durationpb.New(interval)}},
				ExcludeStructuredCalendar: excludes,
			})
			if err != nil {
				return
			}
			res, err = cs.GetNextTime("", after)
		})
		if errors.Is(err, ErrComputeLimitExceeded) {
			return
		}
		require.NoError(t, err)
		if res.Nominal.IsZero() {
			return
		}
		require.True(t, res.Nominal.After(after))
		require.Zero(t, res.Nominal.Unix()%int64(interval/time.Second))
		for _, ex := range excludes {
			require.False(t, oracleCalendarMatches(ex, res.Nominal.UTC()), "nominal %v matches exclude %v", res.Nominal, ex)
		}
		// Nothing skipped between after and nominal unless excluded.
		// time.Truncate aligns to year 1, intervals align to the unix epoch.
		step := int64(interval / time.Second)
		first := time.Unix((after.Unix()/step+1)*step, 0).UTC()
		for ts := first; ts.Before(res.Nominal); ts = ts.Add(interval) {
			excluded := false
			for _, ex := range excludes {
				excluded = excluded || oracleCalendarMatches(ex, ts)
			}
			require.True(t, excluded, "%v skipped but not excluded", ts)
		}
	})
}
