package scheduler

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func FuzzLegacy(f *testing.F) {
	for i := range 32 {
		f.Add(uint32(i*73913), int64(i*3331))
	}
	f.Fuzz(func(t *testing.T, x uint32, offset int64) {
		after := time.Unix(1700000000+offset%100000000, int64(x%1e9)).UTC()
		cron := fmt.Sprintf("%d * * * *", x%60)
		input := &schedulepb.ScheduleSpec{
			CronString: []string{cron, cron, fmt.Sprintf("*/%d * * * * * *", 1+x%55)},
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(time.Duration(1+x%120) * time.Second)},
			},
			ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
				{Second: fmt.Sprint(x % 10), Minute: "*", Hour: "*"},
			},
			TimezoneName: []string{
				"UTC", "Asia/Kathmandu", "America/Phoenix",
				"America/New_York", "Australia/Lord_Howe", "Europe/Berlin",
			}[x%6],
			StartTime: timestamppb.New(
				after.Truncate(time.Second).Add(time.Second),
			),
			EndTime: timestamppb.New(after.Add(8 * time.Minute)),
			Jitter:  durationpb.New(time.Duration(x%10000) * time.Millisecond),
		}
		if x%17 == 1 {
			input.CronString[0] = "bad"
		}
		warn := func() int { return 1 }
		limit := func() int { return 40 }
		a, e := NewSpecBuilder(warn, limit).compile(input, true)
		b, w := NewSpecBuilder(warn, limit).compile(input, false)
		if (e == nil) != (w == nil) || (e != nil && fmt.Sprint(e) != fmt.Sprint(w)) {
			t.Fatalf("errors %v / %v", e, w)
		}
		if e != nil {
			return
		}
		if !proto.Equal(a.CanonicalForm(), b.CanonicalForm()) {
			t.Fatal("canonical mismatch")
		}
		require.NotNil(t, a.optimized)
		for range 30 {
			got, err := a.GetNextTime("namespace-id", after)
			want, refErr := b.GetNextTime("namespace-id", after)
			if got != want || err != refErr {
				t.Fatalf("after %v got %+v %v want %+v %v", after, got, err, want, refErr)
			}
			if err != nil || got.Next.IsZero() {
				break
			}
			after = got.Next
		}
	})
}

// Exercise a canonical spec written by a frontend with the opposite config.
// A change of owner can occur after any action, including a jittered action.
func TestMixedCalculatorOwners(t *testing.T) {
	t.Parallel()
	after := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		input    *schedulepb.ScheduleSpec
		cursor   time.Time
		fallback bool
	}{
		{
			"fractional start",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@every 1s"},
				StartTime:  timestamppb.New(after.Add(500 * time.Millisecond)),
			},
			after.Add(-time.Minute), false,
		},
		{"before phase", &schedulepb.ScheduleSpec{CronString: []string{"@every 1h/30m"}}, time.Unix(0, 0), false},
		{"empty", &schedulepb.ScheduleSpec{}, after, false},
		{
			"calendar union",
			&schedulepb.ScheduleSpec{
				CronString: []string{"1 * * * *", "2 * * * *", "1 * * * *"},
				Jitter:     durationpb.New(90 * time.Second),
			},
			after, false,
		},
		{
			"old exclusion year",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@hourly"},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					{Year: []*schedulepb.Range{{Start: 67562}}},
				},
			},
			after, true,
		},
		{
			"gap",
			&schedulepb.ScheduleSpec{
				CronString:   []string{"15,30 2 * * *"},
				TimezoneName: "Australia/Lord_Howe",
			},
			time.Date(2026, 10, 3, 15, 0, 0, 0, time.UTC), false,
		},
		{
			"local union with jitter",
			&schedulepb.ScheduleSpec{
				CronString:   []string{"0,30 1 * * SUN", "15,45 1 * * SUN", "@every 2h"},
				TimezoneName: "America/New_York",
				Jitter:       durationpb.New(50 * time.Minute),
			},
			time.Date(2026, 11, 1, 4, 59, 59, 0, time.UTC), false,
		},
		{
			"fold",
			&schedulepb.ScheduleSpec{
				CronString:   []string{"30 1 * * *"},
				TimezoneName: "America/New_York",
			},
			time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC), false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fast := newSpecBuilderForTest(1, 40)
			b := fast.WithSearchBudget(func() int { return -1 })
			legacy, err := b.NewCompiledSpec(tc.input)
			require.NoError(t, err)
			require.Nil(t, legacy.optimized)
			candidate, err := fast.NewCompiledSpec(legacy.CanonicalForm())
			require.NoError(t, err)
			require.Equal(t, tc.fallback, candidate.optimized == nil)
			rollback, err := b.NewCompiledSpec(candidate.CanonicalForm())
			require.NoError(t, err)
			require.True(t, proto.Equal(legacy.CanonicalForm(), rollback.CanonicalForm()))
			cursor := tc.cursor
			for range 12 {
				want, err := legacy.GetNextTime("seed", cursor)
				require.NoError(t, err)
				for _, owner := range []*CompiledSpec{candidate, rollback} {
					got, err := owner.GetNextTime("seed", cursor)
					require.NoError(t, err)
					require.Equal(t, want, got)
				}
				if want.Next.IsZero() {
					break
				}
				cursor = want.Next
			}
		})
	}
}

func TestLegacyCalculatorBoundsStructuredExclusions(t *testing.T) {
	t.Parallel()
	start := time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)
	input := &schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{{
			Year:       []*schedulepb.Range{{Start: 2030, End: math.MaxInt32}},
			Month:      []*schedulepb.Range{{Start: 1, End: 12}},
			DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31}},
			DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
			Hour:       []*schedulepb.Range{{Start: 0, End: 23}},
			Minute:     []*schedulepb.Range{{Start: 0, End: 59}},
			Second:     []*schedulepb.Range{{Start: -1}},
		}},
	}
	next := start.Add(time.Second)
	for _, tc := range []struct {
		name      string
		optimized bool
	}{
		{name: "legacy"},
		{name: "optimized fallback", optimized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan, err := newSpecBuilderForTest(40, 80).compile(input, tc.optimized)
			require.NoError(t, err)
			require.Nil(t, plan.optimized)
			got, err := plan.GetNextTime("", start.Add(-time.Second))
			require.NoError(t, err)
			require.Equal(t, GetNextTimeResult{Nominal: next, Next: next}, got)
		})
	}
}

func TestOptimizedSpecComputeLimits(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	input := &schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Second: "*", Minute: "*", Hour: "*", DayOfMonth: "1"},
		},
	}
	for _, limit := range []int{86399, 86400} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			t.Parallel()
			b := newSpecBuilderForTest(1, limit).WithSearchBudget(func() int { return 1 })
			for _, enabled := range []bool{false, true} {
				plan, err := b.compile(input, enabled)
				require.NoError(t, err)
				got, err := plan.GetNextTime("", start)
				if limit == 86399 {
					require.ErrorIs(t, err, ErrComputeLimitExceeded)
					require.Equal(t, GetNextTimeResult{ComputeLimitWarning: true}, got)
				} else {
					require.NoError(t, err)
					next := start.Add(24 * time.Hour)
					require.Equal(
						t,
						GetNextTimeResult{Nominal: next, Next: next, ComputeLimitWarning: true},
						got,
					)
				}
			}
		})
	}
}

// The standalone oracle checks civil-time semantics. For rollout, compare
// those same queries to the server, even where its historical answer differs.
func TestServerTransitionCompatibility(t *testing.T) {
	t.Parallel()
	file, err := os.Open("../../../chasm/lib/scheduler/spec/testdata/transition_cases.txt.gz")
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	compressed, err := gzip.NewReader(file)
	require.NoError(t, err)
	defer func() { require.NoError(t, compressed.Close()) }()
	reader := bufio.NewReader(compressed)
	builder := newSpecBuilderForTest(1, 40)
	for count := 0; ; count++ {
		var name string
		var transition, after, civil int64
		var hour, minute int
		_, err := fmt.Fscan(reader, &name, &transition, &hour, &minute, &after, &civil)
		if err == io.EOF {
			require.Equal(t, 20674, count)
			return
		}
		require.NoError(t, err)
		input := &schedulepb.ScheduleSpec{
			TimezoneName: name,
			CronString:   []string{fmt.Sprintf("%d %d * * *", minute, hour)},
			Jitter:       durationpb.New(25 * time.Hour),
		}
		legacy, err := builder.compile(input, false)
		require.NoError(t, err)
		candidate := builder.compileCanonical(legacy.spec, legacy.tz, true, legacy.DuplicatesRemoved())
		require.NotNil(t, candidate.optimized)
		for _, sec := range []int64{after, transition - 1, transition, transition + 1800} {
			cursor := time.Unix(sec, 0).UTC()
			want, err := legacy.GetNextTime("owner", cursor)
			require.NoError(t, err)
			got, err := candidate.GetNextTime("owner", cursor)
			require.NoError(t, err)
			if got != want {
				t.Fatalf("%s %02d:%02d after %v got %+v want %+v", name, hour, minute, cursor, got, want)
			}
		}
	}
}

func TestHistoricalInputs(t *testing.T) {
	t.Parallel()
	var rows []struct {
		Name  string
		After time.Time
		Data  []byte
	}
	data, err := os.ReadFile("../../../chasm/lib/scheduler/spec/testdata/history.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &rows); err != nil || len(rows) < 19 {
		t.Fatal(err, len(rows))
	}
	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel()
			var spec schedulepb.ScheduleSpec
			if err := proto.Unmarshal(row.Data, &spec); err != nil {
				t.Fatal(err)
			}
			builder := newSpecBuilderForTest(100, 1000)
			candidate, err := builder.compile(&spec, true)
			require.NoError(t, err)
			legacy, err := builder.compile(&spec, false)
			require.NoError(t, err)
			require.True(t, proto.Equal(candidate.CanonicalForm(), legacy.CanonicalForm()))
			cursor := row.After
			for range 100 {
				got, e := candidate.GetNextTime("historical", cursor)
				want, w := legacy.GetNextTime("historical", cursor)
				require.ErrorIs(t, e, w)
				require.Equal(t, want, got)
				if e != nil || got.Next.IsZero() {
					break
				}
				cursor = got.Next
			}
		})
	}
}

// Mirror the cached GetNextTime call in SpecProcessorImpl.NextTime. Exclude
// persistence, metrics, seed formatting and protobuf decoding from both sides.
func BenchmarkCHASMNext(b *testing.B) {
	const seed = "namespace-id-schedule-id"
	for _, tc := range []struct {
		name  string
		input *schedulepb.ScheduleSpec
	}{
		{
			"interval",
			&schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Minute)}},
			},
		},
		{"utc", &schedulepb.ScheduleSpec{CronString: []string{"0 9 * * *"}}},
		{
			"weekday",
			&schedulepb.ScheduleSpec{
				CronString:   []string{"30 9 * * MON-FRI"},
				TimezoneName: "America/New_York",
			},
		},
		{
			"jitter",
			&schedulepb.ScheduleSpec{
				CronString:   []string{"30 9 * * MON-FRI"},
				TimezoneName: "America/New_York",
				Jitter:       durationpb.New(90 * time.Second),
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			old, err := newSpecBuilderForTest(0, 0).compile(tc.input, false)
			if err != nil {
				b.Fatal(err)
			}
			current, err := newSpecBuilderForTest(0, 0).compile(tc.input, true)
			if err != nil {
				b.Fatal(err)
			}
			var cursors [256]time.Time
			for i := range cursors {
				at := time.Date(2026, 1, 1+i, 12, i%60, 0, 0, time.UTC)
				cursors[i] = at
				want, e := old.GetNextTime(seed, at)
				got, err := current.GetNextTime(seed, at)
				if e != nil || err != nil || !got.Nominal.Equal(want.Nominal) || !got.Next.Equal(want.Next) ||
					got.ComputeLimitWarning != want.ComputeLimitWarning {
					b.Fatalf("%v: %v %v vs %v %v", at, got, err, want, e)
				}
			}
			b.Run("legacy", func(b *testing.B) {
				i := 0
				for b.Loop() {
					_, err := old.GetNextTime(seed, cursors[i&255])
					if err != nil {
						b.Fatal(err)
					}
					i++
				}
			})
			b.Run("candidate", func(b *testing.B) {
				i := 0
				for b.Loop() {
					_, err := current.GetNextTime(seed, cursors[i&255])
					if err != nil {
						b.Fatal(err)
					}
					i++
				}
			})
		})
	}
}

func TestSearchBudgetOnCachedPlan(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var budget, warnReads, maxReads, budgetReads int
	builder := NewSpecBuilder(
		func() int {
			warnReads++
			return 1
		},
		func() int {
			maxReads++
			return 0
		},
	).WithSearchBudget(func() int {
		budgetReads++
		return budget
	})
	plan, err := builder.compile(&schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Second: "1-5", Minute: "*", Hour: "*"},
		},
		EndTime: timestamppb.New(start.Add(6 * time.Second)),
	}, true)
	require.NoError(t, err)
	for i, size := range []int{0, 1, 10000, -1} {
		budget = size
		result, yielded, err := plan.GetNextTimeContext(t.Context(), "", start)
		require.NoError(t, err)
		require.Equal(t, i+1, warnReads)
		require.Equal(t, i+1, maxReads)
		require.Equal(t, i+1, budgetReads)
		require.Equal(t, size == 1, yielded)
		require.True(t, result.ComputeLimitWarning)
		require.Equal(t, start.Add(6*time.Second), result.Next)
	}
	budget = 1
	result, err := plan.GetNextTime("", start.Add(6*time.Second))
	require.NoError(t, err)
	require.True(t, result.Next.IsZero())
}
