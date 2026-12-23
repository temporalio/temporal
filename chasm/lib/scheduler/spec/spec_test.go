package spec

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/stretchr/testify/require"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/common/testing/parallelsuite"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

// newSpecBuilderForTest builds a SpecBuilder with the given warn/max compute-limit bounds. A value
// of 0 means "use the default" (GetNextTime treats a non-positive bound as its default).
func newSpecBuilderForTest(warnIter, maxIter int) *SpecBuilder {
	return NewSpecBuilder(func() int { return warnIter }, func() int { return maxIter })
}

type specSuite struct {
	parallelsuite.Suite[*specSuite]
}

func TestSpec(t *testing.T) {
	parallelsuite.Run(t, new(specSuite))
}

func (s *specSuite) checkSequenceRaw(spec *schedulepb.ScheduleSpec, start time.Time, seq ...time.Time) {
	s.T().Helper()
	cs, err := newSpecBuilderForTest(0, 0).NewCompiledSpec(spec)
	s.NoError(err)
	for _, exp := range seq {
		next := cs.rawNextTime(start)
		s.Equal(exp, next)
		start = next
	}
}

func (s *specSuite) checkSequenceFull(
	jitterSeed string,
	spec *schedulepb.ScheduleSpec,
	start time.Time,
	seq ...time.Time,
) {
	s.T().Helper()
	cs, err := newSpecBuilderForTest(0, 0).NewCompiledSpec(spec)
	s.NoError(err)
	for _, exp := range seq {
		result, err := cs.GetNextTime(jitterSeed, start)
		s.NoError(err)
		if exp.IsZero() {
			s.True(
				result.Nominal.IsZero(),
				"exp %v nominal should be zero, got %v", exp, result.Nominal,
			)
			s.True(result.Next.IsZero(), "next should be zero")
			break
		}
		s.False(result.Nominal.IsZero())
		s.False(result.Next.IsZero())
		s.Equal(exp, result.Next)
		start = result.Next
	}
}

func (s *specSuite) TestCanonicalize() {
	canonical, _, err := canonicalizeSpec(&schedulepb.ScheduleSpec{})
	s.NoError(err)
	assertProto(s.T(), &schedulepb.ScheduleSpec{}, canonical)

	canonical, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"@every 43h",
		},
	})
	s.NoError(err)
	assertProto(s.T(), &schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{
			Interval: durationpb.New(43 * time.Hour),
		}},
	}, canonical)

	// negative interval
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{
			Interval: durationpb.New(-43 * time.Hour),
		}},
	})
	s.Error(err)

	// phase exceeds interval
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{
			Interval: durationpb.New(3 * time.Hour),
			Phase:    durationpb.New(4 * time.Hour),
		}},
	})
	s.Error(err)

	// various errors in ranges
	for _, scs := range []*schedulepb.StructuredCalendarSpec{
		{Second: []*schedulepb.Range{{Start: 100}}},
		{Second: []*schedulepb.Range{{Start: -3}}},
		{Second: []*schedulepb.Range{{Start: 30, End: 60}}},
		{Second: []*schedulepb.Range{{Start: 30, End: 40, Step: -3}}},
		{Minute: []*schedulepb.Range{{Start: 60}}},
		{Hour: []*schedulepb.Range{{Start: 0, End: 24}}},
		{Hour: []*schedulepb.Range{{Start: 24, End: 26}}},
		{Hour: []*schedulepb.Range{{Start: 16, End: 12}}},
		{DayOfMonth: []*schedulepb.Range{{Start: 0}}},
		{DayOfMonth: []*schedulepb.Range{{End: 33}}},
		{Month: []*schedulepb.Range{{Start: 0}}},
		{Month: []*schedulepb.Range{{End: 13}}},
		{DayOfWeek: []*schedulepb.Range{{Start: 7}}},
		{DayOfWeek: []*schedulepb.Range{{Start: 6, End: 7}}},
		{Year: []*schedulepb.Range{{Start: 1999}}},
		{Year: []*schedulepb.Range{{Start: 2112}}},
	} {
		_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
			StructuredCalendar: []*schedulepb.StructuredCalendarSpec{scs},
		})
		s.Error(err)
	}

	// check parsing and filling in defaults
	canonical, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		Calendar: []*schedulepb.CalendarSpec{
			{Hour: "5,7", Minute: "23"},
		},
	})
	s.NoError(err)
	structured := []*schedulepb.StructuredCalendarSpec{{
		Second:     []*schedulepb.Range{{Start: 0}},
		Minute:     []*schedulepb.Range{{Start: 23}},
		Hour:       []*schedulepb.Range{{Start: 5}, {Start: 7}},
		DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12}},
		DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
	}}
	assertProto(s.T(), &schedulepb.ScheduleSpec{
		StructuredCalendar: structured,
	}, canonical)

	// no tz in cron string, leave spec alone
	canonical, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"23 5,7 * * *",
		},
		Jitter:       durationpb.New(5 * time.Minute),
		StartTime:    timestamppb.New(time.Date(2022, 3, 23, 0, 0, 0, 0, time.UTC)),
		TimezoneName: "Europe/London",
	})
	s.NoError(err)
	assertProto(s.T(), &schedulepb.ScheduleSpec{
		StructuredCalendar: structured,
		Jitter:             durationpb.New(5 * time.Minute),
		StartTime:          timestamppb.New(time.Date(2022, 3, 23, 0, 0, 0, 0, time.UTC)),
		TimezoneName:       "Europe/London",
	}, canonical)

	// tz matches, ok
	canonical, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"CRON_TZ=Europe/London 23 5,7 * * *",
		},
		TimezoneName: "Europe/London",
	})
	s.NoError(err)
	assertProto(s.T(), &schedulepb.ScheduleSpec{
		StructuredCalendar: structured,
		TimezoneName:       "Europe/London",
	}, canonical)

	// tz mismatch, error
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"CRON_TZ=America/New_York 23 5,7 * * *",
		},
		TimezoneName: "Europe/London",
	})
	s.Error(err)

	// tz mismatch between cron strings, error
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"CRON_TZ=Europe/London 23 5,7 * * *",
			"CRON_TZ=America/New_York 23 5,7 * * *",
		},
	})
	s.Error(err)

	// all cron strings don't agree, error
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"CRON_TZ=Europe/London 23 5,7 * * *",
			"23 5,7 * * *",
		},
	})
	s.Error(err)

	// all cron strings don't agree, error
	_, _, err = canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{
			"23 5,7 * * *",
			"CRON_TZ=Europe/London 23 5,7 * * *",
		},
	})
	s.Error(err)
}

func (s *specSuite) TestSpecIntervalBasic() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(90 * time.Minute)},
			},
		},
		time.Date(2022, 3, 23, 12, 53, 2, 9, time.UTC),
		time.Date(2022, 3, 23, 13, 30, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 15, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 16, 30, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 18, 00, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecIntervalPhase() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{
					Interval: durationpb.New(90 * time.Minute),
					Phase:    durationpb.New(5*time.Minute + 44*time.Second),
				},
			},
		},
		time.Date(2022, 3, 23, 12, 53, 02, 9, time.UTC),
		time.Date(2022, 3, 23, 13, 35, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 15, 05, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 16, 35, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 18, 05, 44, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecIntervalMultiple() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{
					Interval: durationpb.New(90 * time.Minute),
					Phase:    durationpb.New(5*time.Minute + 44*time.Second),
				},
				{
					Interval: durationpb.New(157 * time.Minute),
					Phase:    durationpb.New(22*time.Minute + 11*time.Second),
				},
			},
		},
		time.Date(2022, 3, 23, 12, 53, 02, 9, time.UTC),
		time.Date(2022, 3, 23, 13, 35, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 15, 05, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 15, 26, 11, 0, time.UTC),
		time.Date(2022, 3, 23, 16, 35, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 18, 03, 11, 0, time.UTC),
		time.Date(2022, 3, 23, 18, 05, 44, 0, time.UTC),
		time.Date(2022, 3, 23, 19, 35, 44, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecCalendarBasic() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "5,7", Minute: "23"},
			},
		},
		time.Date(2022, 3, 23, 3, 0, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 7, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 7, 23, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecCalendarMultiple() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "5,7", Minute: "23"},
				{Hour: "11,13", Minute: "55"},
			},
		},
		time.Date(2022, 3, 23, 3, 0, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 7, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 11, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 13, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 7, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 11, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 13, 55, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecCalendarAndCron() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "5,7", Minute: "23"},
			},
			CronString: []string{
				"55 11,13 * * *",
			},
		},
		time.Date(2022, 3, 23, 3, 0, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 7, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 11, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 13, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 5, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 7, 23, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 11, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 13, 55, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecMixedCalendarInterval() {
	s.checkSequenceRaw(
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "11,13", Minute: "55"},
			},
			Interval: []*schedulepb.IntervalSpec{
				{
					Interval: durationpb.New(90 * time.Minute),
					Phase:    durationpb.New(7 * time.Minute),
				},
			},
		},
		time.Date(2022, 3, 23, 10, 0, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 10, 37, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 11, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 12, 07, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 13, 37, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 13, 55, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 15, 07, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecExclude() {
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(90 * time.Minute)},
			},
			ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
				{
					Hour:   "12-14",
					Minute: "*",
					Second: "*",
				},
			},
			Jitter: durationpb.New(1 * time.Second),
		},
		time.Date(2022, 3, 23, 8, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 9, 00, 0, 235000000, time.UTC),
		time.Date(2022, 3, 23, 10, 30, 0, 139000000, time.UTC),
		time.Date(2022, 3, 23, 15, 00, 0, 89000000, time.UTC),
		time.Date(2022, 3, 23, 16, 30, 0, 687000000, time.UTC),
	)
}

func (s *specSuite) TestExcludeAll() {
	cs, err := newSpecBuilderForTest(0, 0).NewCompiledSpec(&schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{
			{Interval: durationpb.New(7 * 24 * time.Hour)},
		},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			&schedulepb.CalendarSpec{Second: "*", Minute: "*", Hour: "*"},
		},
	})
	s.NoError(err)
	result, err := cs.GetNextTime("", time.Date(2022, 3, 23, 12, 53, 2, 9, time.UTC))
	s.NoError(err)
	s.Zero(result)
}

func (s *specSuite) TestGetNextTimeComputeLimitExceeded() {
	// Mirrored calendar/exclude: every candidate is excluded, so the search hits the bound.
	const iterations = 10_000
	builder := newSpecBuilderForTest(0, iterations)
	cs, err := builder.NewCompiledSpec(&schedulepb.ScheduleSpec{
		Calendar: []*schedulepb.CalendarSpec{{Second: "*", Minute: "*", Hour: "*"}},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Second: "*", Minute: "*", Hour: "*"},
		},
	})
	s.NoError(err)

	after := time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC)
	_, err = cs.GetNextTime("", after)

	s.ErrorIs(err, ErrComputeLimitExceeded)
}

func (s *specSuite) TestGetNextTimeComputeLimitWarning() {
	// Mirrored calendar/exclude means every candidate is excluded. With the hard limit disabled
	// (the default, math.MaxInt) the search does not error; it crosses the warn threshold and
	// keeps searching until the spec's end time, then returns no match. A short end time keeps
	// the scan bounded for the test.
	start := time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC)
	builder := newSpecBuilderForTest(5, 0)
	cs, err := builder.NewCompiledSpec(&schedulepb.ScheduleSpec{
		Calendar: []*schedulepb.CalendarSpec{{Second: "*", Minute: "*", Hour: "*"}},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Second: "*", Minute: "*", Hour: "*"},
		},
		EndTime: timestamppb.New(start.Add(30 * time.Second)),
	})
	s.NoError(err)

	result, err := cs.GetNextTime("", start)
	s.NoError(err, "crossing the warn threshold must not error; the hard limit is disabled")
	s.True(result.ComputeLimitWarning, "search should flag that it crossed the warn threshold")
	s.True(result.Next.IsZero(), "an over-excluded spec resolves to no next time")
}

func (s *specSuite) TestGetNextTimeComputeLimitWarningThenResolves() {
	// Calendar matches every second; exclude matches every second EXCEPT :59. The search skips
	// the excluded seconds (crossing the small warn threshold) and then resolves to a real time.
	// This exercises the success return path carrying ComputeLimitWarning=true (as opposed to the
	// no-match path in TestGetNextTimeComputeLimitWarning).
	start := time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC)
	builder := newSpecBuilderForTest(5, 0)
	cs, err := builder.NewCompiledSpec(&schedulepb.ScheduleSpec{
		Calendar: []*schedulepb.CalendarSpec{{Second: "*", Minute: "*", Hour: "*"}},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Second: "0-58", Minute: "*", Hour: "*"},
		},
	})
	s.NoError(err)

	result, err := cs.GetNextTime("", start)
	s.NoError(err)
	s.True(
		result.ComputeLimitWarning,
		"crossing the warn threshold should be flagged even when the search resolves",
	)
	s.False(result.Next.IsZero(), "the search should resolve to a real next time")
	s.Equal(59, result.Nominal.Second(), "the only non-excluded second is :59")
}

func (s *specSuite) TestSpecStartTime() {
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(90 * time.Minute)},
			},
			StartTime: timestamppb.New(time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC)),
			Jitter:    durationpb.New(1 * time.Second),
		},
		time.Date(2022, 3, 23, 8, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 12, 00, 0, 162000000, time.UTC),
		time.Date(2022, 3, 23, 13, 30, 0, 587000000, time.UTC),
		time.Date(2022, 3, 23, 15, 00, 0, 89000000, time.UTC),
	)
}

func (s *specSuite) TestSpecStartTimeMinusOneSecond() {
	// This checks the bug fixed by FixStartTimeBug.
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(time.Hour)},
			},
			StartTime: timestamppb.New(time.Date(2022, 3, 23, 12, 0, 0, 456000000, time.UTC)),
		},
		time.Date(2022, 3, 23, 12, 00, 0, 123000000, time.UTC),
		time.Date(2022, 3, 23, 13, 00, 0, 0, time.UTC),
	)
}

func (s *specSuite) TestSpecEndTime() {
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(90 * time.Minute)},
			},
			EndTime: timestamppb.New(time.Date(2022, 3, 23, 14, 0, 0, 0, time.UTC)),
			Jitter:  durationpb.New(1 * time.Second),
		},
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 12, 00, 0, 162000000, time.UTC),
		time.Date(2022, 3, 23, 13, 30, 0, 587000000, time.UTC),
		time.Time{}, // end of sequence
	)
}

func (s *specSuite) TestSpecBoundedJitter() {
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{
				{Interval: durationpb.New(90 * time.Minute)},
			},
			Jitter: durationpb.New(24 * time.Hour),
		},
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 23, 12, 14, 36, 524000000, time.UTC),
		time.Date(2022, 3, 23, 14, 22, 54, 562000000, time.UTC),
		time.Date(2022, 3, 23, 15, 8, 3, 724000000, time.UTC),
	)
}

func (s *specSuite) TestSpecJitterSingleRun() {
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "13", Minute: "55", DayOfMonth: "7", Month: "4", Year: "2022"},
			},
		},
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 4, 7, 13, 55, 0, 0, time.UTC),
	)
	s.checkSequenceFull(
		"",
		&schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{
				{Hour: "13", Minute: "55", DayOfMonth: "7", Month: "4", Year: "2022"},
			},
			Jitter: durationpb.New(1 * time.Hour),
		},
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 4, 7, 13, 57, 26, 927000000, time.UTC),
	)
}

func (s *specSuite) TestSpecJitterSeed() {
	spec := &schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{
			{Interval: durationpb.New(24 * time.Hour)},
		},
		Jitter: durationpb.New(1 * time.Hour),
	}
	s.checkSequenceFull(
		"",
		spec,
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 0, 35, 24, 276000000, time.UTC),
	)
	s.checkSequenceFull(
		"seed-1",
		spec,
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 0, 6, 12, 519000000, time.UTC),
	)
	s.checkSequenceFull(
		"seed-2",
		spec,
		time.Date(2022, 3, 23, 11, 00, 0, 0, time.UTC),
		time.Date(2022, 3, 24, 0, 39, 16, 922000000, time.UTC),
	)
}

// parsedCalendar is the short form the cron parser produces for "0 <hour> * * *".
func parsedCalendar(hour int32, comment string) *schedulepb.StructuredCalendarSpec {
	return &schedulepb.StructuredCalendarSpec{
		Second:     []*schedulepb.Range{{Start: 0}},
		Minute:     []*schedulepb.Range{{Start: 0}},
		Hour:       []*schedulepb.Range{{Start: hour}},
		DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12}},
		DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
		Comment:    comment,
	}
}

// describedCalendar is parsedCalendar as DescribeSchedule returns it, after CleanSpec.
func describedCalendar(hour int32, comment string) *schedulepb.StructuredCalendarSpec {
	return &schedulepb.StructuredCalendarSpec{
		Second:     []*schedulepb.Range{{Start: 0, End: 0, Step: 1}},
		Minute:     []*schedulepb.Range{{Start: 0, End: 0, Step: 1}},
		Hour:       []*schedulepb.Range{{Start: hour, End: hour, Step: 1}},
		DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31, Step: 1}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12, Step: 1}},
		DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6, Step: 1}},
		Comment:    comment,
	}
}

func parsedWeekdayCalendar(dayOfWeek ...*schedulepb.Range) *schedulepb.StructuredCalendarSpec {
	cal := parsedCalendar(9, "")
	cal.DayOfWeek = dayOfWeek
	return cal
}

func TestCanonicalizeDedupesEntries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		spec *schedulepb.ScheduleSpec
		want *schedulepb.ScheduleSpec
	}{
		{
			name: "identical structured calendars",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, ""),
					parsedCalendar(9, ""),
				},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
			},
		},
		{
			name: "identical exclude calendars",
			spec: &schedulepb.ScheduleSpec{
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, ""),
					parsedCalendar(9, ""),
				},
			},
			want: &schedulepb.ScheduleSpec{
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
			},
		},
		{
			name: "same calendar in include and exclude lists is kept in both",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar:        []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar:        []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
			},
		},
		{
			name: "identical intervals",
			spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{
					{Interval: durationpb.New(time.Hour)},
					{Interval: durationpb.New(time.Hour)},
				},
			},
			want: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
		},
		{
			name: "intervals with different phases are kept",
			spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{
					{Interval: durationpb.New(time.Hour)},
					{Interval: durationpb.New(time.Hour), Phase: durationpb.New(5 * time.Minute)},
				},
			},
			want: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{
					{Interval: durationpb.New(time.Hour)},
					{Interval: durationpb.New(time.Hour), Phase: durationpb.New(5 * time.Minute)},
				},
			},
		},
		{
			name: "duplicate cron strings",
			spec: &schedulepb.ScheduleSpec{
				CronString: []string{"0 9 * * *", "0 9 * * *"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{parsedCalendar(9, "")},
			},
		},
		{
			name: "duplicate every cron strings",
			spec: &schedulepb.ScheduleSpec{
				CronString: []string{"@every 1h", "@every 1h"},
			},
			want: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
		},
		{
			name: "cron string matching the described calendar",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "")},
				CronString:         []string{"0 9 * * *"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "")},
			},
		},
		{
			name: "cron string after several describe and update rounds",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					describedCalendar(9, ""), describedCalendar(9, ""), describedCalendar(9, ""),
				},
				CronString: []string{"0 9 * * *"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "")},
			},
		},
		{
			name: "day of week name and number",
			spec: &schedulepb.ScheduleSpec{
				CronString: []string{"0 9 * * MON", "0 9 * * 1"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedWeekdayCalendar(&schedulepb.Range{Start: 1}),
				},
			},
		},
		{
			name: "sunday as 7 and 0",
			spec: &schedulepb.ScheduleSpec{
				CronString: []string{"0 9 * * 7", "0 9 * * 0"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedWeekdayCalendar(&schedulepb.Range{Start: 0}),
				},
			},
		},
		{
			name: "same days written as a range and a list are kept",
			spec: &schedulepb.ScheduleSpec{
				CronString: []string{"0 9 * * 1-2", "0 9 * * 1,2"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedWeekdayCalendar(&schedulepb.Range{Start: 1, End: 2}),
					parsedWeekdayCalendar(&schedulepb.Range{Start: 1}, &schedulepb.Range{Start: 2}),
				},
			},
		},
		{
			name: "order of first occurrences is kept",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(10, ""), parsedCalendar(9, ""), parsedCalendar(10, ""), parsedCalendar(11, ""),
				},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(10, ""), parsedCalendar(9, ""), parsedCalendar(11, ""),
				},
			},
		},
		{
			name: "entries with the same comment",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, "daily"), parsedCalendar(10, ""), parsedCalendar(9, "daily"),
				},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, "daily"), parsedCalendar(10, ""),
				},
			},
		},
		{
			name: "entries differing only by comment are kept",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, "old"), parsedCalendar(10, ""), parsedCalendar(9, "new"),
				},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, "old"), parsedCalendar(10, ""), parsedCalendar(9, "new"),
				},
			},
		},
		{
			name: "cron string without a comment keeps the described comment",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "old")},
				CronString:         []string{"0 9 * * *"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					describedCalendar(9, "old"),
					parsedCalendar(9, ""),
				},
			},
		},
		{
			name: "cron string with the described comment",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "old")},
				CronString:         []string{"0 9 * * * # old"},
			},
			want: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "old")},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			canonical, _, err := canonicalizeSpec(tc.spec)
			require.NoError(t, err)
			assertProto(t, tc.want, canonical)
		})
	}
}

func TestCompiledSpecDuplicatesRemoved(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		spec *schedulepb.ScheduleSpec
		want int
	}{
		{
			name: "no duplicates",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, ""),
					parsedCalendar(10, ""),
				},
			},
			want: 0,
		},
		{
			name: "cron string matching the described calendar",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{describedCalendar(9, "")},
				CronString:         []string{"0 9 * * *"},
			},
			want: 1,
		},
		{
			name: "cron string after several describe and update rounds",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					describedCalendar(9, ""), describedCalendar(9, ""), describedCalendar(9, ""),
				},
				CronString: []string{"0 9 * * *"},
			},
			want: 3,
		},
		{
			name: "duplicates in every list",
			spec: &schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(9, ""),
					parsedCalendar(9, ""),
				},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					parsedCalendar(10, ""),
					parsedCalendar(10, ""),
				},
				Interval: []*schedulepb.IntervalSpec{
					{Interval: durationpb.New(time.Hour)},
					{Interval: durationpb.New(time.Hour)},
				},
			},
			want: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cspec, err := newSpecBuilderForTest(0, 0).NewCompiledSpec(tc.spec)
			require.NoError(t, err)
			require.Equal(t, tc.want, cspec.DuplicatesRemoved())
		})
	}
}

func TestCanonicalizeDedupeProperties(t *testing.T) {
	builder := newSpecBuilderForTest(0, 0)
	rapid.Check(t, func(rt *rapid.T) {
		crons := drawCronStrings().Draw(rt, "crons")
		base := &schedulepb.ScheduleSpec{CronString: crons}
		want, _, err := canonicalizeSpec(base)
		require.NoError(rt, err)

		// Each round sends back what Describe returned plus the cron strings again.
		spec := base
		for range rapid.IntRange(1, 5).Draw(rt, "rounds") {
			canonical, _, err := canonicalizeSpec(spec)
			require.NoError(rt, err)
			CleanSpec(canonical)
			canonical.CronString = rapid.SliceOfN(rapid.SampledFrom(crons), 0, 5).Draw(rt, "resent")
			spec = canonical
		}
		got, _, err := canonicalizeSpec(spec)
		require.NoError(rt, err)

		CleanSpec(want)
		CleanSpec(got)
		assertProto(rt, want, got)

		// One spec per cron string, so the expected times never go through dedup.
		var singleSpecs []*testPlan
		for _, cron := range crons {
			single, err := builder.NewCompiledSpec(&schedulepb.ScheduleSpec{CronString: []string{cron}})
			require.NoError(rt, err)
			singleSpecs = append(singleSpecs, single)
		}
		gotSpec, err := builder.NewCompiledSpec(spec)
		require.NoError(rt, err)
		after := time.Unix(rapid.Int64Range(1_700_000_000, 2_000_000_000).Draw(rt, "after"), 0).UTC()
		for range 20 {
			var wantNext time.Time
			for _, single := range singleSpecs {
				next, err := single.GetNextTime("", after)
				require.NoError(rt, err)
				if !next.Next.IsZero() && (wantNext.IsZero() || next.Next.Before(wantNext)) {
					wantNext = next.Next
				}
			}
			gotNext, err := gotSpec.GetNextTime("", after)
			require.NoError(rt, err)
			require.Equal(rt, wantNext, gotNext.Next)
			if wantNext.IsZero() {
				break
			}
			after = wantNext
		}
	})
}

// drawCronStrings mostly draws variations of one template, so entries often differ in a
// single field or not at all.
func drawCronStrings() *rapid.Generator[[]string] {
	fieldPools := [][]string{
		{"0", "15", "*/20", "0,30", "10-20"},
		{"9", "*", "9-17", "0,12"},
		{"*", "1", "15"},
		{"*", "1-6"},
		{"*", "MON", "1", "MON-FRI", "1-5", "SUN", "0", "7", "SAT,SUN"},
	}
	shorthands := []string{"@daily", "@every 1h", "@every 1h/15m", "@every 1h/30m"}
	return rapid.Custom(func(rt *rapid.T) []string {
		template := make([]string, len(fieldPools))
		for i, pool := range fieldPools {
			template[i] = rapid.SampledFrom(pool).Draw(rt, "templateField")
		}
		crons := make([]string, rapid.IntRange(1, 5).Draw(rt, "numCrons"))
		for i := range crons {
			if rapid.IntRange(0, 4).Draw(rt, "kind") == 0 {
				crons[i] = rapid.SampledFrom(shorthands).Draw(rt, "shorthand")
				continue
			}
			fields := slices.Clone(template)
			if rapid.Bool().Draw(rt, "vary") {
				field := rapid.IntRange(0, len(fieldPools)-1).Draw(rt, "field")
				fields[field] = rapid.SampledFrom(fieldPools[field]).Draw(rt, "value")
			}
			crons[i] = strings.Join(fields, " ")
		}
		return crons
	})
}

func assertProto(t require.TestingT, a, b proto.Message) {
	require.True(t, proto.Equal(a, b), "want %v, got %v", a, b)
}

// Check the date helpers over one Gregorian cycle, independent of the
// evaluator's narrower explicit-year range. January 1, 2000 was a Saturday.
func TestGregorianCycle(t *testing.T) {
	const cycle = 146097
	firstSec := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC).Unix()
	elapsed := 0
	for y := 2000; y < 2400; y++ {
		for m := time.January; m <= time.December; m++ {
			for d := 1; d <= daysInMonth(m, y); d++ {
				instant := time.Unix(firstSec+int64(elapsed)*86400, 0).UTC()
				yy, mm, dd := instant.Date()
				want := time.Weekday((int(time.Saturday) + elapsed) % 7)
				if yy != y || mm != m || dd != d || instant.Weekday() != want {
					t.Fatalf("day %d: got %v, want %d-%02d-%02d %s", elapsed, instant, y, m, d, want)
				}
				elapsed++
			}
		}
	}
	if elapsed != cycle {
		t.Fatalf("Gregorian cycle has %d days, want %d", elapsed, cycle)
	}
}

// These bytes are shared with Rust. If a new Go release changes the encoding,
// preserve this input to FarmHash until an explicit compatibility decision.
func TestUTCJitterEncoding(t *testing.T) {
	nominal := time.Unix(1767225660, 0).UTC()
	b, err := nominal.AppendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(b); got != "010000000ee0e7b03c00000000ffff" {
		t.Fatalf("UTC jitter encoding changed: %s", got)
	}
	if got := farm.Fingerprint32(append(b, "test"...)); got != 1864954425 {
		t.Fatalf("fingerprint changed: %d", got)
	}
	got := new(CompiledSpec).addJitter("test", nominal, 17*time.Second)
	if got.Sub(nominal) != 7381*time.Millisecond {
		t.Fatalf("unexpected jitter %v", got.Sub(nominal))
	}
}

// Use Euclidean residue, not the production quotient. Include the second just before
// the epoch since GetNextTime permits it when StartTime is unset or the epoch.
func TestIntervalLatticeOracle(t *testing.T) {
	for _, iv := range []int64{1, 2, 7, 60, 3600, 86400, 604800, 2522880000} {
		for _, phase := range []int64{0, iv / 2, iv - 1, 3 * iv / 4} {
			spec := &schedulepb.IntervalSpec{
				Interval: durationpb.New(time.Duration(iv)*time.Second + 800*time.Millisecond),
				Phase:    durationpb.New(time.Duration(phase)*time.Second + 123*time.Millisecond),
			}
			for _, ts := range []int64{-1, 0, 1, phase - 1, phase, phase + 1, 1772953199, 1793512799, 4102444799} {
				candidate := ts + 1
				want := candidate + ((phase-candidate)%iv+iv)%iv
				if got := compileInterval(spec).next(ts); got != want {
					t.Errorf("after=%d every=%d phase=%d got=%d want=%d", ts, iv, phase, got, want)
				}
			}
		}
	}
}

// Use real UTC seconds as the reference domain. No calls to production
// matchers, next-time arithmetic, local-to-UTC construction or timezone bounds.
func TestSecondEnumeration(t *testing.T) {
	for _, tc := range []struct{ zone, day string }{
		{"Europe/Berlin", "2026-10-25T00:00:00Z"},
		{"Australia/Lord_Howe", "2026-10-03T14:00:00Z"},
		{"Pacific/Apia", "2011-12-30T08:00:00Z"},
		{"America/New_York", "2026-03-08T05:00:00Z"},
	} {
		t.Run(tc.zone, func(t *testing.T) {
			start, err := time.Parse(time.RFC3339, tc.day)
			if err != nil {
				t.Fatal(err)
			}
			loc, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			input := &schedulepb.ScheduleSpec{
				TimezoneName: tc.zone,
				CronString:   []string{"13 15,30 * * * * *", "0 0 * * * * *", "@every 197s/13s"},
				ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
					{Hour: "*", Minute: "30", Second: "*"},
				},
			}
			cs, err := Compile(input)
			if err != nil {
				t.Fatal(err)
			}
			r, err := cs.GetNextTime("", start)
			if err != nil {
				t.Fatal(err)
			}
			end := start.Add(6 * time.Hour)
			for ts := start.Add(time.Second); !ts.After(end); ts = ts.Add(time.Second) {
				_, m, s := ts.In(loc).Clock()
				match := (s == 13 && (m == 15 || m == 30) || s == 0 && m == 0 || (ts.Unix()-13)%197 == 0) &&
					m != 30
				if match != ts.Equal(r.Next) {
					t.Fatalf("at %v expected match %v, next %v", ts, match, r.Next)
				}
				if match {
					r, err = cs.GetNextTime("", r.Next)
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			if !r.Next.After(end) {
				t.Fatal("missing next occurrence")
			}
		})
	}
}

func TestSharedPlanLookupIsolation(t *testing.T) {
	t.Parallel()
	input, _, err := canonicalizeSpec(&schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Legacy input.
			{Second: "1-5", Minute: "*", Hour: "*"},
		},
		Jitter: durationpb.New(900 * time.Millisecond),
	})
	require.NoError(t, err)
	plan := CompileCanonical(input, time.UTC)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, seed := range []string{"first", "second"} {
		t.Run(seed, func(t *testing.T) {
			t.Parallel()
			want, err := plan.GetNextTime(seed, start, Limits{})
			require.NoError(t, err)
			require.Equal(t, want.Nominal, start.Add(6*time.Second))
			require.False(t, want.ComputeLimitWarning)

			// Neither a different caller's limits nor an interrupted search
			// may advance this cursor or change the deterministic jitter.
			_, err = plan.GetNextTime(seed, start, Limits{Max: 5})
			require.ErrorIs(t, err, ErrComputeLimitExceeded)
			warned, err := plan.GetNextTime(seed, start, Limits{Warn: 5, Max: 6})
			require.NoError(t, err)
			require.True(t, warned.ComputeLimitWarning)
			require.Equal(t, want.Next, warned.Next)
			interrupted, err := plan.GetNextTimeWithCheckpoint(seed, want.Next, Limits{}, func() error {
				return context.Canceled
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, interrupted)

			got, err := plan.GetNextTime(seed, start, Limits{})
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// Interrupt at each checkpoint in turn, including during the lookahead that
// bounds jitter. Retrying from the same cursor must reproduce the full result.
func TestLookupCheckpointRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		after time.Time
		spec  *schedulepb.ScheduleSpec
	}{
		{
			"jitter and exclusions",
			time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			&schedulepb.ScheduleSpec{
				CronString:      []string{"0,3,5,8 0 0 1 1 * 2026", "@every 5s"},
				ExcludeCalendar: []*schedulepb.CalendarSpec{{Second: "3"}}, //nolint:staticcheck // Legacy input.
				Jitter:          durationpb.New(4 * time.Second),
			},
		},
		{
			"spring gap",
			time.Date(2026, 3, 8, 6, 59, 59, 0, time.UTC),
			&schedulepb.ScheduleSpec{CronString: []string{"30 2 * * *"}, TimezoneName: "America/New_York"},
		},
		{
			"repeated hour",
			time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC),
			&schedulepb.ScheduleSpec{CronString: []string{"30 1 * * *"}, TimezoneName: "America/New_York"},
		},
		{
			"exhaustion",
			time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			&schedulepb.ScheduleSpec{CronString: []string{"0 0 0 1 1 * 2020"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input, _, err := canonicalizeSpec(tc.spec)
			require.NoError(t, err)
			zone, err := time.LoadLocation(input.GetTimezoneName())
			require.NoError(t, err)
			plan := CompileCanonical(input, zone)
			limits := Limits{Warn: 1, Max: 10}
			want, err := plan.GetNextTime("653", tc.after, limits)
			require.NoError(t, err)
			checks := 0
			got, err := plan.GetNextTimeWithCheckpoint("653", tc.after, limits, func() error {
				checks++
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Greater(t, checks, 1)
			for cancelAt := 1; cancelAt <= checks; cancelAt++ {
				count := 0
				got, err := plan.GetNextTimeWithCheckpoint("653", tc.after, limits, func() error {
					count++
					if count == cancelAt {
						return context.Canceled
					}
					return nil
				})
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, got)
				retry, err := plan.GetNextTime("653", tc.after, limits)
				require.NoError(t, err)
				require.Equal(t, want, retry)
			}
		})
	}
}
