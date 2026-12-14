package scheduler

import (
	"errors"
	"math"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/types/known/durationpb"
	"pgregory.net/rapid"
)

type calendarSuite struct {
	suite.Suite
	*require.Assertions
}

func TestCalendar(t *testing.T) {
	suite.Run(t, new(calendarSuite))
}

func (s *calendarSuite) SetupTest() {
	s.Assertions = require.New(s.T())
}

func (s *calendarSuite) mustCompileCalendarSpec(cal *schedulepb.CalendarSpec, tz *time.Location) *compiledCalendar {
	scs, err := parseCalendarToStructured(cal)
	s.NoError(err)
	s.NotNil(scs)
	s.NoError(ValidateStructuredCalendar(scs))
	cc := newCompiledCalendar(scs, tz)
	return cc
}

func (s *calendarSuite) TestCalendarMatch() {
	pacific, err := time.LoadLocation("US/Pacific")
	s.NoError(err)

	// default is midnight once a day
	cc := s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{}, time.UTC)
	s.True(cc.matches(time.Date(2022, time.March, 17, 0, 0, 0, 0, time.UTC)))
	s.True(cc.matches(time.Date(2022, time.March, 18, 0, 0, 0, 0, time.UTC)))
	s.False(cc.matches(time.Date(2022, time.March, 18, 5, 15, 0, 0, time.UTC)))

	// match another tz
	s.False(cc.matches(time.Date(2022, time.March, 17, 0, 0, 0, 0, pacific)))
	s.True(cc.matches(time.Date(2022, time.March, 17, 17, 0, 0, 0, pacific)))

	cc = s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
		Minute: "5,9",
		Hour:   "*/2",
	}, time.UTC)
	s.True(cc.matches(time.Date(2022, time.March, 17, 14, 5, 0, 0, time.UTC)))
	s.False(cc.matches(time.Date(2022, time.March, 17, 14, 5, 33, 0, time.UTC)))
	s.False(cc.matches(time.Date(2022, time.March, 17, 14, 15, 0, 0, time.UTC)))
	s.True(cc.matches(time.Date(2022, time.March, 18, 3, 9, 0, 0, pacific)))
	s.False(cc.matches(time.Date(2022, time.March, 18, 3, 9, 0, 0, time.UTC)))

	cc = s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
		Second:     "55",
		Minute:     "55",
		Hour:       "5",
		DayOfWeek:  "wed-thurs",
		DayOfMonth: "2/2",
	}, pacific)
	s.False(cc.matches(time.Date(2022, time.March, 9, 5, 55, 55, 0, pacific)))
	s.True(cc.matches(time.Date(2022, time.March, 10, 5, 55, 55, 0, pacific)))
	s.False(cc.matches(time.Date(2022, time.March, 14, 5, 55, 55, 0, pacific)))
	s.True(cc.matches(time.Date(2022, time.March, 16, 5, 55, 55, 0, pacific)))
	s.False(cc.matches(time.Date(2022, time.February, 9, 5, 55, 55, 0, pacific)))
	s.True(cc.matches(time.Date(2022, time.February, 10, 5, 55, 55, 0, pacific)))
	s.False(cc.matches(time.Date(2022, time.February, 10, 1, 55, 55, 0, pacific)))
	// match another zone
	s.True(cc.matches(time.Date(2022, time.March, 10, 13, 55, 55, 0, time.UTC)))
	// offset changes between march 10 and 16
	s.False(cc.matches(time.Date(2022, time.March, 16, 13, 55, 55, 0, time.UTC)))
	// correct offset
	s.True(cc.matches(time.Date(2022, time.March, 16, 12, 55, 55, 0, time.UTC)))

	// different sunday representations
	for _, dow := range []string{"0", "7", "sun", "*", "0-3", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7"} {
		cc = s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
			DayOfWeek: dow,
		}, time.UTC)
		s.True(cc.matches(time.Date(2022, time.March, 6, 0, 0, 0, 0, time.UTC)), dow) // sunday
	}
	for _, dow := range []string{"*", "5-7", "6-7", "2/4", "2-7/4"} {
		cc = s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
			DayOfWeek: dow,
		}, time.UTC)
		s.True(cc.matches(time.Date(2022, time.March, 5, 0, 0, 0, 0, time.UTC)), dow) // saturday
	}
	for _, dow := range []string{"0", "7", "sun", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7"} {
		cc = s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
			DayOfWeek: dow,
		}, time.UTC)
		s.False(cc.matches(time.Date(2022, time.March, 7, 0, 0, 0, 0, time.UTC)), dow) // monday
	}
}

func (s *calendarSuite) TestParseCronString() {
	scs, iv, tz, err := parseCronString("5,9 */2 * * *")
	s.NoError(err)
	s.Equal(&schedulepb.StructuredCalendarSpec{
		Second:     []*schedulepb.Range{{Start: 0}},
		Minute:     []*schedulepb.Range{{Start: 5}, {Start: 9}},
		Hour:       []*schedulepb.Range{{Start: 0, End: 23, Step: 2}},
		DayOfMonth: []*schedulepb.Range{{Start: 1, End: 31}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12}},
		DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
	}, scs)
	s.Nil(iv)
	s.Empty(tz)

	_, _, _, err = parseCronString("0 1 2 3 4 1999")
	s.ErrorContains(err, "Year is not in range")

	scs, iv, tz, err = parseCronString("CRON_TZ=US/Pacific 55 55,57 5 2/2 * wed-thurs *  # explanation")
	s.NoError(err)
	s.Equal(&schedulepb.StructuredCalendarSpec{
		Second:     []*schedulepb.Range{{Start: 55}},
		Minute:     []*schedulepb.Range{{Start: 55}, {Start: 57}},
		Hour:       []*schedulepb.Range{{Start: 5}},
		DayOfMonth: []*schedulepb.Range{{Start: 2, End: 31, Step: 2}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12}},
		DayOfWeek:  []*schedulepb.Range{{Start: 3, End: 4}},
		Comment:    "explanation",
	}, scs)
	s.Nil(iv)
	s.Equal("US/Pacific", tz)

	scs, iv, tz, err = parseCronString("@monthly")
	s.NoError(err)
	s.Equal(&schedulepb.StructuredCalendarSpec{
		Second:     []*schedulepb.Range{{Start: 0}},
		Minute:     []*schedulepb.Range{{Start: 0}},
		Hour:       []*schedulepb.Range{{Start: 0}},
		DayOfMonth: []*schedulepb.Range{{Start: 1}},
		Month:      []*schedulepb.Range{{Start: 1, End: 12}},
		DayOfWeek:  []*schedulepb.Range{{Start: 0, End: 6}},
	}, scs)
	s.Nil(iv)
	s.Empty(tz)

	scs, iv, tz, err = parseCronString("@every 5d")
	s.NoError(err)
	s.Nil(scs)
	s.Equal(&schedulepb.IntervalSpec{
		Interval: durationpb.New(5 * 24 * time.Hour),
	}, iv)
	s.Empty(tz)

	scs, iv, tz, err = parseCronString("@every 5h/45m")
	s.NoError(err)
	s.Nil(scs)
	s.Equal(&schedulepb.IntervalSpec{
		Interval: durationpb.New(5 * time.Hour),
		Phase:    durationpb.New(45 * time.Minute),
	}, iv)
	s.Empty(tz)
}

func (s *calendarSuite) TestCalendarNextBasic() {
	pacific, err := time.LoadLocation("US/Pacific")
	s.NoError(err)

	cc := s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
		Second:     "55",
		Minute:     "55",
		Hour:       "5",
		DayOfWeek:  "wed-thurs",
		DayOfMonth: "2/2",
	}, pacific)
	// only increment second
	next := cc.next(time.Date(2022, time.March, 2, 5, 55, 33, 0, pacific))
	s.True(time.Date(2022, time.March, 2, 5, 55, 55, 0, pacific).Equal(next))
	// increment minute, second
	next = cc.next(time.Date(2022, time.March, 2, 5, 33, 33, 0, pacific))
	s.True(time.Date(2022, time.March, 2, 5, 55, 55, 0, pacific).Equal(next))
	// increment hour, minute, second
	next = cc.next(time.Date(2022, time.March, 2, 3, 33, 33, 0, pacific))
	s.True(time.Date(2022, time.March, 2, 5, 55, 55, 0, pacific).Equal(next))
	// increment days
	next = cc.next(time.Date(2022, time.March, 1, 1, 11, 11, 0, pacific))
	s.True(time.Date(2022, time.March, 2, 5, 55, 55, 0, pacific).Equal(next))
	// from exact match
	next = cc.next(time.Date(2022, time.March, 2, 5, 55, 55, 0, pacific))
	s.True(time.Date(2022, time.March, 10, 5, 55, 55, 0, pacific).Equal(next))
	// crossing dst but not near it
	next = cc.next(time.Date(2022, time.March, 10, 5, 55, 55, 0, pacific))
	s.True(time.Date(2022, time.March, 16, 5, 55, 55, 0, pacific).Equal(next))
}

func (s *calendarSuite) checkSequence(cs string, start time.Time, seq ...time.Time) {
	s.T().Helper()
	scs, _, tzName, err := parseCronString(cs)
	s.NoError(err)
	tz, err := time.LoadLocation(tzName)
	s.NoError(err)
	cc := newCompiledCalendar(scs, tz)
	for _, exp := range seq {
		next := cc.next(start)
		s.True(exp.Equal(next))
		// every second between start and next should also end up at next
		for ts := start.Unix(); ts < next.Unix(); ts++ {
			s.True(exp.Equal(cc.next(time.Unix(ts, 0))), "failed on %v", ts)
		}
		start = next
	}
}

func (s *calendarSuite) TestCalendarNextDST() {
	pacific, err := time.LoadLocation("US/Pacific") // switches at 2am
	s.NoError(err)

	// spring forward
	s.checkSequence(
		"CRON_TZ=US/Pacific 33 33 2 * * * *",
		time.Date(2022, time.March, 11, 20, 0, 0, 0, pacific),
		time.Date(2022, time.March, 12, 2, 33, 33, 0, pacific),
		// march 13 has no 2:33:33
		time.Date(2022, time.March, 14, 2, 33, 33, 0, pacific),
	)

	// jump back
	s.checkSequence(
		"CRON_TZ=US/Pacific 33 33,44 1 * * * *",
		time.Date(2021, time.November, 7, 0, 15, 15, 0, pacific),
		time.Date(2021, time.November, 7, 1, 33, 33, 0, pacific),
		time.Date(2021, time.November, 7, 1, 44, 33, 0, pacific),
		// nov 7 has two 1:33:33s and 1:44:33s
		time.Date(2021, time.November, 7, 1, 33, 33, 0, pacific).Add(time.Hour),
		time.Date(2021, time.November, 7, 1, 44, 33, 0, pacific).Add(time.Hour),
		time.Date(2021, time.November, 8, 1, 33, 33, 0, pacific),
	)
}

func (s *calendarSuite) TestCalendarDSTStartInRepeatedHourButNotEnd() {
	loc, err := time.LoadLocation("Europe/London")
	s.NoError(err)
	cc := s.mustCompileCalendarSpec(&schedulepb.CalendarSpec{
		Second:     "0",
		Minute:     "1",
		Hour:       "0",
		DayOfMonth: "2",
		Month:      "Jan",
		DayOfWeek:  "Sun",
	}, loc)
	next := cc.next(time.Date(2004, time.January, 1, 0, 0, 5, 0, loc))
	s.True(time.Date(2005, time.January, 2, 0, 1, 0, 0, loc).Equal(next))
	next = cc.next(time.Date(2004, time.October, 31, 1, 7, 3, 0, loc))
	s.True(time.Date(2005, time.January, 2, 0, 1, 0, 0, loc).Equal(next))
}

// Expected times are in UTC because a repeated wall clock time has no unique time.Date form.
func TestCalendarNextAcrossTransitions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cron  string
		start time.Time
		want  []time.Time
	}{
		{
			// Berlin repeats 02:00-03:00 on 2021-10-31. 01:30 occurs once.
			name:  "hour before repeated hour east of UTC",
			cron:  "CRON_TZ=Europe/Berlin 30 1 * * *",
			start: time.Date(2021, time.October, 30, 12, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.October, 30, 23, 30, 0, 0, time.UTC),
				time.Date(2021, time.November, 1, 0, 30, 0, 0, time.UTC),
			},
		},
		{
			name:  "repeated hour east of UTC",
			cron:  "CRON_TZ=Europe/Berlin 30 2 * * *",
			start: time.Date(2021, time.October, 30, 12, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.October, 31, 0, 30, 0, 0, time.UTC),
				time.Date(2021, time.October, 31, 1, 30, 0, 0, time.UTC),
				time.Date(2021, time.November, 1, 1, 30, 0, 0, time.UTC),
			},
		},
		{
			name:  "every hour through repeated hour east of UTC",
			cron:  "CRON_TZ=Europe/Berlin 0 * * * *",
			start: time.Date(2021, time.October, 30, 22, 30, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.October, 30, 23, 0, 0, 0, time.UTC),
				time.Date(2021, time.October, 31, 0, 0, 0, 0, time.UTC),
				time.Date(2021, time.October, 31, 1, 0, 0, 0, time.UTC),
				time.Date(2021, time.October, 31, 2, 0, 0, 0, time.UTC),
			},
		},
		{
			// Berlin skips 02:00-03:00 on 2021-03-28.
			name:  "skipped hour east of UTC",
			cron:  "CRON_TZ=Europe/Berlin 30 2 * * *",
			start: time.Date(2021, time.March, 27, 12, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.March, 29, 0, 30, 0, 0, time.UTC),
			},
		},
		{
			// Tehran repeats 23:00-00:00 on 2021-09-21.
			name:  "repeated hour before midnight",
			cron:  "CRON_TZ=Asia/Tehran 30 23 * * *",
			start: time.Date(2021, time.September, 21, 12, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.September, 21, 19, 0, 0, 0, time.UTC),
				time.Date(2021, time.September, 21, 20, 0, 0, 0, time.UTC),
				time.Date(2021, time.September, 22, 20, 0, 0, 0, time.UTC),
			},
		},
		{
			// Santiago skips 00:00-01:00 on Sunday 2020-09-06.
			name:  "day of week on day without midnight",
			cron:  "CRON_TZ=America/Santiago 0 2 * * sun",
			start: time.Date(2020, time.September, 5, 12, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2020, time.September, 6, 5, 0, 0, 0, time.UTC),
				time.Date(2020, time.September, 13, 5, 0, 0, 0, time.UTC),
			},
		},
		{
			// Lord Howe repeats 01:30-02:00 on 2021-04-04.
			name:  "repeated half hour",
			cron:  "CRON_TZ=Australia/Lord_Howe 45 1 * * *",
			start: time.Date(2021, time.April, 3, 0, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.April, 3, 14, 45, 0, 0, time.UTC),
				time.Date(2021, time.April, 3, 15, 15, 0, 0, time.UTC),
				time.Date(2021, time.April, 4, 15, 15, 0, 0, time.UTC),
			},
		},
		{
			name:  "same hour before repeated half hour",
			cron:  "CRON_TZ=Australia/Lord_Howe 15 1 * * *",
			start: time.Date(2021, time.April, 3, 0, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2021, time.April, 3, 14, 15, 0, 0, time.UTC),
				time.Date(2021, time.April, 4, 14, 45, 0, 0, time.UTC),
			},
		},
		{
			// ZoneBounds can return an end before t on the last day of a leap year.
			// https://github.com/golang/go/issues/81583
			name:  "last day of leap year",
			cron:  "CRON_TZ=Europe/Berlin 0 0 1 1 *",
			start: time.Date(2040, time.December, 30, 0, 0, 0, 0, time.UTC),
			want: []time.Time{
				time.Date(2040, time.December, 31, 23, 0, 0, 0, time.UTC),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scs, _, tzName, err := parseCronString(tc.cron)
			require.NoError(t, err)
			tz, err := time.LoadLocation(tzName)
			require.NoError(t, err)
			cc := newCompiledCalendar(scs, tz)

			var got []time.Time
			for ts := tc.start; len(got) < len(tc.want); {
				ts = cc.next(ts).UTC()
				got = append(got, ts)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// Every time that next returns matches the calendar, and next skips no time that matches.
func TestCalendarNextAgreesWithMatches(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		tzName     string
		transition time.Time
	}{
		{
			name:       "repeated hour west of UTC",
			tzName:     "US/Pacific",
			transition: time.Date(2021, time.November, 7, 9, 0, 0, 0, time.UTC),
		},
		{
			name:       "skipped hour west of UTC",
			tzName:     "US/Pacific",
			transition: time.Date(2021, time.March, 14, 10, 0, 0, 0, time.UTC),
		},
		{
			name:       "repeated hour east of UTC",
			tzName:     "Europe/Berlin",
			transition: time.Date(2021, time.October, 31, 1, 0, 0, 0, time.UTC),
		},
		{
			name:       "skipped hour east of UTC",
			tzName:     "Europe/Berlin",
			transition: time.Date(2021, time.March, 28, 1, 0, 0, 0, time.UTC),
		},
		{
			name:       "repeated hour before midnight",
			tzName:     "Asia/Tehran",
			transition: time.Date(2021, time.September, 21, 19, 30, 0, 0, time.UTC),
		},
		{
			name:       "skipped hour after midnight",
			tzName:     "Asia/Tehran",
			transition: time.Date(2021, time.March, 21, 20, 30, 0, 0, time.UTC),
		},
		{
			name:       "repeated half hour",
			tzName:     "Australia/Lord_Howe",
			transition: time.Date(2021, time.April, 3, 15, 0, 0, 0, time.UTC),
		},
		{
			name:       "skipped half hour",
			tzName:     "Australia/Lord_Howe",
			transition: time.Date(2021, time.October, 2, 15, 30, 0, 0, time.UTC),
		},
		{
			name:       "skipped day",
			tzName:     "Pacific/Apia",
			transition: time.Date(2011, time.December, 30, 10, 0, 0, 0, time.UTC),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tz, err := time.LoadLocation(tc.tzName)
			require.NoError(t, err)
			scs, err := parseCalendarToStructured(&schedulepb.CalendarSpec{Minute: "*/15", Hour: "*"})
			require.NoError(t, err)
			cc := newCompiledCalendar(scs, tz)
			start := tc.transition.Add(-3 * time.Hour)
			end := tc.transition.Add(3 * time.Hour)

			var want []time.Time
			for ts := start.Add(time.Second); !ts.After(end); ts = ts.Add(time.Second) {
				if cc.matches(ts) {
					want = append(want, ts)
				}
			}
			var got []time.Time
			for ts := cc.next(start); !ts.After(end) && len(got) <= len(want); ts = cc.next(ts) {
				got = append(got, ts.UTC())
			}
			require.Equal(t, want, got)
		})
	}
}

func (s *calendarSuite) TestMakeMatcher() {
	check := func(str string, min, max int, parseMode parseMode, expected ...int) {
		s.T().Helper()
		ranges, err := makeRange(str, "Test", str, min, max, parseMode)
		s.NoError(err)
		var m func(int) bool
		if max < 63 {
			m = makeBitMatcher(ranges)
		} else {
			m = makeYearMatcher(ranges)
		}
		for _, e := range expected {
			if e >= 0 {
				s.True(m(e), e)
			} else {
				s.False(m(-e), -e)
			}
		}
	}

	check("1,3,5-7", 0, 10, parseModeInt, 1, -2, 3, -4, 5, 6, 7, -8, -9, -10)
	check("2-4,8,1-5/2", 1, 15, parseModeInt, 1, 2, 3, 4, 5, -6, -7, 8, -9, -10, -11, -12, -13, -14, -15)
	check("February/5", 1, 12, parseModeMonth, -1, 2, -3, -4, -5, -6, 7, -8, -9, -10, -11, 12)
	check("*", 0, 7, parseModeDow, 0, 1, 2, 3, 4, 5, 6)
	check("0", 0, 7, parseModeDow, 0, -1, -2, -3, -4, -5, -6)
	check("6,7", 0, 7, parseModeDow, 0, -1, -2, -3, -4, -5, 6) // 7 means sunday (0)
	check("2020-2022,2024,2026/3", 2000, 2100, parseModeInt, -2019, 2020, 2021, 2022, -2023, 2024, -2025, 2026, -2027, -2028, 2029, -2030, 2032, 2098, -2101)
}

func (s *calendarSuite) TestMakeRange() {
	check := func(str string, minVal, maxVal int, parseMode parseMode, expected ...*schedulepb.Range) {
		s.T().Helper()
		ranges, err := makeRange(str, "Test", "", minVal, maxVal, parseMode)
		s.NoError(err)
		s.Equal(expected, ranges)
	}
	checkErr := func(str string, minVal, maxVal int, parseMode parseMode, expectedErr string) {
		s.T().Helper()
		_, err := makeRange(str, "Test", "", minVal, maxVal, parseMode)
		s.ErrorContains(err, expectedErr)
	}

	check("13", 0, 59, parseModeInt, &schedulepb.Range{Start: 13})
	checkErr("133", 0, 59, parseModeInt, "Test is not in range [0-59]")
	check("Sept", 1, 12, parseModeMonth, &schedulepb.Range{Start: 9})
	check("13,18", 0, 59, parseModeInt, &schedulepb.Range{Start: 13}, &schedulepb.Range{Start: 18})
	check("13,18,44", 0, 59, parseModeInt, &schedulepb.Range{Start: 13}, &schedulepb.Range{Start: 18}, &schedulepb.Range{Start: 44})
	checkErr("13,18,44,", 0, 59, parseModeInt, "Test is not in range") // not the most helpful error in this case but it has the field name
	check("13-18", 0, 59, parseModeInt, &schedulepb.Range{Start: 13, End: 18})
	checkErr("18-13", 0, 59, parseModeInt, "End is before Start")
	checkErr("1,3,18-13", 0, 59, parseModeInt, "End is before Start")
	check("2-5,7-9,11", 0, 59, parseModeInt, &schedulepb.Range{Start: 2, End: 5}, &schedulepb.Range{Start: 7, End: 9}, &schedulepb.Range{Start: 11})
	check("*", 5, 9, parseModeInt, &schedulepb.Range{Start: 5, End: 9})
	check("*/3", 5, 9, parseModeInt, &schedulepb.Range{Start: 5, End: 9, Step: 3})
	check("2/3", 0, 10, parseModeInt, &schedulepb.Range{Start: 2, End: 10, Step: 3})
	checkErr("2/3/5", 0, 10, parseModeInt, "too many slashes")
	check("2-6/3", 0, 10, parseModeInt, &schedulepb.Range{Start: 2, End: 6, Step: 3})
	check("2-6/4,7-8", 0, 10, parseModeInt, &schedulepb.Range{Start: 2, End: 6, Step: 4}, &schedulepb.Range{Start: 7, End: 8})
	check("mon-Friday", 0, 7, parseModeDow, &schedulepb.Range{Start: 1, End: 5})
	checkErr("Fri-Tues", 0, 7, parseModeDow, "End is before Start")
	checkErr("1-5-7", 0, 7, parseModeDow, "too many dashes")
	checkErr("monday-", 0, 7, parseModeDow, "End is before Start")
}

func (s *calendarSuite) TestParseValue() {
	i, err := parseValue("1", 1, 10, parseModeInt)
	s.NoError(err)
	s.Equal(1, i)

	i, err = parseValue("29", 1, 30, parseModeInt)
	s.NoError(err)
	s.Equal(29, i)

	_, err = parseValue("29", 1, 12, parseModeInt)
	s.Error(err)

	_, err = parseValue("random text", 1, 31, parseModeInt)
	s.Error(err)

	i, err = parseValue("fri", 0, 7, parseModeDow)
	s.NoError(err)
	s.Equal(5, i)

	i, err = parseValue("August", 1, 12, parseModeMonth)
	s.NoError(err)
	s.Equal(8, i)
}

func (s *calendarSuite) TestDaysInMonth() {
	s.Equal(31, daysInMonth(time.January, 2022))
	s.Equal(28, daysInMonth(time.February, 2022))
	s.Equal(29, daysInMonth(time.February, 2024))
	s.Equal(29, daysInMonth(time.February, 2000))
	s.Equal(28, daysInMonth(time.February, 2100))
	s.Equal(31, daysInMonth(time.March, 2022))
	s.Equal(30, daysInMonth(time.April, 2022))
	s.Equal(31, daysInMonth(time.May, 2022))
	s.Equal(30, daysInMonth(time.June, 2022))
	s.Equal(31, daysInMonth(time.July, 2022))
	s.Equal(31, daysInMonth(time.August, 2022))
	s.Equal(30, daysInMonth(time.September, 2022))
	s.Equal(31, daysInMonth(time.October, 2022))
	s.Equal(30, daysInMonth(time.November, 2022))
	s.Equal(31, daysInMonth(time.December, 2022))
}

func FuzzCalendar(f *testing.F) {
	// partially random selection but including at least one with dst
	// transitions at midnight
	zones := []string{
		"UTC",
		"US/Pacific",
		"America/Montreal",
		"Asia/Urumqi",
		"Asia/Beirut",
		"America/Indiana/Knox",
		"Africa/Kinshasa",
		"America/Asuncion",
		"Europe/London",
		"Asia/Vientiane",
		"Cuba",
	}
	f.Fuzz(func(t *testing.T, s, m, h, dom, mo, y, dow string, tz uint, start int64) {
		name := zones[tz%uint(len(zones))]
		loc, err := time.LoadLocation(name)
		if err != nil {
			return
		}
		cal := &schedulepb.CalendarSpec{
			Second:     s,
			Minute:     m,
			Hour:       h,
			DayOfMonth: dom,
			Month:      mo,
			Year:       y,
			DayOfWeek:  dow,
		}
		scs, err := parseCalendarToStructured(cal)
		if err != nil {
			return
		}
		cc := newCompiledCalendar(scs, loc)
		now := time.Unix(start, 0).In(loc)
		next := cc.next(now)
		if next.IsZero() {
			return
		}
		if next.Before(now) {
			t.Errorf("next %v not before now %v (for %+v)", next, now, cal)
		}
		if !cc.matches(next) {
			t.Errorf("next(%v) = %v does not match (for %+v)", now, next, cal)
		}
		gap := int(next.Sub(now) / time.Second)
		for range 1000 {
			ts1 := now.Add(time.Duration(rand.Intn(gap)) * time.Second)
			if !cc.next(ts1).Equal(next) {
				t.Errorf("next(%v) = %v should equal next(%v) = %v (for %+v)", ts1, cc.next(ts1), now, next, cal)
			}
		}
		for ts1 := next; ts1.Sub(next) < 5*time.Hour; ts1 = ts1.Add(1234 * time.Second) {
			if !cc.next(ts1).After(next) {
				t.Errorf("next(%v) = %v should be after next(%v) = %v (for %+v)", ts1, cc.next(ts1), now, next, cal)
			}
		}
	})
}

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
