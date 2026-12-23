package spec

import (
	"testing"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCalendarFold(t *testing.T) {
	s := &schedulepb.ScheduleSpec{TimezoneName: "America/New_York", CronString: []string{"30 1 * * *"}}
	start := time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		mode            FoldPolicy
		before, between int
	}{
		{FoldBoth, 30, 90}, {FoldEarlier, 30, 1530}, {FoldLater, 90, 90}, {FoldSkip, 1530, 1530},
	} {
		p, err := CompileWithFold(s, c.mode)
		if err != nil {
			t.Fatal(err)
		}
		for cursor, want := range map[int]int{0: c.before, 45: c.between} {
			got, err := p.GetNextTime("", start.Add(time.Duration(cursor)*time.Minute))
			if err != nil || !got.Next.Equal(start.Add(time.Duration(want)*time.Minute)) {
				t.Fatalf("policy %v after +%d: %v %v", c.mode, cursor, got, err)
			}
		}
	}
	if _, err := CompileWithFold(s, 255); err == nil {
		t.Fatal("unknown policy")
	}
}

func TestGapWindow(t *testing.T) {
	start := time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC)
	spec := &schedulepb.ScheduleSpec{
		TimezoneName: "America/New_York",
		CronString:   []string{"15,45 2 * * *", "15 3 * * *", "45 1 * * *"},
		EndTime:      timestamppb.New(start.Add(2 * time.Hour)),
	}
	for mode, minutes := range map[GapPolicy][]int{
		GapSkip:          {45, 75},
		GapShiftForward:  {45, 75, 105},
		GapShiftBackward: {15, 45, 75},
		GapNextValid:     {45, 60, 75},
	} {
		p, err := CompileWithDST(spec, FoldEarlier, mode)
		if err != nil {
			t.Fatal(err)
		}
		after := start
		for _, m := range minutes {
			want := start.Add(time.Duration(m) * time.Minute)
			got, err := p.GetNextTime("", after)
			one, e := p.GetNextTime("", after.Add(time.Millisecond))
			if err != nil || e != nil || !got.Next.Equal(want) || !one.Next.Equal(want) {
				t.Fatalf("%v want %v got %v %v %v %v", mode, want, got, one, err, e)
			}
			after = got.Next
		}
		if r, err := p.GetNextTime("", after); err != nil || !r.Next.IsZero() {
			t.Fatalf("end %v %v", r, err)
		}
	}
	if _, err := CompileWithDST(spec, FoldBoth, 255); err == nil {
		t.Fatal("unknown gap")
	}
}

func TestGapResolvedBeforeExclusionAndJitter(t *testing.T) {
	start := time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC)
	cal := &schedulepb.CalendarSpec{Hour: "2", Minute: "30"}
	spec := &schedulepb.ScheduleSpec{
		TimezoneName:    "America/New_York",
		Calendar:        []*schedulepb.CalendarSpec{cal},
		ExcludeCalendar: []*schedulepb.CalendarSpec{cal}, //nolint:staticcheck // Test legacy input.
		StartTime:       timestamppb.New(start),
	}
	for _, jitter := range []time.Duration{0, 48 * time.Hour} {
		spec.Jitter = durationpb.New(jitter)
		p, err := CompileWithDST(spec, FoldBoth, GapShiftForward)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p.GetNextTime("seed", start.Add(-time.Hour))
		if err != nil || !r.Nominal.Equal(start.Add(30*time.Minute)) ||
			!r.Next.Before(start.Add(23*time.Hour+30*time.Minute)) {
			t.Fatalf("%v %v", r, err)
		}
	}
}
