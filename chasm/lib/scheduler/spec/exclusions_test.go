package spec

import (
	"fmt"
	"testing"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestExclusionIndex(t *testing.T) {
	s := &schedulepb.ScheduleSpec{CronString: []string{"@hourly"}, TimezoneName: "Europe/Berlin"}
	for i := range 137 {
		s.ExcludeCalendar = append( //nolint:staticcheck // Test legacy input.
			s.ExcludeCalendar, //nolint:staticcheck // Test legacy input.
			&schedulepb.CalendarSpec{
				Hour:   fmt.Sprint(i % 24),
				Minute: fmt.Sprint(i / 24),
				Second: "*",
				Year:   fmt.Sprint(2026 + i%3),
			},
		)
	}
	cs, err := Compile(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(cs.blocks) != 3 {
		t.Fatal(len(cs.blocks))
	}
	slow := *cs
	slow.blocks = nil
	for i := range 1440 {
		for y := 2026; y <= 2028; y++ {
			a := time.Date(y, 10, 25, 0, i, 17, 0, time.UTC)
			if cs.excluded(a) != slow.excluded(a) {
				t.Fatal(a)
			}
		}
	}
}

func TestYearSkipPreservesIterationPolicy(t *testing.T) {
	spec := &schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
			{Year: "2026-2099", Hour: "*", Minute: "*", Second: "*"},
		},
	}
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, limit := range []int{0, 10} {
		builder := NewSpecBuilder(func() int { return 3 }, func() int { return limit })
		cs, err := builder.NewCompiledSpec(spec)
		if err != nil {
			t.Fatal(err)
		}
		got, err := cs.GetNextTime("", after)
		if !got.ComputeLimitWarning {
			t.Fatal("missing warning")
		}
		if limit > 0 {
			if err != ErrComputeLimitExceeded {
				t.Fatalf("expected configured limit, got %v", err)
			}
		} else if err != nil || !got.Next.Equal(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("got %v, %v", got, err)
		}
	}
}

func TestDenseExclusionEndBeforeLimit(t *testing.T) {
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, seconds := range []int{2, 3, 4, 5} {
		builder := NewSpecBuilder(func() int { return 3 }, func() int { return 5 })
		p, err := builder.NewCompiledSpec(&schedulepb.ScheduleSpec{
			CronString: []string{"@every 1s"},
			ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
				{Year: "2026", Hour: "*", Minute: "*", Second: "*"},
			},
			EndTime: timestamppb.New(
				after.Add(time.Duration(seconds)*time.Second + time.Millisecond),
			),
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := p.GetNextTime("", after)
		var wantErr error
		if seconds == 5 {
			wantErr = ErrComputeLimitExceeded
		}
		if err != wantErr || !got.Next.IsZero() || got.ComputeLimitWarning != (seconds >= 3) {
			t.Fatalf("end at %ds: %v %v", seconds, got, err)
		}
	}
}

// Compare against an unoptimized walk around both the warning and hard cap.
func TestSplitExclusionBoundaries(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, end := range []int{2, 3, 4, 5, 6} {
		for _, limit := range []int{0, 5} {
			p, err := NewSpecBuilder(
				func() int { return 3 },
				func() int { return limit },
			).NewCompiledSpec(&schedulepb.ScheduleSpec{
				CronString: []string{"@every 1s"},
				EndTime:    timestamppb.New(start.Add(time.Duration(end)*time.Second + 500*time.Millisecond)),
				ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
					{Second: "0-30", Minute: "*", Hour: "*", Year: "2026"},
					{Second: "30-59", Minute: "*", Hour: "*", Year: "2026"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			slow := *p
			slow.fullDays = nil
			slow.denseUTC = false
			want, e := slow.GetNextTime("", start)
			got, err := p.GetNextTime("", start)
			if got != want || err != e {
				t.Fatalf("end=%d limit=%d: %v %v want %v %v", end, limit, got, err, want, e)
			}
		}
	}
}
