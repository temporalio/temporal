package spec

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestStrictAdmission(t *testing.T) {
	for _, tc := range []struct {
		path string
		s    *schedulepb.ScheduleSpec
	}{
		{"spec", nil}, {"spec", &schedulepb.ScheduleSpec{}},
		{"calendar[0]", &schedulepb.ScheduleSpec{Calendar: []*schedulepb.CalendarSpec{nil}}},
		{
			"cronString[1]",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@daily", "0 0 31 feb *"},
			},
		},
		{
			"calendar[0]",
			&schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{DayOfMonth: "29",
					Month: "Feb",
					Year:  "2100"}},
			},
		},
		{
			"structuredCalendar[0].second",
			&schedulepb.ScheduleSpec{
				StructuredCalendar: []*schedulepb.StructuredCalendarSpec{{}},
			},
		},
		{
			"excludeStructuredCalendar[0]",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@daily"},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{
					{Hour: []*schedulepb.Range{{Start: 24}}},
				},
			},
		},
		{
			"excludeCalendar[0]",
			&schedulepb.ScheduleSpec{
				CronString:      []string{"@daily"},
				ExcludeCalendar: []*schedulepb.CalendarSpec{nil}, //nolint:staticcheck // Test legacy input.
			},
		},
		{"interval[0]", &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{nil}}},
		{"cronString[0]", &schedulepb.ScheduleSpec{CronString: []string{"*/4294967296 * * * *"}}},
		{
			"jitter",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@daily"},
				Jitter:     durationpb.New(-time.Second),
			},
		},
		{
			"endTime",
			&schedulepb.ScheduleSpec{
				CronString: []string{"@daily"},
				StartTime:  &timestamppb.Timestamp{Seconds: 2},
				EndTime:    &timestamppb.Timestamp{Seconds: 1},
			},
		},
	} {
		e := VerifySpec(tc.s)
		var field *SpecError
		if !errors.Is(e, ErrInvalidSpec) || !errors.As(e, &field) || field.Path != tc.path {
			t.Errorf("want %s, got %v", tc.path, e)
		}
	}
}

func TestBorrowedSpec(t *testing.T) {
	s := &schedulepb.ScheduleSpec{
		CronString: []string{"0 9 * * MON # Keep me", "0 9 * * MON # Keep me"},
		Calendar:   []*schedulepb.CalendarSpec{{Month: "Feb", DayOfMonth: "29", Year: "2024"}},
	}
	before := proto.CloneOf(s)
	cs, err := Compile(s)
	if err != nil {
		t.Fatal(err)
	}
	if cs.Original() != s || !proto.Equal(before, s) {
		t.Fatal("borrowed input changed")
	}
	CleanSpec(cs.CanonicalForm())
	if !proto.Equal(before, s) {
		t.Fatal("canonical view aliases original")
	}
	_, err = cs.VerifyAfter("", time.Date(2101, 1, 1, 0, 0, 0, 0, time.UTC))
	if !errors.Is(err, ErrNoMatch) || errors.Is(err, ErrInvalidSpec) {
		t.Fatal(err)
	}
}

func TestDocumentRoundTrip(t *testing.T) {
	raw := " \n" + `{ "cron_string": ["@daily # X", "@daily # X"], "timezoneName":"UTC" }` + "\n"
	d, err := CompileJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.VerifyAfter("", time.Unix(1, 0)); err != nil || d.Source() != raw {
		t.Fatalf("%q %v", d.Source(), err)
	}
}

func TestFractionalStart(t *testing.T) {
	s := &schedulepb.ScheduleSpec{
		CronString: []string{"@every 1s"},
		StartTime:  timestamppb.New(time.Unix(10, 1)),
	}
	cs, e := Compile(s)
	if e != nil {
		t.Fatal(e)
	}
	r, e := cs.VerifyAfter("", time.Unix(0, 0))
	if e != nil || r.Nominal.Unix() != 11 {
		t.Fatal(r, e)
	}
}

func TestPlannerOwnership(t *testing.T) {
	a := &schedulepb.ScheduleSpec{CronString: []string{"@daily"}}
	b := &schedulepb.ScheduleSpec{CronString: []string{"@hourly"}}
	now := time.Unix(1, 0)
	for _, borrow := range []bool{true, false} {
		build := NewPlanner
		if borrow {
			build = NewBorrowedPlanner
		}
		p, e := build(a, "", now)
		if e != nil {
			t.Fatal(e)
		}
		if (p.spec.Original() == a) != borrow {
			t.Fatal("wrong initial ownership")
		}
		if e = p.Update(b, now); e != nil {
			t.Fatal(e)
		}
		if (p.spec.Original() == b) != borrow {
			t.Fatal("wrong ownership after update")
		}
	}
}

// RFC 0001 relies on presence of the Schedule.spec message. Repeated
// calendar fields have no independent presence once decoded.
func TestEmptySpecWireForms(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  *schedulepb.ScheduleSpec
	}{
		{`{}`, nil},
		{`{"spec":null}`, nil},
		{`{"spec":{}}`, &schedulepb.ScheduleSpec{}},
		{`{"spec":{"calendar":[]}}`, &schedulepb.ScheduleSpec{}},
		{`{"spec":{"calendar":[{}]}}`, &schedulepb.ScheduleSpec{Calendar: []*schedulepb.CalendarSpec{{}}}},
	} {
		var in, out schedulepb.Schedule
		if err := protojson.Unmarshal([]byte(tc.input), &in); err != nil {
			t.Fatal(err)
		}
		b, err := proto.Marshal(&in)
		if err != nil {
			t.Fatal(err)
		}
		if err := proto.Unmarshal(b, &out); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(out.Spec, tc.want) {
			t.Fatalf("%s decoded to %#v, want %#v", tc.input, out.Spec, tc.want)
		}
	}
}

func TestEmptyCalendarEntryStillMatchesMidnight(t *testing.T) {
	cs, err := Compile(&schedulepb.ScheduleSpec{Calendar: []*schedulepb.CalendarSpec{{}}})
	if err != nil {
		t.Fatal(err)
	}
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r, err := cs.GetNextTime("", after)
	if err != nil || !r.Next.Equal(after.Add(24*time.Hour)) {
		t.Fatalf("next %v, error %v", r.Next, err)
	}
}

func TestPortableCanonicalZone(t *testing.T) {
	input := &schedulepb.ScheduleSpec{CronString: []string{
		"TZ=America/New_York @every 5s",
		"CRON_TZ=America/New_York 0 0 * * *",
	}}
	p, err := (CompileOptions{PortableZones: true}).Compile(input)
	if err != nil {
		t.Fatal(err)
	}
	view, _, err := p.CanonicalView()
	if err != nil {
		t.Fatal(err)
	}
	if view.TimezoneName != "America/New_York" || len(view.Interval) != 1 || input.TimezoneName != "" {
		t.Fatalf("incorrect projection %v or mutated input %v", view, input)
	}
}

func TestBuilderNamedZones(t *testing.T) {
	b := NewSpecBuilder(func() int { return 0 }, func() int { return 0 })
	const name = "America/New_York"
	now := time.Now()
	first, err := b.zones.load(name, now)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			cs, err := b.NewCompiledSpec(
				&schedulepb.ScheduleSpec{CronString: []string{"@daily"}, TimezoneName: name},
			)
			if err != nil || cs.tz != first {
				t.Errorf("zone not reused: %v", err)
			}
		})
	}
	wg.Wait()
	_, err = b.NewCompiledSpec(&schedulepb.ScheduleSpec{
		CronString:   []string{"@daily"},
		TimezoneName: name,
		TimezoneData: []byte("invalid"),
	})
	if err == nil {
		t.Fatal("named cache masked bad custom zone")
	}
	newer, err := b.zones.load(name, now.Add(24*time.Hour))
	if err != nil || newer == first {
		t.Fatal("failed to refresh expired entry", err)
	}
	for i := range zoneCapacity + 1 {
		if _, err := b.zones.load("../"+strconv.Itoa(i), now); err == nil {
			t.Fatal("unexpected zone")
		}
	}
	if len(b.zones.entries) > zoneCapacity {
		t.Fatal("unbounded cache")
	}
}
