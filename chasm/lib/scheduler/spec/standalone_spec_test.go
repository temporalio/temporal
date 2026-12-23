package spec

import (
	"errors"
	"fmt"
	"strings"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Compatibility fixtures exercise parsing and validation before compilation.
// The standalone builder validates raw input more strictly than the server.
// Keep it test-only so both server calculators share one admission path.
type SpecBuilder struct {
	portableZones  bool
	zones          *zoneCache
	warnIterations func() int
	maxIterations  func() int
}

// testPlan supplies the fixture builder's dynamic limits and validation
// metadata without adding mutable policy to the server's compiled plan.
type testPlan struct {
	CompiledSpec
	portableZones  bool
	fullyExcluded  bool
	warnIterations func() int
	maxIterations  func() int
}

func (cs *testPlan) GetNextTime(seed string, after time.Time) (GetNextTimeResult, error) {
	limits := Limits{Warn: cs.warnIterations(), Max: cs.maxIterations()}
	return cs.CompiledSpec.GetNextTime(seed, after, limits)
}

func (cs *testPlan) rawNextTime(after time.Time) time.Time {
	return cs.raw(nil, after)
}

func NewSpecBuilder(warnIterations, maxIterations func() int) *SpecBuilder {
	return &SpecBuilder{zones: &zoneCache{}, warnIterations: warnIterations, maxIterations: maxIterations}
}

// Compile borrows an immutable input. Callers must not mutate it while the
// plan is in use. Only CanonicalForm and DuplicatesRemoved request normalization.
func Compile(spec *schedulepb.ScheduleSpec) (*testPlan, error) {
	return CompileWithDST(spec, FoldBoth, GapSkip)
}

func compileBorrowed(spec *schedulepb.ScheduleSpec, portable bool) (*testPlan, error) {
	// One-shot callers have no builder to reuse. Avoid a throwaway cache.
	b := SpecBuilder{
		portableZones:  portable,
		warnIterations: func() int { return 0 },
		maxIterations:  func() int { return 0 },
	}
	return b.NewCompiledSpec(spec)
}

func (b *SpecBuilder) NewCompiledSpec(spec *schedulepb.ScheduleSpec) (*testPlan, error) {
	return b.compileInput(spec)
}

// Original returns the original borrowed input. Treat it as read-only, just
// like the argument to Compile. Use CompileJSON for owned immutable text.
func (cs *testPlan) Original() *schedulepb.ScheduleSpec { return cs.spec }

// CleanSpec sets default values in ranges.
func CleanSpec(spec *schedulepb.ScheduleSpec) {
	for _, structured := range spec.GetStructuredCalendar() {
		cleanCalendar(structured)
	}
	for _, structured := range spec.GetExcludeStructuredCalendar() {
		cleanCalendar(structured)
	}
}

func cleanCalendar(structured *schedulepb.StructuredCalendarSpec) {
	cleanRanges := func(ranges []*schedulepb.Range) {
		for _, r := range ranges {
			if r.End < r.Start {
				r.End = r.Start
			}
			if r.Step == 0 {
				r.Step = 1
			}
		}
	}
	cleanRanges(structured.Second)
	cleanRanges(structured.Minute)
	cleanRanges(structured.Hour)
	cleanRanges(structured.DayOfMonth)
	cleanRanges(structured.Month)
	cleanRanges(structured.Year)
	cleanRanges(structured.DayOfWeek)
}

//revive:disable-next-line:cognitive-complexity
func canonicalizeSpec(
	spec *schedulepb.ScheduleSpec,
) (canonical *schedulepb.ScheduleSpec, duplicatesRemoved int, err error) {
	return canonicalizeWithZones(spec, false)
}

//revive:disable-next-line:cognitive-complexity
func canonicalizeWithZones(
	spec *schedulepb.ScheduleSpec,
	portable bool,
) (*schedulepb.ScheduleSpec, int, error) {
	// make copy so we can change some fields
	spec = proto.CloneOf(spec)

	// parse CalendarSpecs to StructuredCalendarSpecs
	for _, cal := range spec.Calendar {
		structured, err := parseCalendarToStructured(cal)
		if err != nil {
			return nil, 0, err
		}
		spec.StructuredCalendar = append(spec.StructuredCalendar, structured)
	}
	spec.Calendar = nil

	// parse ExcludeCalendars
	for _, cal := range spec.ExcludeCalendar { //nolint:staticcheck // Test legacy input.
		structured, err := parseCalendarToStructured(cal)
		if err != nil {
			return nil, 0, err
		}
		spec.ExcludeStructuredCalendar = append(spec.ExcludeStructuredCalendar, structured)
	}
	spec.ExcludeCalendar = nil //nolint:staticcheck // Test legacy input.

	// parse CronStrings
	const unset = "__unset__"
	cronTZ := unset
	for _, cs := range spec.CronString {
		structured, interval, tz, err := parseCronWithZones(cs, portable)
		if err != nil {
			return nil, 0, err
		}
		if cronTZ != unset && tz != cronTZ {
			// all cron strings must agree on timezone (whether present or not)
			return nil, 0, errConflictingTimezoneNames
		}
		cronTZ = tz
		if structured != nil {
			spec.StructuredCalendar = append(spec.StructuredCalendar, structured)
		}
		if interval != nil {
			spec.Interval = append(spec.Interval, interval)
		}
	}
	spec.CronString = nil

	// if we have cron string(s), copy the timezone to spec, checking for conflict first.
	// if cron string timezone is empty string, don't copy, let the one in spec be used.
	if cronTZ != unset && cronTZ != "" {
		if spec.TimezoneName != "" && spec.TimezoneName != cronTZ || spec.TimezoneData != nil {
			return nil, 0, errConflictingTimezoneNames
		} else if spec.TimezoneName == "" {
			spec.TimezoneName = cronTZ
		}
	}

	// validate structured calendar
	for _, structured := range spec.StructuredCalendar {
		if err := ValidateStructuredCalendar(structured); err != nil {
			return nil, 0, err
		}
	}

	// validate intervals
	for _, interval := range spec.Interval {
		if err := validateInterval(interval); err != nil {
			return nil, 0, err
		}
	}

	var err error
	var removedCalendars, removedExcludes, removedIntervals int
	spec.StructuredCalendar, removedCalendars, err = dedupeCalendars(spec.GetStructuredCalendar())
	if err != nil {
		return nil, 0, err
	}
	spec.ExcludeStructuredCalendar, removedExcludes, err = dedupeCalendars(spec.GetExcludeStructuredCalendar())
	if err != nil {
		return nil, 0, err
	}
	spec.Interval, removedIntervals, err = dedupeIntervals(spec.GetInterval())
	if err != nil {
		return nil, 0, err
	}

	return spec, removedCalendars + removedExcludes + removedIntervals, nil
}

// dedupeCalendars treats entries as duplicates when they match after range defaults are filled in.
func dedupeCalendars(
	cals []*schedulepb.StructuredCalendarSpec,
) ([]*schedulepb.StructuredCalendarSpec, int, error) {
	normalize := func(cal *schedulepb.StructuredCalendarSpec) proto.Message {
		cal = proto.CloneOf(cal)
		cleanCalendar(cal)
		return cal
	}
	return dedupe(cals, normalize)
}

func dedupeIntervals(intervals []*schedulepb.IntervalSpec) ([]*schedulepb.IntervalSpec, int, error) {
	identity := func(iv *schedulepb.IntervalSpec) proto.Message { return iv }
	return dedupe(intervals, identity)
}

// dedupe keeps the first of the items whose normalized forms are equal, in order.
func dedupe[T proto.Message](items []T, normalize func(T) proto.Message) ([]T, int, error) {
	if len(items) < 2 {
		return items, 0, nil
	}
	kept := make([]T, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		key, err := proto.MarshalOptions{Deterministic: true}.Marshal(normalize(item))
		if err != nil {
			return nil, 0, err
		}
		if _, ok := seen[string(key)]; ok {
			continue
		}
		seen[string(key)] = struct{}{}
		kept = append(kept, item)
	}
	return kept, len(items) - len(kept), nil
}

// ValidateStructuredCalendar checks that every range is within its field's bounds.
func ValidateStructuredCalendar(scs *schedulepb.StructuredCalendarSpec) error {
	if scs == nil {
		return errors.New("nil structured calendar")
	}
	var errs []string

	checkRanges := func(ranges []*schedulepb.Range, field string, minVal, maxVal int32) {
		for _, r := range ranges {
			if r == nil { // shouldn't happen
				errs = append(errs, "range is nil")
				continue
			}
			if r.Start < minVal || r.Start > maxVal {
				errs = append(errs, fmt.Sprintf("%s Start is not in range [%d-%d]", field, minVal, maxVal))
			}
			if r.End != 0 && (r.End < r.Start || r.End > maxVal) {
				errs = append(
					errs,
					fmt.Sprintf("%s End is before Start or not in range [%d-%d]", field, minVal, maxVal),
				)
			}
			if r.Step < 0 {
				errs = append(errs, fmt.Sprintf("%s has invalid Step", field))
			}
		}
	}

	checkRanges(scs.Second, "Second", 0, 59)
	checkRanges(scs.Minute, "Minute", 0, 59)
	checkRanges(scs.Hour, "Hour", 0, 23)
	checkRanges(scs.DayOfMonth, "DayOfMonth", 1, 31)
	checkRanges(scs.Month, "Month", 1, 12)
	checkRanges(scs.Year, "Year", minCalendarYear, maxCalendarYear)
	checkRanges(scs.DayOfWeek, "DayOfWeek", 0, 6)

	if len(scs.Comment) > maxCommentLen {
		errs = append(errs, "comment is too long")
	}

	if len(errs) > 0 {
		return errors.New("invalid calendar spec: " + strings.Join(errs, ", "))
	}
	return nil
}

func validateInterval(i *schedulepb.IntervalSpec) error {
	if i == nil {
		return errors.New("interval is nil")
	}
	// TODO: use timestamp.ValidateAndCapProtoDuration after switching to state machine based implementation.
	// 	Not adding it to workflow based implementation to avoid potential non-determinism errors.
	iv, phase := i.Interval.AsDuration(), i.Phase.AsDuration()
	if iv < time.Second {
		return errors.New("interval is too small")
	} else if phase < 0 {
		return errors.New("phase is negative")
	} else if phase >= iv {
		return errors.New("phase cannot be greater than Interval")
	}
	return nil
}

func (b *SpecBuilder) loadTimezone(spec *schedulepb.ScheduleSpec) (*time.Location, error) {
	if spec.TimezoneData != nil {
		return time.LoadLocationFromTZData(spec.TimezoneName, spec.TimezoneData)
	}

	if b.zones == nil || spec.TimezoneName == "" || spec.TimezoneName == "UTC" ||
		spec.TimezoneName == "Local" {
		return time.LoadLocation(spec.TimezoneName)
	}
	return b.zones.load(spec.TimezoneName, time.Now())
}

// CanonicalView is an explicit compatibility export. It never modifies the input.
func (cs *testPlan) CanonicalView() (*schedulepb.ScheduleSpec, int, error) {
	return canonicalizeWithZones(cs.spec, cs.portableZones)
}

// CanonicalForm is retained for compatibility. Prefer Original for user-facing data.
func (cs *testPlan) CanonicalForm() *schedulepb.ScheduleSpec {
	s, _, _ := cs.CanonicalView()
	return s
}

// DuplicatesRemoved returns the count the legacy exporter would remove.
func (cs *testPlan) DuplicatesRemoved() int { _, n, _ := cs.CanonicalView(); return n }

var ErrInvalidSpec = errors.New("invalid schedule spec")
var ErrNoMatch = errors.New("no matching nominal time after cursor")

// SpecError identifies the customer's field before expansion or merging.
type SpecError struct {
	Path  string
	Cause error
}

func (e *SpecError) Error() string        { return e.Path + ": " + e.Cause.Error() }
func (e *SpecError) Unwrap() error        { return e.Cause }
func (e *SpecError) Is(target error) bool { return target == ErrInvalidSpec }
func invalid(path, msg string) error      { return &SpecError{path, errors.New(msg)} }

// VerifySpec checks the complete input, including each exclusion. It does
// not require a still-active schedule. Use VerifyAfter to require a witness.
func VerifySpec(s *schedulepb.ScheduleSpec) error { _, err := Compile(s); return err }
func (cs *testPlan) VerifyAfter(seed string, after time.Time) (GetNextTimeResult, error) {
	if cs.fullyExcluded {
		return GetNextTimeResult{}, ErrNoMatch
	}
	r, err := cs.GetNextTime(seed, after)
	if err == nil && r.Next.IsZero() {
		err = ErrNoMatch
	}
	return r, err
}

func validDuration(d *durationpb.Duration) bool {
	return d == nil ||
		d.CheckValid() == nil && d.AsDuration() >= 0 && durationpb.New(d.AsDuration()).Seconds == d.Seconds &&
			durationpb.New(d.AsDuration()).Nanos == d.Nanos
}

func checkEnvelope(s *schedulepb.ScheduleSpec) error {
	if s == nil {
		return invalid("spec", "missing spec")
	}
	if len(s.CronString)+len(s.Interval)+len(s.Calendar)+len(s.StructuredCalendar) == 0 {
		return invalid("spec", "no inclusion rule")
	}
	if s.StartTime != nil && !s.StartTime.IsValid() {
		return invalid("startTime", "invalid timestamp")
	}
	if s.EndTime != nil && !s.EndTime.IsValid() {
		return invalid("endTime", "invalid timestamp")
	}
	if s.StartTime != nil && s.EndTime != nil && s.StartTime.AsTime().After(s.EndTime.AsTime()) {
		return invalid("endTime", "before startTime")
	}
	if !validDuration(s.Jitter) {
		return invalid("jitter", "invalid or negative duration")
	}
	return nil
}

func checkedCalendar(c *schedulepb.StructuredCalendarSpec, path string) (*compiledCalendar, error) {
	if c == nil {
		return nil, invalid(path, "nil calendar")
	}
	if err := ValidateStructuredCalendar(c); err != nil {
		return nil, &SpecError{path, err}
	}
	for _, f := range []struct {
		name   string
		ranges []*schedulepb.Range
	}{
		{"second", c.Second},
		{"minute", c.Minute},
		{"hour", c.Hour},
		{"dayOfMonth", c.DayOfMonth},
		{"month", c.Month},
		{"dayOfWeek", c.DayOfWeek},
	} {
		if len(f.ranges) == 0 {
			return nil, invalid(path+"."+f.name, "at least one range required")
		}
	}
	cc := newCompiledCalendar(c, time.UTC)
	// Check civil feasibility independently of today's date and timezone gaps.
	// The explicit-year domain covers every leap/weekday combination.
	for year := minCalendarYear; year <= maxCalendarYear; year++ {
		if !cc.years.matches(year) {
			continue
		}
		for m := 1; m <= 12; m++ {
			if !cc.month.has(m) {
				continue
			}
			for d := 1; d <= daysInMonth(time.Month(m), year); d++ {
				if cc.dayOfMonth.has(d) &&
					cc.dayOfWeek.has(int(time.Date(year, time.Month(m), d, 0, 0, 0, 0, time.UTC).Weekday())) {
					return cc, nil
				}
			}
		}
	}
	return nil, invalid(path, "calendar has no possible civil date")
}

// compileInput reads each customer rule directly. Only the execution plan is
// merged. The original proto is never rewritten, cleaned, cloned or deduped.
//
//revive:disable-next-line:cyclomatic
func (b *SpecBuilder) compileInput(s *schedulepb.ScheduleSpec) (*testPlan, error) {
	if err := checkEnvelope(s); err != nil {
		return nil, err
	}
	cs := &testPlan{
		CompiledSpec:   CompiledSpec{spec: s},
		portableZones:  b.portableZones,
		warnIterations: b.warnIterations,
		maxIterations:  b.maxIterations,
	}
	var metadata []*schedulepb.StructuredCalendarSpec
	add := func(c *schedulepb.StructuredCalendarSpec, path string, exclude bool) error {
		cc, e := checkedCalendar(c, path)
		if e != nil {
			return e
		}
		if exclude {
			cs.excludes = append(cs.excludes, cc)
		} else {
			cs.calendar = append(cs.calendar, cc)
			metadata = append(metadata, c)
		}
		return nil
	}
	for _, group := range []struct {
		key     string
		cal     []*schedulepb.StructuredCalendarSpec
		exclude bool
	}{
		{"structuredCalendar", s.StructuredCalendar, false},
		{"excludeStructuredCalendar", s.ExcludeStructuredCalendar, true},
	} {
		for i, c := range group.cal {
			if err := add(c, fmt.Sprintf("%s[%d]", group.key, i), group.exclude); err != nil {
				return nil, err
			}
		}
	}
	for _, group := range []struct {
		key     string
		cal     []*schedulepb.CalendarSpec
		exclude bool
	}{
		{"calendar", s.Calendar, false},
		{"excludeCalendar", s.ExcludeCalendar, true}, //nolint:staticcheck // Test legacy input.
	} {
		for i, c := range group.cal {
			path := fmt.Sprintf("%s[%d]", group.key, i)
			if c == nil {
				return nil, invalid(path, "nil calendar")
			}
			parsed, e := parseCalendarToStructured(c)
			if e != nil {
				return nil, &SpecError{path, e}
			}
			if e = add(parsed, path, group.exclude); e != nil {
				return nil, e
			}
		}
	}
	addInterval := func(iv *schedulepb.IntervalSpec, path string) error {
		if iv == nil || iv.Interval == nil || !validDuration(iv.Interval) || !validDuration(iv.Phase) {
			return invalid(path, "invalid interval or phase")
		}
		if err := validateInterval(iv); err != nil {
			return &SpecError{path, err}
		}
		cs.intervals = append(cs.intervals, compileInterval(iv))
		return nil
	}
	for i, iv := range s.Interval {
		if e := addInterval(iv, fmt.Sprintf("interval[%d]", i)); e != nil {
			return nil, e
		}
	}
	zone := s.TimezoneName
	var previous string
	for i, cron := range s.CronString {
		path := fmt.Sprintf("cronString[%d]", i)
		c, iv, z, e := parseCronWithZones(cron, b.portableZones)
		if e != nil {
			return nil, &SpecError{path, e}
		}
		if i > 0 && previous != z || z != "" && (zone != "" && z != zone || s.TimezoneData != nil) {
			return nil, &SpecError{path, errConflictingTimezoneNames}
		}
		previous = z
		if z != "" {
			zone = z
		}
		if iv != nil {
			e = addInterval(iv, path)
		} else {
			e = add(c, path, false)
		}
		if e != nil {
			return nil, e
		}
	}
	if b.portableZones && zone != "" && s.TimezoneData == nil && !portableName(zone) {
		return nil, invalid("timezoneName", "unsupported portable zone")
	}
	tz, err := b.loadTimezone(&schedulepb.ScheduleSpec{TimezoneName: zone, TimezoneData: s.TimezoneData})
	if err != nil {
		return nil, &SpecError{"timezoneName", err}
	}
	cs.tz = tz
	for _, c := range cs.calendar {
		c.tz = tz
		c.customZone = s.TimezoneData != nil
	}
	for _, c := range cs.excludes {
		c.tz = tz
	}
	cs.fullyExcluded = fullyExcluded(cs.calendar, cs.excludes, cs.intervals)
	cs.prepare(metadata)
	return cs, nil
}

// Document keeps the exact JSON source alongside a private, derived plan.
// Re-encoding a protobuf would lose formatting, aliases and explicit defaults.
type Document struct {
	raw  string
	plan *testPlan
}

func CompileJSON(raw string) (*Document, error) {
	return CompileOptions{}.CompileJSON(raw)
}

// CompileJSON preserves the source while applying the selected policies.
func (o CompileOptions) CompileJSON(raw string) (*Document, error) {
	var s schedulepb.ScheduleSpec
	if err := protojson.Unmarshal([]byte(raw), &s); err != nil {
		return nil, &SpecError{"spec", err}
	}
	cs, err := o.Compile(&s)
	if err != nil {
		return nil, err
	}
	return &Document{raw, cs}, nil
}

func (d *Document) Source() string { return d.raw }
func (d *Document) VerifyAfter(seed string, after time.Time) (GetNextTimeResult, error) {
	return d.plan.VerifyAfter(seed, after)
}

// ErrorCode is shared with the native Rust CLI.
func ErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrInvalidSpec):
		return "invalid_spec"
	case errors.Is(err, ErrNoMatch):
		return "no_match"
	case errors.Is(err, ErrComputeLimitExceeded):
		return "search_limit"
	default:
		return "invalid_request"
	}
}

// Characterize the old compiler only in tests that deliberately build
// malformed exclusions. Public builders always validate every field.
type uncheckedBuilder struct{ *SpecBuilder }

func referenceBuilder(warn, limit func() int) uncheckedBuilder {
	return uncheckedBuilder{NewSpecBuilder(warn, limit)}
}

func (b uncheckedBuilder) NewCompiledSpec(spec *schedulepb.ScheduleSpec) (*testPlan, error) {
	spec, _, err := canonicalizeSpec(spec)
	if err != nil {
		return nil, err
	}

	// load timezone
	tz, err := b.loadTimezone(spec)
	if err != nil {
		return nil, err
	}

	// compile StructuredCalendarSpecs
	ccs := make([]*compiledCalendar, len(spec.StructuredCalendar))
	for i, structured := range spec.StructuredCalendar {
		ccs[i] = newCompiledCalendar(structured, tz)
		ccs[i].customZone = spec.TimezoneData != nil
	}

	// compile excludes
	excludes := make([]*compiledCalendar, len(spec.ExcludeStructuredCalendar))
	for i, excal := range spec.ExcludeStructuredCalendar {
		excludes[i] = newCompiledCalendar(excal, tz)
	}

	intervals := make([]compiledInterval, len(spec.Interval))
	for i, iv := range spec.Interval {
		intervals[i] = compileInterval(iv)
	}
	cspec := &testPlan{
		CompiledSpec: CompiledSpec{
			intervals: intervals,
			blocks:    indexExclusions(excludes),
			spec:      spec,
			tz:        tz,
			calendar:  mergeCalendars(ccs, spec.StructuredCalendar),
			excludes:  excludes,
		},
		warnIterations: b.warnIterations,
		maxIterations:  b.maxIterations,
	}

	return cspec, nil
}
