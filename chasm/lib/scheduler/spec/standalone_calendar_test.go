package spec

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// These helpers accept the original calculator fixtures, including optional
// timezone policies. The server parses calendars before calling CompileCanonical.
type parseMode int

const (
	// Modes for parsing range strings: all modes accept decimal integers
	parseModeInt parseMode = iota
	// parseModeYear is like parseModeInt but returns an empty range for the default
	parseModeYear
	// parseModeMonth also accepts month name prefixes (at least three letters)
	parseModeMonth
	// parseModeDow also accepts day-of-week prefixes (at least two letters)
	parseModeDow
)

var (
	errOutOfRange               = errors.New("out of range")
	errConflictingTimezoneNames = errors.New("conflicting timezone names")

	monthStrings = []string{
		"january",
		"february",
		"march",
		"april",
		"may",
		"june",
		"july",
		"august",
		"september",
		"october",
		"november",
		"december",
	}

	dowStrings = []string{
		"sunday",
		"monday",
		"tuesday",
		"wednesday",
		"thursday",
		"friday",
		"saturday",
	}
)

func parseCalendarToStructured(cal *schedulepb.CalendarSpec) (*schedulepb.StructuredCalendarSpec, error) {
	var errs []string
	makeRangeOrNil := func(s, field, def string, minVal, maxVal int, parseMode parseMode) []*schedulepb.Range {
		r, err := makeRange(s, field, def, minVal, maxVal, parseMode)
		if err != nil {
			errs = append(errs, err.Error())
		}
		return r
	}
	ss := &schedulepb.StructuredCalendarSpec{
		Second:     makeRangeOrNil(cal.Second, "Second", "0", 0, 59, parseModeInt),
		Minute:     makeRangeOrNil(cal.Minute, "Minute", "0", 0, 59, parseModeInt),
		Hour:       makeRangeOrNil(cal.Hour, "Hour", "0", 0, 23, parseModeInt),
		DayOfWeek:  makeRangeOrNil(cal.DayOfWeek, "DayOfWeek", "*", 0, 7, parseModeDow),
		DayOfMonth: makeRangeOrNil(cal.DayOfMonth, "DayOfMonth", "*", 1, 31, parseModeInt),
		Month:      makeRangeOrNil(cal.Month, "Month", "*", 1, 12, parseModeMonth),
		Year:       makeRangeOrNil(cal.Year, "Year", "*", minCalendarYear, maxCalendarYear, parseModeYear),
		Comment:    cal.Comment,
	}
	if len(errs) > 0 {
		return nil, errors.New(strings.Join(errs, ", "))
	}
	return ss, nil
}

func parseCronString(c string) (*schedulepb.StructuredCalendarSpec, *schedulepb.IntervalSpec, string, error) {
	return parseCronWithZones(c, false)
}

func parseCronWithZones(
	c string,
	portable bool,
) (*schedulepb.StructuredCalendarSpec, *schedulepb.IntervalSpec, string, error) {
	var tzName string
	var comment string

	c = strings.TrimSpace(c)

	// split out timezone
	if strings.HasPrefix(c, "TZ=") || strings.HasPrefix(c, "CRON_TZ=") {
		tz, rest, found := strings.Cut(c, " ")
		if !found {
			return nil, nil, "", errors.New("CronString has time zone but missing fields")
		}
		c = rest
		_, tzName, _ = strings.Cut(tz, "=")
		if portable && tzName == "" {
			return nil, nil, "", errors.New("missing timezone name")
		}
	}

	// split out comment
	c, comment, _ = strings.Cut(c, "#")
	c = strings.TrimSpace(c)
	comment = strings.TrimSpace(comment)

	// handle @every intervals
	if strings.HasPrefix(c, "@every") {
		iv, err := parseCronStringInterval(c)
		if !portable {
			tzName = ""
		}
		return nil, iv, tzName, err
	}

	// handle @hourly, etc.
	c = handlePredefinedCronStrings(c)

	// split fields
	cal := schedulepb.CalendarSpec{Comment: comment}
	// Use FieldsSeq to avoid building an unbounded slice; we only accept 5–7 fields.
	const maxCronFields = 7
	var toks [maxCronFields]string
	n := 0
	for tok := range strings.FieldsSeq(c) {
		if n < maxCronFields {
			toks[n] = tok
			n++
			continue
		}
		// More than 7 fields → invalid.
		return nil, nil, "", errors.New("CronString does not have 5-7 fields")
	}
	switch n {
	case 5:
		cal.Minute, cal.Hour, cal.DayOfMonth = toks[0], toks[1], toks[2]
		cal.Month, cal.DayOfWeek = toks[3], toks[4]
	case 6:
		cal.Minute, cal.Hour, cal.DayOfMonth = toks[0], toks[1], toks[2]
		cal.Month, cal.DayOfWeek, cal.Year = toks[3], toks[4], toks[5]
	case 7:
		cal.Second, cal.Minute, cal.Hour = toks[0], toks[1], toks[2]
		cal.DayOfMonth, cal.Month, cal.DayOfWeek = toks[3], toks[4], toks[5]
		cal.Year = toks[6]
	default:
		return nil, nil, "", errors.New("CronString does not have 5-7 fields")
	}

	structured, err := parseCalendarToStructured(&cal)
	if err != nil {
		return nil, nil, "", err
	}

	return structured, nil, tzName, nil
}

func parseCronStringInterval(c string) (*schedulepb.IntervalSpec, error) {
	// split after @every
	_, interval, found := strings.Cut(c, " ")
	if !found {
		return nil, errors.New("CronString does not have interval after @every")
	}
	// allow @every 14h/3h
	interval, phase, _ := strings.Cut(interval, "/")
	intervalDuration, err := ParseDuration(interval)
	if err != nil {
		return nil, err
	}
	if phase == "" {
		return &schedulepb.IntervalSpec{Interval: durationpb.New(intervalDuration)}, nil
	}
	phaseDuration, err := ParseDuration(phase)
	if err != nil {
		return nil, err
	}
	return &schedulepb.IntervalSpec{
		Interval: durationpb.New(intervalDuration),
		Phase:    durationpb.New(phaseDuration),
	}, nil
}

func handlePredefinedCronStrings(c string) string {
	switch c {
	case "@yearly", "@annually":
		return "0 0 1 1 *"
	case "@monthly":
		return "0 0 1 * *"
	case "@weekly":
		return "0 0 * * 0"
	case "@daily", "@midnight":
		return "0 0 * * *"
	case "@hourly":
		return "0 * * * *"
	default:
		return c
	}
}

// Parses the string into a Range.
// Accepts strings of the form:
//
//   - *        matches always
//   - x        matches when the field equals x
//   - x-z      matches when the field is between x and z inclusive
//   - x-z/y    matches when the field is between x and z inclusive, skipping by y
//   - x/y      matches when the field is between x and max inclusive, skipping by y
//   - j,k,l    matches when the field is one of the listed values/ranges
//
// Each comma-separated value can be a range, and any range can have a skip value, e.g.:
//
// - 1-5             matches 1,2,3,4,5
// - 1-5/2           matches 1,3,5
// - 3/5             matches 3,8,13,18,23,28 (assuming max=30)
// - 1-5/2,8         matches 1,3,5,8
// - 1-5/2,8-11      matches 1,3,5,8,9,10,11
// - 1-5/2,8-16/3,2  matches 1,2,3,5,8,11,14
//
// Calls f for all values that should be considered matching. Values don't have to appear
// in order, and f may be called out of order as well.
// Handles day-of-week names or month names according to parseMode.
// min and max are the complete range of expected values.
//
//revive:disable-next-line:cognitive-complexity
//revive:disable-next-line:cyclomatic
func makeRange(s, field, def string, minVal, maxVal int, parseMode parseMode) ([]*schedulepb.Range, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		s = def
	}
	if s == "*" && parseMode == parseModeYear {
		return nil, nil // special case for year: all is represented as empty range list
	}
	var ranges []*schedulepb.Range
	for part := range strings.SplitSeq(s, ",") {
		var err error
		step := 1
		hasStep := false
		slashes := strings.Count(part, "/")
		if slashes > 1 {
			// Inputs like "3/5/7" should yield the canonical "too many slashes" error
			// (instead of a later strconv parse error) so tests get consistent results.
			return nil, fmt.Errorf("%s has too many slashes", field)
		}
		if slashes == 1 {
			// A single slash introduces an integer step.
			skipParts := strings.SplitN(part, "/", 2)
			// Count==1 guarantees len==2; only need to ensure the right side is non-empty.
			if skipParts[1] == "" { // e.g. "5/"
				return nil, fmt.Errorf("%s missing step value", field)
			}
			part = skipParts[0]
			step, err = strconv.Atoi(skipParts[1])
			if err != nil {
				return nil, err
			}
			// Range.Step is int32. Check before narrowing so a large step
			// cannot wrap to zero (the default stride of one) or another value.
			if step < 1 || step > math.MaxInt32 {
				return nil, fmt.Errorf("%s has invalid Step", field)
			}
			hasStep = true
		}

		start, end := minVal, maxVal
		if part != "*" {
			if strings.Contains(part, "-") {
				// Only a single dash is allowed to denote a range (e.g. "1-5").
				// Inputs with multiple dashes like "1-5-7" should raise the
				// canonical "too many dashes" error expected by tests.
				if strings.Count(part, "-") > 1 { // no negative numbers are expected in spec
					return nil, fmt.Errorf("%s has too many dashes", field)
				}
				rangeParts := strings.SplitN(part, "-", 2)
				if len(rangeParts) != 2 {
					return nil, fmt.Errorf("%s has too many dashes", field)
				}
				if start, err = parseValue(rangeParts[0], minVal, maxVal, parseMode); err != nil {
					return nil, fmt.Errorf("%s Start is not in range [%d-%d]", field, minVal, maxVal)
				}
				if end, err = parseValue(rangeParts[1], start, maxVal, parseMode); err != nil {
					return nil, fmt.Errorf(
						"%s End is before Start or not in range [%d-%d]",
						field,
						minVal,
						maxVal,
					)
				}
			} else {
				if start, err = parseValue(part, minVal, maxVal, parseMode); err != nil {
					return nil, fmt.Errorf("%s is not in range [%d-%d]", field, minVal, maxVal)
				}
				if !hasStep {
					// if / is present, a single value is treated as that value to the
					// end. otherwise a single value is just the single value.
					end = start
				}
			}
		}
		// Special handling for Sunday: Turn "7" into "0", which may require an extra range.
		// Consider some cases:
		// 0-7 or 1-7   can turn into 0-6
		// 3-7          has to turn into 0,3-6
		// 3-7/3        can turn into 3-6/3  (7 doesn't match)
		// 1-7/2        has to turn into 0,1-6/2
		// That is, we can use a single range and just turn the 7 into a 6 only if step == 1
		// and start == 0 or 1. Or if 7 isn't actually included. In other cases, we can add a
		// 0, and then turn the 7 into a 6 in whatever the original range was. If the original
		// range was just 7-7, then we're done.
		if parseMode == parseModeDow && end == 7 {
			if (7-start)%step == 0 && (step > 1 || step == 1 && start > 1) {
				ranges = append(ranges, &schedulepb.Range{Start: int32(0)})
				if start == 7 {
					continue
				}
			}
			end = 6
		}
		if start == end {
			end = 0 // use default value so proto is smaller
		}
		if step == 1 {
			step = 0 // use default value so proto is smaller
		}
		ranges = append(ranges, &schedulepb.Range{Start: int32(start), End: int32(end), Step: int32(step)})
	}
	return ranges, nil
}

// Parses a single value (integer or day-of-week or month name).
func parseValue(s string, low, high int, mode parseMode) (int, error) {
	var names []string
	var base int
	if mode == parseModeMonth && len(s) >= 3 {
		names, base = monthStrings, 1
	} else if mode == parseModeDow && len(s) >= 2 {
		names = dowStrings
	}
	value, err := strconv.Atoi(s)
	if err != nil && len(names) > 0 {
		lower := strings.ToLower(s)
		for i, name := range names {
			if strings.HasPrefix(name, lower) {
				value, err = i+base, nil
				break
			}
		}
	}
	if err == nil && (value < low || value > high) {
		err = errOutOfRange
	}
	return value, err
}

var reDays = regexp.MustCompile(`(\d+(\.\d*)?|(\.\d+))d`)

// ParseDuration is like time.ParseDuration, but supports unit "d" for days
// (always interpreted as exactly 24 hours).
func ParseDuration(s string) (time.Duration, error) {
	s = reDays.ReplaceAllStringFunc(s, func(v string) string {
		fv, err := strconv.ParseFloat(strings.TrimSuffix(v, "d"), 64)
		if err != nil {
			return v // will cause time.ParseDuration to return an error
		}
		return fmt.Sprintf("%fh", 24*fv)
	})
	return time.ParseDuration(s)
}

// CompileWithFold borrows the input just like Compile. Nondefault modes
// require named zones, because custom TZif offsets need not fit one day.
func CompileWithFold(input *schedulepb.ScheduleSpec, policy FoldPolicy) (*testPlan, error) {
	return CompileWithDST(input, policy, GapSkip)
}

// CompileWithDST borrows input and resolves calendar inclusions before union.
// Exclusions match the actual local time of the resolved instant.
func CompileWithDST(input *schedulepb.ScheduleSpec, policy FoldPolicy, gap GapPolicy) (*testPlan, error) {
	return CompileOptions{Fold: policy, Gap: gap}.Compile(input)
}

// CompileOptions selects native calendar policies. Zero values preserve Compile.
type CompileOptions struct {
	Fold FoldPolicy
	Gap  GapPolicy
	// PortableZones applies cron zone prefixes to @every and rejects host-only zone names.
	PortableZones bool
}

// Compile borrows the immutable input for the lifetime of the plan.
func (o CompileOptions) Compile(input *schedulepb.ScheduleSpec) (*testPlan, error) {
	gap, policy := o.Gap, o.Fold
	if gap > GapNextValid {
		return nil, invalid("gap", "unknown gap policy")
	}
	if policy > FoldSkip {
		return nil, invalid("fold", "unknown fold policy")
	}
	cs, err := compileBorrowed(input, o.PortableZones)
	if err != nil {
		return nil, err
	}
	if (policy != FoldBoth || gap != GapSkip) && (input.TimezoneData != nil || cs.tz == time.Local) {
		field := "fold"
		if gap != GapSkip {
			field = "gap"
		}
		return nil, invalid(field, "requires an IANA zone or UTC")
	}
	if gap != GapSkip {
		start, end := time.Unix(0, 0).In(cs.tz).ZoneBounds()
		if start.IsZero() && end.IsZero() {
			gap = GapSkip
		}
	}
	if cs.fullyExcluded && (gap == GapSkip || universalExclusion(cs.excludes)) {
		return nil, ErrNoMatch
	}
	if policy != FoldBoth || gap != GapSkip {
		for _, c := range cs.calendar {
			c.fold, c.gap = policy, gap
			// A covered literal might move outside the exclusion in a gap.
			c.onlyGaps = cs.fullyExcluded && input.Jitter.AsDuration() < time.Millisecond
		}
		cs.fullyExcluded = false
	}
	return cs, nil
}

// portableName excludes host-specific aliases and alternate timezone trees.
// The caller still checks availability against its installed zone database.
func portableName(name string) bool {
	if !fs.ValidPath(name) || name == "." || name == "Local" || name == "posixrules" {
		return false
	}
	return !strings.ContainsAny(name, "\\:") && !strings.Contains(name, "..") &&
		!strings.HasPrefix(name, "right/") &&
		!strings.HasPrefix(name, "posix/")
}

// Standalone equivalent of the worker builder's bounded named-zone cache.
// Use Temporal's existing cache when integrating. Never key custom TZif by name.
const zoneCapacity = 1000

type zoneEntry struct {
	loc     *time.Location
	err     error
	expires time.Time
}
type zoneCache struct {
	mu      sync.Mutex
	entries map[string]zoneEntry
}

func (c *zoneCache) load(name string, now time.Time) (*time.Location, error) {
	c.mu.Lock()
	entry, ok := c.entries[name]
	c.mu.Unlock()
	if ok && now.Before(entry.expires) {
		return entry.loc, entry.err
	}
	// A slow filesystem lookup must not serialize unrelated schedules.
	// Avoid retaining the entire cron expression backing a TZ= substring.
	key := strings.Clone(name)
	loc, err := time.LoadLocation(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[name]; ok && now.Before(e.expires) {
		return e.loc, e.err
	}
	if c.entries == nil {
		c.entries = make(map[string]zoneEntry)
	}
	if _, found := c.entries[name]; !found && len(c.entries) >= zoneCapacity {
		for k := range c.entries {
			delete(c.entries, k)
			break
		}
	}
	c.entries[key] = zoneEntry{loc, err, now.Add(24 * time.Hour)}
	return loc, err
}
