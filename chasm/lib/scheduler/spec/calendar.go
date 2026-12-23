package spec

import (
	mathbits "math/bits"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/proto"
)

type (
	compiledCalendar struct {
		// Time zone that this calendar spec is interpreted in
		customZone bool
		fold       FoldPolicy
		gap        GapPolicy
		onlyGaps   bool
		tz         *time.Location

		// Matching predicates for each field (two for date). As in Go's time
		// library, months start on 1 == January, day of month starts at 1, day
		// of week starts at 0 == Sunday. A time matches this compiled calendar
		// when all fields match.
		years                                              yearMatcher
		month, dayOfMonth, dayOfWeek, hour, minute, second fieldMask
	}
)

const (
	// minCalendarYear is the smallest year that can appear in a calendar spec.
	minCalendarYear = 2000
	// maxCalendarYear is the latest year that will be recognized for calendar dates.
	// If you're still using Temporal in 2100 please change this constant and rebuild.
	maxCalendarYear = 2100

	// max length of one calendar comment field
	maxCommentLen = 200
)

func newCompiledCalendar(cal *schedulepb.StructuredCalendarSpec, tz *time.Location) *compiledCalendar {
	return &compiledCalendar{
		tz:         tz,
		years:      compileYears(cal.GetYear()),
		month:      maskFor(cal.Month),
		dayOfMonth: maskFor(cal.DayOfMonth),
		dayOfWeek:  maskFor(cal.DayOfWeek),
		hour:       maskFor(cal.Hour),
		minute:     maskFor(cal.Minute),
		second:     maskFor(cal.Second),
	}
}

// Returns true if the given time matches this calendar spec.
func (cc *compiledCalendar) matches(ts time.Time) bool {
	// set time zone
	ts = ts.In(cc.tz)

	// get ymdhms from ts
	y, mo, d := ts.Date()
	h, m, s := ts.Clock()

	return cc.years.matches(y) &&
		cc.month.has(int(mo)) &&
		cc.dayOfMonth.has(d) &&
		cc.dayOfWeek.has(int(ts.Weekday())) &&
		cc.hour.has(h) &&
		cc.minute.has(m) &&
		cc.second.has(s)
}

// Returns the earliest time that matches this calendar spec that is after the given time.
// All times are considered to have 1 second resolution.
func (cc *compiledCalendar) nextLiteral(stop searchStop, ts time.Time) time.Time {
	ts, ok := cc.firstPossibleYear(stop, ts)
	if !ok {
		return time.Time{}
	}
	// The UTC offset is constant between two transitions of the time zone, so each wall
	// clock time occurs exactly once at that offset. Each period between transitions is
	// searched at its own offset. A wall clock time that a transition skips is never
	// returned. A wall clock time that a transition repeats is returned once per period.
	for period := ts.In(cc.tz); period.Year() <= maxCalendarYear; {
		if stop.canceled() {
			return time.Time{}
		}
		_, offset := period.Zone()
		next := cc.nextAtOffset(stop, ts, time.Duration(offset)*time.Second)
		_, end := period.ZoneBounds()
		if end.IsZero() {
			return next
		}
		if !end.After(period) {
			// ZoneBounds treats every year as 365 days long when the period lasts until the
			// end of the year. On the last day of a leap year it returns the start of that
			// day. The offset does not change before the start of the next day in UTC.
			end = period.Truncate(24 * time.Hour).Add(24 * time.Hour)
		}
		if !next.IsZero() && next.Before(end) {
			return next
		}
		// The first second of the following period is a candidate.
		ts, period = end.Add(-time.Second), end.In(cc.tz)
	}
	return time.Time{}
}

// nextAtOffset searches a fixed-offset period using UTC as the wall clock.
func (cc *compiledCalendar) nextAtOffset(stop searchStop, ts time.Time, offset time.Duration) time.Time {
	next := cc.nextWall(stop, ts.UTC().Add(offset))
	if next.IsZero() {
		return next
	}
	return next.Add(-offset).In(cc.tz)
}

// nextWall uses the server's local time.Date normalization and one-hour
// retry rules, including in zones with partial-hour transitions. A UTC
// wall clock has no transitions and bypasses both checks.
//
//revive:disable-next-line:cognitive-complexity
func (cc *compiledCalendar) nextWall(stop searchStop, ts time.Time) time.Time {
	loc := ts.Location()
	y, mo, d := ts.Date()
	h, m, s := ts.Clock()
	var repeated time.Duration
	if loc != time.UTC && ts.Add(-time.Hour).Hour() == h {
		repeated = time.Hour
	}

	// looking for first matching time after ts, so add 1 second
	s++

Outer:
	for {
		if stop.canceled() {
			return time.Time{}
		}
		// normalize after carries
		if s >= 60 {
			m, s = m+1, 0
		}
		if m >= 60 {
			m = 0
			h, repeated = advanceHour(y, mo, d, h, loc, repeated)
		}
		if h >= 24 {
			d, h = d+1, 0
		}
		if d > daysInMonth(mo, y) {
			mo, d = mo+1, 1
		}
		if mo > time.December {
			y, mo = y+1, time.January
		}
		if y > maxCalendarYear {
			break Outer
		}
		// try to match year, month, etc. from outside in
		targetYear, ok := cc.years.next(y)
		if !ok || targetYear > maxCalendarYear {
			break Outer
		}
		if targetYear != y {
			repeated = 0
			y, mo, d, h, m, s = targetYear, time.January, 1, 0, 0, 0
		}
		if target := time.Month(cc.month.next(int(mo))); target != mo {
			repeated = 0
			mo, d, h, m, s = target, 1, 0, 0, 0
			if mo > time.December {
				continue Outer
			}
		}
		for !cc.matchesDay(y, mo, d, h, m, s, loc) {
			repeated = 0
			d, h, m, s = d+1, 0, 0, 0
			if d > daysInMonth(mo, y) {
				continue Outer
			}
		}
		if target := cc.hour.next(h); target != h {
			repeated = 0
			h, m, s = target, 0, 0
			if h >= 24 {
				continue Outer
			}
		}
		if target := cc.minute.next(m); target != m {
			m, s = target, 0
			if m >= 60 {
				continue Outer
			}
		}
		s = cc.second.next(s)
		if s >= 60 {
			continue Outer
		}
		next := time.Date(y, mo, d, h, m, s, 0, loc)
		if loc != time.UTC && next.Hour() != h {
			// The server skips the rest of a missing hour.
			h, m, s = h+1, 0, 0
			continue
		}
		return next.Add(repeated)
	}

	// no more matching times (up to max we checked)
	return time.Time{}
}

func (cc *compiledCalendar) matchesDay(
	year int,
	month time.Month,
	day, hour, minute, second int,
	loc *time.Location,
) bool {
	if !cc.dayOfMonth.has(day) {
		return false
	}
	// Match the server's weekday after local time normalization. Midnight
	// can belong to a different date when a transition skips it.
	if cc.dayOfWeek == everyWeekday {
		return true
	}
	local := time.Date(year, month, day, hour, minute, second, 0, loc)
	return cc.dayOfWeek.has(int(local.Weekday()))
}

// advanceHour visits both copies of a repeated local hour before moving on.
func advanceHour(year int, month time.Month, day, hour int, loc *time.Location, repeated time.Duration) (int, time.Duration) {
	if loc != time.UTC && repeated == 0 {
		start := time.Date(year, month, day, hour, 0, 0, 0, loc)
		end := time.Date(year, month, day, hour+1, 0, 0, 0, loc)
		if end.Sub(start) > time.Hour {
			return hour, time.Hour
		}
	}
	return hour + 1, 0
}

// weeklyPhase recognizes a single clock reading on one weekday only after
// validation. The Unix epoch fell on Thursday, weekday four in ScheduleSpec.
func (cc *compiledCalendar) weeklyPhase() int32 {
	if len(cc.years) != 0 || cc.month != everyMonth || cc.dayOfMonth != everyDayOfMonth {
		return 0
	}
	for _, m := range [...]fieldMask{cc.dayOfWeek, cc.hour, cc.minute, cc.second} {
		if mathbits.OnesCount64(uint64(m)) != 1 {
			return 0
		}
	}
	// Rotate Sunday-based weekdays so Thursday is day zero. Store the
	// phase plus one because zero selects the general calendar search.
	days := (cc.dayOfWeek.next(0) + 3) % 7
	return int32(((days*24+cc.hour.next(0))*60+cc.minute.next(0))*60 + cc.second.next(0) + 1)
}

// A fieldMask stores a set of calendar values. Bit v represents value v.
// For example, a minute mask of 0b1010 matches minutes 1 and 3.
type fieldMask uint64

const (
	// (1<<n)-1 sets bits 0 through n-1. Months and days start at 1,
	// so leave bit 0 clear by subtracting 2 instead of 1.
	everyMonth      fieldMask = (1 << 13) - 2
	everyDayOfMonth fieldMask = (1 << 32) - 2
	everyWeekday    fieldMask = (1 << 7) - 1
	everyHour       fieldMask = (1 << 24) - 1
	everyMinute     fieldMask = (1 << 60) - 1
	everySecond     fieldMask = (1 << 60) - 1
)

func (m fieldMask) has(v int) bool {
	return v >= 0 && v < 64 && m&(1<<v) != 0
}

// next returns the smallest matching value at or above v. Shifting an
// all-ones word left by v clears the lower bits before we count trailing
// zeros. For 0b1010 and v=2, the remaining word is 0b1000, so we return 3.
// TrailingZeros64(0) returns 64, beyond every field's range. The caller
// then advances the next larger field, just as it would after minute 59.
func (m fieldMask) next(v int) int {
	remaining := uint64(m) & (^uint64(0) << v)
	return mathbits.TrailingZeros64(remaining)
}

// NewBitMatcher reports whether a calendar field contains a given value.
func NewBitMatcher(ranges []*schedulepb.Range) func(int) bool {
	return maskFor(ranges).has
}

// Clamp unvalidated exclusion ranges to the width of the mask so that
// compiling a range takes at most 64 iterations, even for int32 bounds.
func maskFor(ranges []*schedulepb.Range) fieldMask {
	const maxBit = 63
	var bits uint64
	for _, r := range ranges {
		start, end, step := normalizeRange(r)
		start = max(start, 0)
		end = min(end, maxBit)
		for ; start <= end; start += step {
			bits |= 1 << start
		}
	}
	return fieldMask(bits)
}

type yearRange struct{ start, end, step int }

// An empty year matcher includes every year.
type yearMatcher []yearRange

// NewYearMatcher reports whether the ranges include a year.
func NewYearMatcher(ranges []*schedulepb.Range) func(int) bool {
	return compileYears(ranges).matches
}

func compileYears(ranges []*schedulepb.Range) yearMatcher {
	if len(ranges) == 0 {
		return nil
	}
	years := make(yearMatcher, len(ranges))
	for i, r := range ranges {
		start, end, step := normalizeRange(r)
		years[i] = yearRange{start, end, step}
	}
	return years
}

func (years yearMatcher) matches(year int) bool {
	if len(years) == 0 {
		return true
	}
	for _, r := range years {
		if year >= r.start && year <= r.end && (int64(year)-int64(r.start))%int64(r.step) == 0 {
			return true
		}
	}
	return false
}

// next returns the earliest matching year at or after the given year.
func (years yearMatcher) next(year int) (int, bool) {
	if len(years) == 0 {
		return year, true
	}
	var earliest int
	found := false
	for _, r := range years {
		if year > r.end {
			continue
		}
		candidate := int64(max(year, r.start))
		step := int64(r.step)
		// Round up to a step measured from the range's start. Use int64
		// arithmetic because structured ranges can span the int32 domain.
		if remainder := (candidate - int64(r.start)) % step; remainder != 0 {
			candidate += step - remainder
		}
		if candidate > int64(r.end) {
			continue
		}
		if int(candidate) == year {
			return year, true
		}
		if !found || int(candidate) < earliest {
			earliest, found = int(candidate), true
		}
	}
	return earliest, found
}

func normalizeRange(r *schedulepb.Range) (start, end, step int) {
	start, end, step = int(r.GetStart()), int(r.GetEnd()), int(r.GetStep())
	if step <= 0 {
		step = 1
	}
	if end < start {
		end = start
	}
	return start, end, step
}

// same as Go's version
func isLeapYear(y int) bool {
	return y%4 == 0 && (y%100 != 0 || y%400 == 0)
}

func daysInMonth(m time.Month, y int) int {
	if m == time.February {
		if isLeapYear(y) {
			return 29
		}
		return 28
	}
	// Bit m is set for each 31-day month. Shifting it to bit zero
	// selects the extra day. February was handled above.
	const longMonths = 0b1010110101010
	return 30 + (longMonths>>m)&1
}

// IANA offsets are within a day of UTC. Never assume an offset bound for supplied TZif data.
func (cc *compiledCalendar) firstPossibleYear(stop searchStop, ts time.Time) (time.Time, bool) {
	if cc.customZone || cc.tz == time.Local {
		return ts, true
	}
	y := ts.UTC().Add(-24 * time.Hour).Year()
	if stop.canceled() {
		return time.Time{}, false
	}
	y, ok := cc.years.next(y)
	if !ok || y > maxCalendarYear {
		return time.Time{}, false
	}
	lower := time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC).Add(-24*time.Hour - time.Second)
	if ts.Before(lower) {
		return lower, true
	}
	return ts, true
}

// Each pass unions exactly one dimension. The other dimensions must be
// identical, or a union could invent cross-products like Monday at 17:00.
func mergeCalendars(
	cals []*compiledCalendar,
	specs []*schedulepb.StructuredCalendarSpec,
) []*compiledCalendar {
	if len(cals) < 2 {
		return cals
	}
	type key struct {
		year   string
		fields [6]fieldMask
	}
	keys := make([]key, len(cals))
	for i, c := range cals {
		years := &schedulepb.StructuredCalendarSpec{Year: specs[i].Year}
		year, err := proto.MarshalOptions{Deterministic: true}.Marshal(years)
		if err != nil {
			return cals
		}
		keys[i] = key{
			string(year),
			[6]fieldMask{c.second, c.minute, c.hour, c.dayOfWeek, c.dayOfMonth, c.month},
		}
	}
	count := len(keys)
	for field := range 6 {
		seen := make(map[key]int, count)
		groups := 0
		for i, k := range keys[:count] {
			group := k
			group.fields[field] = 0
			if j, ok := seen[group]; ok {
				keys[j].fields[field] |= k.fields[field]
			} else {
				seen[group] = groups
				cals[groups] = cals[i]
				keys[groups] = k
				groups++
			}
		}
		count = groups
	}
	for i, k := range keys[:count] {
		c := cals[i]
		c.second, c.minute, c.hour = k.fields[0], k.fields[1], k.fields[2]
		c.dayOfWeek, c.dayOfMonth, c.month = k.fields[3], k.fields[4], k.fields[5]
	}
	clear(cals[count:])
	return cals[:count]
}

// FoldPolicy filters repeated local labels on calendar inclusions only.
// Intervals remain absolute.
type FoldPolicy uint8

const (
	FoldBoth FoldPolicy = iota
	FoldEarlier
	FoldLater
	FoldSkip
)

// Decide membership using both copies even when the cursor is between them.
// Filter before union, exclusions and jitter lookahead.
func (cc *compiledCalendar) nextFold(stop searchStop, after time.Time) time.Time {
	t := cc.nextLiteral(stop, after)
	if cc.fold == FoldBoth || cc.tz == time.UTC {
		return t
	}
	for !t.IsZero() {
		_, offset := t.Zone()
		label := t.UTC().Add(time.Duration(offset) * time.Second)
		first, last, ok := wallBounds(label, cc.tz)
		if ok &&
			(first.Equal(last) || cc.fold == FoldEarlier && first.Equal(t) || cc.fold == FoldLater && last.Equal(t)) {
			return t
		}
		t = cc.nextLiteral(stop, t)
	}
	return t
}

// wallBounds returns the first and last UTC copies of the given label. Treat
// label as UTC solely to carry its fields. No matching offset means a gap.
// The one-day offset bound applies to IANA zones, not arbitrary TZif data.
func wallBounds(label time.Time, zone *time.Location) (first, last time.Time, ok bool) {
	if zone == time.UTC {
		return label, label, true
	}
	limit := label.Add(24 * time.Hour)
	for start := label.Add(-24 * time.Hour); !start.After(limit); {
		local := start.In(zone)
		_, end := local.ZoneBounds()
		if !end.IsZero() && !end.After(start) {
			// Go's POSIX tail can return a stale end on Dec 31 of a leap year.
			end = start.Truncate(24 * time.Hour).Add(24 * time.Hour)
		}
		_, off := local.Zone()
		candidate := label.Add(-time.Duration(off) * time.Second)
		if !candidate.Before(start) && (end.IsZero() || candidate.Before(end)) {
			if !ok {
				first = candidate
			}
			last, ok = candidate, true
		}
		if end.IsZero() {
			break
		}
		start = end
	}
	return
}

// GapPolicy resolves missing local labels on calendar inclusions only.
type GapPolicy uint8

const (
	GapSkip          GapPolicy = iota
	GapShiftForward            // preserve position in the jump, moving forward
	GapShiftBackward           // preserve position in the jump, moving backward
	GapNextValid               // collapse every missing label to the transition instant
)

func (cc *compiledCalendar) next(after time.Time) time.Time {
	return cc.nextDuring(nil, after)
}

func (cc *compiledCalendar) nextDuring(cancel searchStop, after time.Time) time.Time {
	var best time.Time
	if !cc.onlyGaps {
		best = cc.nextFold(cancel, after)
	}
	if cc.gap == GapSkip {
		return best
	}

	// A jump of width d at T can contribute in [T,T+d), [T-d,T)
	// or exactly T. Inspect only transitions capable of beating best.
	// Two offsets each within a day of UTC differ by at most two days.
	const span = 48 * time.Hour
	start := after
	if cc.gap == GapShiftForward {
		start = start.Add(-span)
	}
	stop := time.Date(maxCalendarYear+1, 1, 3, 0, 0, 0, 0, time.UTC)
	if !best.IsZero() && best.Before(stop) {
		stop = best
	}
	if cc.gap == GapShiftBackward {
		stop = stop.Add(span)
	}
	for local := start.In(cc.tz); local.Before(stop); {
		if cancel.canceled() {
			return time.Time{}
		}
		_, end := local.ZoneBounds()
		if end.IsZero() {
			break
		}
		if !end.After(local) {
			// Go's POSIX tail may report a stale end on December 31.
			end = local.Truncate(24 * time.Hour).Add(24 * time.Hour)
		}
		if !end.Before(stop) {
			break
		}
		_, old := local.Zone()
		local = end.In(cc.tz)
		_, current := local.Zone()
		if current <= old {
			continue
		}
		t := cc.gapCandidate(cancel, after, local, old, current)
		if !t.IsZero() && (best.IsZero() || t.Before(best)) {
			best = t
			stop = best
			if cc.gap == GapShiftBackward {
				stop = stop.Add(span)
			}
		}
	}
	return best
}

// Search the missing labels with a virtual constant offset. Inverting the
// shift this way keeps the cursor in UTC and avoids enumerating dense gaps.
func (cc *compiledCalendar) gapCandidate(cancel searchStop, after, at time.Time, old, current int) time.Time {
	width := time.Duration(current-old) * time.Second
	begin, end, offset := at, at.Add(width), old
	if cc.gap == GapShiftBackward {
		begin, end, offset = at.Add(-width), at, current
	}
	if !after.Before(end) || cc.gap == GapNextValid && !after.Before(at) {
		return time.Time{}
	}
	if after.Before(begin) {
		after = begin.Add(-time.Second)
	}
	t := cc.nextAtOffset(cancel, after, time.Duration(offset)*time.Second)
	if t.IsZero() || !t.Before(end) {
		return time.Time{}
	}
	if cc.gap == GapNextValid {
		return at
	}
	return t
}
