package spec

import (
	"math/bits"
	"time"
)

// Returns true if any exclude spec matches the time.
func (cs *CompiledSpec) excluded(nominal time.Time) bool {
	return cs.excludedDuring(nil, nominal)
}

func (cs *CompiledSpec) excludedDuring(stop searchStop, nominal time.Time) bool {
	if cs.blocks != nil {
		return cs.indexedExclusion(stop, nominal)
	}
	for _, excal := range cs.excludes {
		if excal.matches(nominal) {
			return true
		}
	}
	return false
}

// An exclusionBlock indexes up to 64 rules. Each array index is a field
// value and each bit identifies a rule. For example, hour[9] has bit 2 set
// when the third rule matches 09:00 through 09:59 in its hour field.
//
// Intersecting the masks keeps only rules that match every field. If one
// rule excludes Monday at 09:00 and another excludes Tuesday at 10:00,
// Monday at 10:00 has no bit in common and remains eligible. We check
// years separately because they can span more than 64 values.
type exclusionBlock struct {
	month          [13]uint64
	day            [32]uint64
	weekday        [7]uint64
	hour           [24]uint64
	minute, second [60]uint64
}

func indexExclusions(cals []*compiledCalendar) []exclusionBlock {
	if len(cals) < 8 {
		return nil
	}
	blocks := make([]exclusionBlock, (len(cals)+63)/64)
	for i, c := range cals {
		b := &blocks[i/64]
		add := func(dst []uint64, m fieldMask) {
			for m != 0 {
				// Visit only set bits. TrailingZeros64 finds the lowest one,
				// and m &= m-1 removes it. For example, 0b1010 becomes
				// 0b1000 after visiting value 1, leaving value 3 to visit.
				j := bits.TrailingZeros64(uint64(m))
				if j < len(dst) {
					dst[j] |= 1 << (i % 64)
				}
				m &= m - 1
			}
		}
		add(b.month[:], c.month)
		add(b.day[:], c.dayOfMonth)
		add(b.weekday[:], c.dayOfWeek)
		add(b.hour[:], c.hour)
		add(b.minute[:], c.minute)
		add(b.second[:], c.second)
	}
	return blocks
}

func (cs *CompiledSpec) indexedExclusion(stop searchStop, t time.Time) bool {
	local := t.In(cs.tz)
	y, m, d := local.Date()
	h, minute, s := local.Clock()
	w := local.Weekday()
	for i := range cs.blocks {
		if stop.canceled() {
			return false
		}
		b := &cs.blocks[i]
		mask := b.month[m] & b.day[d] & b.weekday[w] & b.hour[h] & b.minute[minute] & b.second[s]
		for mask != 0 {
			j := bits.TrailingZeros64(mask)
			// Bit j in block i maps back to the original rule.
			if cs.excludes[64*i+j].years.matches(y) {
				return true
			}
			mask &= mask - 1
		}
	}
	return false
}

// A sufficient proof of total exclusion. Each inclusion must be contained
// in a single exclusion, including its year domain. Failure to prove coverage
// says nothing about whether a future match exists.
func fullyExcluded(in, ex []*compiledCalendar, ivs []compiledInterval) bool {
	if len(ex) == 0 {
		return false
	}
	if universalExclusion(ex) {
		return true
	}
	if len(ivs) > 0 {
		return false
	}
	for _, c := range in {
		covered := false
		for _, e := range ex {
			// Go's &^ operator clears the bits on the right from the left.
			// Each difference is the set of values allowed by c but missed by e.
			// For example, if c allows minutes 1 and 3 and e excludes only 1,
			// 0b1010 &^ 0b0010 leaves 0b1000. Minute 3 is still possible.
			// All six differences must be empty for the same exclusion, and
			// its year ranges must cover every year allowed by c.
			if c.month&^e.month == 0 &&
				c.dayOfMonth&^e.dayOfMonth == 0 &&
				c.dayOfWeek&^e.dayOfWeek == 0 &&
				c.hour&^e.hour == 0 &&
				c.minute&^e.minute == 0 &&
				c.second&^e.second == 0 &&
				coversYears(e, c) {
				covered = true
				break
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func coversYears(e, c *compiledCalendar) bool {
	if len(e.years) == 0 {
		return true
	}
	// Wildcards also match before 2000.
	if len(c.years) == 0 {
		return false
	}
	for offset := range maxCalendarYear - minCalendarYear + 1 {
		year := minCalendarYear + offset
		if c.years.matches(year) && !e.years.matches(year) {
			return false
		}
	}
	return true
}

func (cc *compiledCalendar) allDatesAndTimes() bool {
	return cc.month == everyMonth &&
		cc.dayOfMonth == everyDayOfMonth &&
		cc.dayOfWeek == everyWeekday &&
		cc.allTimes()
}

func (cc *compiledCalendar) allTimes() bool {
	return cc.hour == everyHour &&
		cc.minute == everyMinute &&
		cc.second == everySecond
}

func universalExclusion(ex []*compiledCalendar) bool {
	for _, e := range ex {
		if len(e.years) == 0 && e.allDatesAndTimes() {
			return true
		}
	}
	return false
}

// Return the final excluded second before the covered years or current offset end.
// Using a fixed offset within one zone period handles midnight folds and gaps.
func (cs *CompiledSpec) skipExcludedYear(stopSearch searchStop, t time.Time) time.Time {
	local := t.In(cs.tz)
	year := local.Year()
	for _, e := range cs.fullDays {
		if stopSearch.canceled() {
			return t
		}
		if !e.allDatesAndTimes() || !e.years.matches(year) {
			continue
		}
		_, offset := local.Zone()
		_, end := local.ZoneBounds()
		// A fixed-offset tail can cross the entire covered range in one step.
		if end.IsZero() {
			for year < maxCalendarYear && e.years.matches(year+1) {
				year++
			}
		}
		stop := time.Date(year+1, 1, 1, 0, 0, -offset, 0, time.UTC)
		if !end.IsZero() && end.Before(stop) {
			if !end.After(local) {
				// Match nextLiteral on the final UTC day of a POSIX leap year.
				end = local.Truncate(24 * time.Hour).Add(24 * time.Hour)
			}
			if end.Before(stop) {
				stop = end
			}
		}
		return stop.Add(-time.Second)
	}
	return t
}

// In UTC a wildcard calendar or a one-second interval supplies every raw
// tick, even when other sources tie it. Exclusions still use local dates.
func (cs *CompiledSpec) hasDenseUTCExclusions() bool {
	if cs.tz != time.UTC {
		return false
	}
	for _, e := range cs.fullDays {
		if !e.allTimes() {
			continue
		}
		for _, iv := range cs.intervals {
			if iv.every == 1 {
				return true
			}
		}
		for _, c := range cs.calendar {
			if len(c.years) == 0 && c.allDatesAndTimes() {
				return true
			}
		}
		break
	}
	return false
}

func (cs *CompiledSpec) skipExcludedUTC(stop searchStop, t time.Time) time.Time {
	for _, e := range cs.fullDays {
		if stop.canceled() {
			return t
		}
		if !e.allTimes() || !e.matches(t) {
			continue
		}
		last := t.Truncate(24 * time.Hour).Add(24*time.Hour - time.Second)
		if e.allDatesAndTimes() {
			last = cs.skipExcludedYear(stop, t)
		}
		if end := cs.spec.EndTime; end != nil && end.Seconds < last.Unix() {
			return time.Unix(end.Seconds, 0).UTC()
		}
		return last
	}
	return t
}

// fullDays builds skip proofs separately from the ordered exclusion matcher.
// Only calendars with identical date predicates may contribute to one proof.
func fullDays(rules []*compiledCalendar) []*compiledCalendar {
	if len(rules) < 2 {
		if len(rules) == 1 && rules[0].allTimes() {
			return rules
		}
		return nil
	}
	type dateKey struct {
		month, day, weekday fieldMask
		// Two words hold all 101 explicit years from 2000 through 2100.
		// Year 2064 is bit zero of the second word. Wildcards also cover
		// earlier years, so they need a separate flag.
		years    [2]uint64
		wildcard bool
	}
	// Avoid grouping large lists of sparse rules that cannot cover a day.
	var union compiledCalendar
	for _, c := range rules {
		if !c.allTimes() {
			union.hour |= c.hour
			union.minute |= c.minute
			union.second |= c.second
		}
	}
	groups := make(map[dateKey][]*compiledCalendar)
	var days []*compiledCalendar
	for _, c := range rules {
		if c.allTimes() {
			days = append(days, c)
			continue
		}
		if !union.allTimes() {
			continue
		}
		key := dateKey{month: c.month, day: c.dayOfMonth, weekday: c.dayOfWeek, wildcard: len(c.years) == 0}
		if len(c.years) != 0 {
			for i := range maxCalendarYear - minCalendarYear + 1 {
				if c.years.matches(minCalendarYear + i) {
					key.years[i/64] |= 1 << (i % 64)
				}
			}
		}
		groups[key] = append(groups[key], c)
	}
	for _, group := range groups {
		if len(group) < 2 || !coversClock(group) {
			continue
		}
		proof := *group[0]
		proof.hour, proof.minute, proof.second = everyHour, everyMinute, everySecond
		days = append(days, &proof)
	}
	return days
}

// Keep hour/minute correlation. OR-ing each field independently would
// incorrectly fill holes such as the second half of every odd minute.
func coversClock(group []*compiledCalendar) bool {
	for h := range 24 {
		var seconds [60]fieldMask
		for _, c := range group {
			if !c.hour.has(h) {
				continue
			}
			// Accumulate seconds separately for each matching minute.
			// Each iteration removes the lowest remaining minute bit.
			for m := c.minute; m != 0; m &= m - 1 {
				seconds[m.next(0)] |= c.second
			}
		}
		for _, s := range seconds {
			if s != everySecond {
				return false
			}
		}
	}
	return true
}
