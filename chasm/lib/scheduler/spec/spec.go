// Package spec computes the next action time for a canonical Temporal schedule.
//
// [CompileCanonical] borrows the validated schedule and its resolved time zone.
// The caller must keep the schedule immutable. A [CompiledSpec] can serve
// concurrent lookups. Each call supplies its own limits and cursor. The plan
// retains no results or progress between calls.
//
// [CompiledSpec.GetNextTime] finds the earliest calendar or interval match
// after the cursor, discards excluded matches, then applies deterministic jitter.
// The next raw match bounds jitter even when that match is excluded. Skipping
// a run of exclusions must preserve the warning and hard iteration limits.
//
// Server lookups preserve the existing scheduler's start-time rounding,
// interval phases and handling of missing or repeated local hours. This lets
// different services evaluate the same stored schedule during a rollout.
package spec

import (
	"errors"
	"math"
	"time"

	"github.com/dgryski/go-farm"
	schedulepb "go.temporal.io/api/schedule/v1"
)

// DefaultWarnIterations is the warning threshold when no positive value is configured.
const DefaultWarnIterations = 24 * 60 * 60

type (
	// CompiledSpec holds the immutable lookup plan for one schedule.
	CompiledSpec struct {
		serverSemantics bool
		weeklyUTC       int32 // Unix week phase plus one, zero selects general search
		denseUTC        bool
		blocks          []exclusionBlock
		spec            *schedulepb.ScheduleSpec
		tz              *time.Location
		intervals       []compiledInterval
		calendar        []*compiledCalendar
		excludes        []*compiledCalendar
		fullDays        []*compiledCalendar
	}

	// Limits applies to one lookup. A nonpositive Warn uses DefaultWarnIterations.
	// A nonpositive Max disables the hard iteration cap.
	Limits struct {
		Warn int
		Max  int
	}

	// GetNextTimeResult holds the nominal and jittered times for one action.
	GetNextTimeResult struct {
		Nominal time.Time // scheduled time before adding jitter
		Next    time.Time // scheduled time after adding jitter
		// ComputeLimitWarning reports that the search crossed the warning
		// threshold. Callers can report it without stopping the schedule.
		ComputeLimitWarning bool
	}
)

// ErrComputeLimitExceeded is returned by GetNextTime when the search for the next matching time
// hits the hard compute iteration bound before finding a non-excluded time.
var ErrComputeLimitExceeded = errors.New(
	"schedule spec next-time search exceeded the compute iteration limit",
)

// CompileCanonical borrows the server's validated, private canonical copy.
// Server schedules can be empty or contain impossible dates. They must remain
// readable even though the standalone compiler rejects those inputs.
func CompileCanonical(s *schedulepb.ScheduleSpec, tz *time.Location) *CompiledSpec {
	cs := &CompiledSpec{spec: s, tz: tz, serverSemantics: true}
	for _, c := range s.GetStructuredCalendar() {
		cs.calendar = append(cs.calendar, newCompiledCalendar(c, tz))
	}
	for _, c := range s.GetExcludeStructuredCalendar() {
		cs.excludes = append(cs.excludes, newCompiledCalendar(c, tz))
	}
	for _, iv := range s.GetInterval() {
		cs.intervals = append(cs.intervals, compileInterval(iv))
	}
	cs.prepare(s.GetStructuredCalendar())
	return cs
}

func (cs *CompiledSpec) prepare(metadata []*schedulepb.StructuredCalendarSpec) {
	cs.blocks = indexExclusions(cs.excludes)
	// Local calendar rules retry repeated hours independently. Merging them
	// or jumping past exclusions could change which wall times are visited.
	if cs.serverSemantics && cs.tz != time.UTC && len(cs.calendar) > 0 {
		return
	}
	cs.calendar = mergeCalendars(cs.calendar, metadata)
	cs.fullDays = fullDays(cs.excludes)
	cs.denseUTC = cs.hasDenseUTCExclusions()
	if cs.tz == time.UTC && len(cs.calendar) == 1 && len(cs.intervals) == 0 {
		cs.weeklyUTC = cs.calendar[0].weeklyPhase()
	}
}

// GetNextTime returns the first match beyond the supplied cursor and applies jitter
// using jitterSeed. When no match remains, both times are zero. The warning
// flag can still be set if the search crossed its threshold before exhaustion.
func (cs *CompiledSpec) GetNextTime(
	seed string,
	after time.Time,
	limits Limits,
) (GetNextTimeResult, error) {
	return cs.getNextTime(nil, seed, after, limits)
}

// GetNextTimeWithCheckpoint lets a caller interrupt a long lookup, including
// inside a calendar scan or jitter lookahead. An interruption never reports
// a partially computed match or successful exhaustion.
func (cs *CompiledSpec) GetNextTimeWithCheckpoint(
	seed string,
	after time.Time,
	limits Limits,
	checkpoint func() error,
) (GetNextTimeResult, error) {
	var interrupted error
	stop := func() bool {
		if interrupted == nil {
			interrupted = checkpoint()
		}
		return interrupted != nil
	}
	result, err := cs.getNextTime(stop, seed, after, limits)
	if interrupted != nil {
		return GetNextTimeResult{}, interrupted
	}
	return result, err
}

type searchStop func() bool

func (stop searchStop) canceled() bool { return stop != nil && stop() }

func (cs *CompiledSpec) clampStart(after time.Time) time.Time {
	// The standalone calculator respects fractional starts. The server includes
	// the entire first second, including for histories written before rollout.
	precision := time.Nanosecond
	if cs.serverSemantics {
		precision = time.Second
	}
	if lower := cs.spec.GetStartTime().AsTime().Add(-precision); after.Before(lower) {
		return lower
	}
	return after
}

func (cs *CompiledSpec) getNextTime(
	stop searchStop,
	seed string,
	after time.Time,
	limits Limits,
) (GetNextTimeResult, error) {
	after = cs.clampStart(after)
	pastEndTime := func(t time.Time) bool {
		return cs.spec.GetEndTime() != nil && t.After(cs.spec.GetEndTime().AsTime()) || t.Year() > maxCalendarYear
	}
	warnIterations := limits.Warn
	if warnIterations <= 0 {
		warnIterations = DefaultWarnIterations
	}
	maxIterations := limits.Max
	unlimited := maxIterations <= 0

	var warned bool
	var nominal time.Time
	for iterations := int64(0); nominal.IsZero() || cs.excludedDuring(stop, nominal); iterations++ {
		if stop.canceled() {
			return GetNextTimeResult{}, nil
		}
		// For a proven one-second stream the skipped population is exact,
		// including the boundary at which a configured limit would fire.
		if iterations > 0 && cs.denseUTC {
			last := cs.skipExcludedUTC(stop, after)
			iterations += last.Unix() - after.Unix()
			after = last
		}
		if !unlimited && iterations >= int64(maxIterations) {
			return GetNextTimeResult{ComputeLimitWarning: true}, ErrComputeLimitExceeded
		}
		if iterations >= int64(warnIterations) {
			warned = true
			// A configured cap counts raw candidates, including rejected ones.
			if unlimited && !cs.denseUTC {
				after = cs.skipExcludedYear(stop, after)
			}
		}
		nominal = cs.raw(stop, after)
		after = nominal

		if nominal.IsZero() || pastEndTime(nominal) {
			return GetNextTimeResult{ComputeLimitWarning: warned}, nil
		}
	}

	result := GetNextTimeResult{Nominal: nominal, Next: nominal, ComputeLimitWarning: warned}
	maxJitter := cs.spec.GetJitter().AsDuration()
	if maxJitter < time.Millisecond {
		return result, nil
	}
	// Even an excluded occurrence bounds jitter. Look ahead before filtering.
	if following := cs.raw(stop, nominal); !following.IsZero() {
		maxJitter = min(maxJitter, following.Sub(nominal))
	}
	result.Next = cs.addJitter(seed, nominal, maxJitter)
	return result, nil
}

// raw finds the earliest candidate before exclusions and jitter.
func (cs *CompiledSpec) raw(stop searchStop, after time.Time) time.Time {
	tsSec := after.Unix()
	if cs.weeklyUTC != 0 {
		next := (compiledInterval{every: 7 * 86400, phase: int64(cs.weeklyUTC - 1)}).next(tsSec)
		t := time.Unix(next, 0).UTC()
		// A nonexistent successor beyond the calendar horizon cannot cap jitter.
		if t.Year() > maxCalendarYear {
			return time.Time{}
		}
		return t
	}
	var minTimestamp int64 = math.MaxInt64
	for i := range len(cs.calendar) + len(cs.intervals) {
		if stop.canceled() {
			return time.Time{}
		}
		minTimestamp = min(minTimestamp, cs.sourceNext(stop, after, i))
	}
	if minTimestamp == math.MaxInt64 {
		return time.Time{}
	}
	return time.Unix(minTimestamp, 0).UTC()
}

func (cs *CompiledSpec) sourceNext(stop searchStop, after time.Time, i int) int64 {
	if i < len(cs.calendar) {
		var next time.Time
		if cs.serverSemantics {
			next = cs.calendar[i].nextWall(stop, after.In(cs.tz))
		} else {
			next = cs.calendar[i].nextDuring(stop, after)
		}
		if next.IsZero() {
			return math.MaxInt64
		}
		return next.Unix()
	}
	iv := cs.intervals[i-len(cs.calendar)]
	tsSec := after.Unix()
	if cs.serverSemantics {
		// Older servers truncate toward zero before the first phase.
		return ((tsSec-iv.phase)/iv.every+1)*iv.every + iv.phase
	}
	return iv.next(tsSec)
}

// compiledInterval stores the interval and phase in whole seconds.
type compiledInterval struct{ every, phase int64 }

func compileInterval(iv *schedulepb.IntervalSpec) compiledInterval {
	interval := max(int64(iv.Interval.AsDuration()/time.Second), 1)
	phase := max(int64(iv.Phase.AsDuration()/time.Second), 0)
	return compiledInterval{interval, phase}
}

func (iv compiledInterval) next(tsSec int64) int64 {
	interval, phase := iv.every, iv.phase
	// Round toward negative infinity for cursors before the first phase.
	q := (tsSec - phase) / interval
	if tsSec < phase && (tsSec-phase)%interval != 0 {
		q--
	}
	return (q+1)*interval + phase
}

// Adds jitter to a nominal time, deterministically (by hashing the given time and a seed).
func (cs *CompiledSpec) addJitter(
	seed string,
	nominal time.Time,
	maxJitter time.Duration,
) time.Time {
	maxJitter = max(maxJitter, 0)

	buf := make([]byte, 0, 16+len(seed))
	bin, err := nominal.AppendBinary(buf)
	if err != nil {
		return nominal
	}

	bin = append(bin, seed...)

	// Treat the 32-bit fingerprint as a fraction of 2^32. Multiplying
	// by the jitter bound and taking the high 32 bits maps it into [0, ms).
	// For example, a fingerprint of 2^31 selects half the bound. Both
	// factors fit in 32 bits, so the product fits in uint64.
	fp := uint64(farm.Fingerprint32(bin))
	ms := min(uint64(maxJitter.Milliseconds()), math.MaxUint32)
	jitter := time.Duration((fp*ms)>>32) * time.Millisecond
	return nominal.Add(jitter)
}
