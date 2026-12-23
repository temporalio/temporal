package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"

	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/testshard/internal/lanes"
)

// reports collects what the JUnit reports of one run say about the tests of some packages.
type reports struct {
	lane lanes.Lane
	// ran maps package, then attempt, to the recorded durations.
	ran map[string]map[string]*attemptDurations
	// skipped holds, by package, the names that a shard skipped because another shard owns them.
	skipped map[string]map[string]bool
	shards  int
}

type attemptDurations struct {
	tests  map[string]float64
	leaves map[string]float64
}

func newReports(lane lanes.Lane) *reports {
	return &reports{
		lane:    lane,
		ran:     make(map[string]map[string]*attemptDurations),
		skipped: make(map[string]map[string]bool),
	}
}

func (r *reports) addFile(path string) error {
	report, err := junit.Read(path)
	if err != nil {
		return fmt.Errorf("reading %s: %w", filepath.Base(path), err)
	}
	for _, suite := range report.Suites {
		suiteName, _ := junit.SplitAttempt(suite.Name)
		for _, tc := range suite.Testcases {
			pkg := tc.Classname
			if !r.lane.Contains(pkg) {
				pkg = suiteName
			}
			if !r.lane.Contains(pkg) {
				continue
			}
			if err := r.addCase(pkg, tc); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *reports) addCase(pkg string, tc junit.Testcase) error {
	if tc.Skipped == nil {
		if r.ran[pkg] == nil {
			r.ran[pkg] = make(map[string]*attemptDurations)
		}
		return recordDuration(r.ran[pkg], tc)
	}
	for test, shards := range lanes.ParseSkip(tc.Skipped.Message) {
		total, err := strconv.Atoi(shards)
		if err != nil || total < 2 {
			return fmt.Errorf("invalid shard count %q in skip message", shards)
		}
		if r.shards != 0 && r.shards != total {
			return fmt.Errorf("reports disagree on the shard count: %d and %q", r.shards, shards)
		}
		r.shards = total
		if r.skipped[pkg] == nil {
			r.skipped[pkg] = make(map[string]bool)
		}
		r.skipped[pkg][test] = true
	}
	return nil
}

// units returns the sharding units and their durations. A unit nested under another unit is
// dropped, because its time is already part of the outer one.
func (r *reports) units() map[testUnit]float64 {
	units := make(map[testUnit]float64)
	for pkg, names := range r.skipped {
		measured := make(map[string]float64, len(names))
		for name := range names {
			if seconds, ok := r.duration(pkg, name); ok {
				measured[name] = seconds
			}
		}
		pruneNestedUnits(measured)
		for name, seconds := range measured {
			units[testUnit{pkg: pkg, name: name}] = seconds
		}
	}
	return units
}

// duration returns the longest that any attempt took to run the test. A passing parent has no
// case of its own, so its duration within an attempt is the sum of its leaf subtests.
func (r *reports) duration(pkg, name string) (float64, bool) {
	longest, found := 0.0, false
	for _, attempt := range r.ran[pkg] {
		seconds, ok := attempt.tests[name]
		if !ok {
			if attempt.leaves == nil {
				attempt.leaves = leafSeconds(attempt.tests)
			}
			seconds, ok = attempt.leaves[name]
		}
		if ok {
			longest, found = max(longest, seconds), true
		}
	}
	return longest, found
}

// reportDurations returns the duration of every sharding unit that the reports show, and the
// number of shards that the reports say the run had. A run that never skipped for sharding
// reports zero. A sharding unit is a test that some shard reports skipping, so a test that
// shards at its parent is one unit, and a test that runs on every shard is not a unit. The
// duration is how long the shard that ran it took, and the longest attempt stands for a retried
// test.
func reportDurations(paths []string, lane lanes.Lane) (map[testUnit]float64, int, error) {
	if len(paths) == 0 {
		return nil, 0, errors.New("artifact contains no JUnit XML files")
	}
	r := newReports(lane)
	for _, path := range paths {
		if err := r.addFile(path); err != nil {
			return nil, 0, err
		}
	}
	return r.units(), r.shards, nil
}

// nestedUnit reports whether a proper ancestor of name is a unit.
func nestedUnit(name string, isUnit func(string) bool) bool {
	for i := range len(name) {
		if name[i] == '/' && isUnit(name[:i]) {
			return true
		}
	}
	return false
}

// leafSeconds sums, for each name that has subtests, the durations of its leaf descendants.
func leafSeconds(ran map[string]float64) map[string]float64 {
	parents := make(map[string]bool)
	for name := range ran {
		for i := range len(name) {
			if name[i] == '/' {
				parents[name[:i]] = true
			}
		}
	}
	sums := make(map[string]float64)
	for _, name := range slices.Sorted(maps.Keys(ran)) { // sorted so that the float sums are reproducible
		if parents[name] {
			continue
		}
		for i := range len(name) {
			if name[i] == '/' {
				sums[name[:i]] += ran[name]
			}
		}
	}
	return sums
}

func recordDuration(attempts map[string]*attemptDurations, tc junit.Testcase) error {
	name, attempt := junit.SplitAttempt(tc.Name)
	if name == "" {
		return nil
	}
	var seconds float64
	if tc.Time != "" {
		var err error
		seconds, err = strconv.ParseFloat(tc.Time, 64)
		if err != nil || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
			return fmt.Errorf("invalid JUnit duration %q for %q", tc.Time, tc.Name)
		}
	}
	durations, ok := attempts[attempt]
	if !ok {
		durations = &attemptDurations{tests: make(map[string]float64)}
		attempts[attempt] = durations
	}
	durations.tests[name] = max(durations.tests[name], seconds)
	durations.leaves = nil
	return nil
}
