package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"

	"go.temporal.io/testx/junit"
)

// attemptSuffix is what the test runner appends to the names of a retried attempt's suites and
// test cases. The first attempt has none.
var attemptSuffix = regexp.MustCompile(`^(.*?)(?: \(retry (\d+)\))?(?: \(final\))?$`)

// attemptName is the name of a suite or test case without its attempt suffix, and the attempt it
// belongs to.
type attemptName struct{ name, attempt string }

func splitAttempt(name string) attemptName {
	match := attemptSuffix.FindStringSubmatch(name)
	return attemptName{name: match[1], attempt: match[2]}
}

// skipMessage is what testshard logs when a shard skips a test that another shard owns.
var skipMessage = regexp.MustCompile(`Skipping (\S+) in test shard \d+/(\d+) \(it runs in \d+\)`)

// reports collects what the JUnit reports of one run say about the tests of some packages.
type reports struct {
	// ran maps package, then attempt, then test name to the duration.
	ran map[string]map[string]map[string]float64
	// skipped holds, by package, the names that a shard skipped because another shard owns them.
	skipped map[string]map[string]bool
	shards  int
}

func newReports(packages []string) *reports {
	r := &reports{
		ran:     make(map[string]map[string]map[string]float64),
		skipped: make(map[string]map[string]bool),
	}
	for _, pkg := range packages {
		r.ran[pkg] = make(map[string]map[string]float64)
		r.skipped[pkg] = make(map[string]bool)
	}
	return r
}

func (r *reports) addFile(path string) error {
	report, err := junit.Read(path)
	if err != nil {
		return fmt.Errorf("reading %s: %w", filepath.Base(path), err)
	}
	for _, suite := range report.Suites {
		suiteName := splitAttempt(suite.Name).name
		for _, tc := range suite.Testcases {
			pkg := tc.Classname
			if _, ok := r.ran[pkg]; !ok {
				pkg = suiteName
			}
			if _, ok := r.ran[pkg]; !ok {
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
		return recordDuration(r.ran[pkg], tc)
	}
	for _, match := range skipMessage.FindAllStringSubmatch(tc.Skipped.Message, -1) {
		total, err := strconv.Atoi(match[2])
		if err != nil || total < 2 || (r.shards != 0 && r.shards != total) {
			return fmt.Errorf("reports disagree on the shard count: %d and %q", r.shards, match[2])
		}
		r.shards = total
		r.skipped[pkg][match[1]] = true
	}
	return nil
}

// units returns the sharding units and their durations. A unit nested under another unit is
// dropped, because its time is already part of the outer one.
func (r *reports) units() map[testUnit]float64 {
	units := make(map[testUnit]float64)
	for pkg, names := range r.skipped {
		for name := range names {
			if seconds, ok := r.duration(pkg, name); ok {
				units[testUnit{pkg: pkg, name: name}] = seconds
			}
		}
	}
	for unit := range units {
		outer := func(name string) bool { _, ok := units[testUnit{pkg: unit.pkg, name: name}]; return ok }
		if nestedUnit(unit.name, outer) {
			delete(units, unit)
		}
	}
	return units
}

// duration returns the longest that any attempt took to run the test. A passing parent has no
// case of its own, so its duration within an attempt is the sum of its leaf subtests.
func (r *reports) duration(pkg, name string) (float64, bool) {
	longest, found := 0.0, false
	for _, attempt := range r.ran[pkg] {
		seconds, ok := attempt[name]
		if !ok {
			seconds, ok = leafSeconds(attempt)[name]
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
func reportDurations(paths []string, packages []string) (map[testUnit]float64, int, error) {
	if len(paths) == 0 {
		return nil, 0, errors.New("artifact contains no JUnit XML files")
	}
	r := newReports(packages)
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

func recordDuration(attempts map[string]map[string]float64, tc junit.Testcase) error {
	split := splitAttempt(tc.Name)
	name, attempt := split.name, split.attempt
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
	if attempts[attempt] == nil {
		attempts[attempt] = make(map[string]float64)
	}
	attempts[attempt][name] = max(attempts[attempt][name], seconds)
	return nil
}
