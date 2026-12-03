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

// splitAttempt returns name without its attempt suffix, and the attempt it belongs to.
func splitAttempt(name string) (string, string) {
	match := attemptSuffix.FindStringSubmatch(name)
	return match[1], match[2]
}

// skipMessage is what testshard logs when a shard skips a test that another shard owns.
var skipMessage = regexp.MustCompile(`Skipping (\S+) in test shard \d+/(\d+) \(it runs in \d+\)`)

// reportDurations returns the duration of every sharding unit that the reports show, and the
// number of shards that the reports say the run had. A run that never skipped for sharding
// reports zero.
// A sharding unit is a test that some shard reports skipping, so a test that shards at its
// parent is one unit, and a test that runs on every shard is not a unit. The duration is how
// long the shard that ran it took, and the longest attempt stands for a retried test. A passing
// parent has no case of its own in the reports, so its duration is the sum of its leaf subtests
// in the same attempt. A unit nested under another unit is dropped, because its time is already
// part of the outer one.
func reportDurations(paths []string, packages []string) (map[testUnit]float64, int, error) {
	// ran maps package, then attempt, then test name to the duration.
	ran := make(map[string]map[string]map[string]float64)
	skipped := make(map[string]map[string]bool)
	for _, pkg := range packages {
		ran[pkg] = make(map[string]map[string]float64)
		skipped[pkg] = make(map[string]bool)
	}
	if len(paths) == 0 {
		return nil, 0, errors.New("artifact contains no JUnit XML files")
	}
	shards := 0
	for _, path := range paths {
		report, err := junit.Read(path)
		if err != nil {
			return nil, 0, fmt.Errorf("reading %s: %w", filepath.Base(path), err)
		}
		for _, suite := range report.Suites {
			suiteName, _ := splitAttempt(suite.Name)
			for _, tc := range suite.Testcases {
				pkg := tc.Classname
				if _, ok := ran[pkg]; !ok {
					pkg = suiteName
				}
				if _, ok := ran[pkg]; !ok {
					continue
				}
				if tc.Skipped != nil {
					for _, match := range skipMessage.FindAllStringSubmatch(tc.Skipped.Message, -1) {
						skipped[pkg][match[1]] = true
						total, err := strconv.Atoi(match[2])
						if err != nil || total < 2 || (shards != 0 && shards != total) {
							return nil, 0, fmt.Errorf("reports disagree on the shard count: %d and %q", shards, match[2])
						}
						shards = total
					}
					continue
				}
				if err := recordDuration(ran[pkg], tc); err != nil {
					return nil, 0, err
				}
			}
		}
	}
	units := make(map[testUnit]float64)
	for pkg, names := range skipped {
		for name := range names {
			for _, attempt := range ran[pkg] {
				seconds, ok := attempt[name]
				if !ok {
					seconds, ok = leafSeconds(attempt)[name]
				}
				if ok {
					unit := testUnit{pkg: pkg, name: name}
					units[unit] = max(units[unit], seconds)
				}
			}
		}
	}
	for unit := range units {
		if nestedUnit(unit.name, func(outer string) bool { _, ok := units[testUnit{pkg: unit.pkg, name: outer}]; return ok }) {
			delete(units, unit)
		}
	}
	return units, shards, nil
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
	name, attempt := splitAttempt(tc.Name)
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
