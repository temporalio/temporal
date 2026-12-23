package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/junit"
)

// reports collects what the JUnit reports of one shard say about the tests of some packages.
type reports struct {
	packages map[string]bool
	// ran maps package, then attempt, to the recorded durations.
	ran map[string]map[string]*attemptDurations
}

type attemptDurations struct {
	tests  map[string]float64
	leaves map[string]float64
}

func newReports(packages map[string]bool) *reports {
	return &reports{packages: packages, ran: make(map[string]map[string]*attemptDurations)}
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
			if !r.hasPackage(pkg) {
				pkg = suiteName
			}
			if !r.hasPackage(pkg) {
				continue
			}
			if err := r.addCase(pkg, tc); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *reports) hasPackage(pkg string) bool {
	_, ok := r.packages[pkg]
	return ok
}

func (r *reports) addCase(pkg string, tc junit.Testcase) error {
	// Keep a zero total for packages whose reports contain only skipped tests.
	if r.ran[pkg] == nil {
		r.ran[pkg] = make(map[string]*attemptDurations)
	}
	if tc.Skipped != nil {
		return nil
	}
	return recordDuration(r.ran[pkg], tc)
}

// addDurations adds the package totals and the longest measured run of each listed test.
func (r *reports) addDurations(durations map[testUnit]float64, units map[string]map[string]bool) {
	for pkg, attempts := range r.ran {
		durations[testUnit{pkg: pkg}] += packageSeconds(attempts)
		for name := range units[pkg] {
			if seconds, ok := r.duration(pkg, name); ok {
				unit := testUnit{pkg: pkg, name: name}
				durations[unit] = max(durations[unit], seconds)
			}
		}
	}
}

// packageSeconds sums the longest attempt of each non-skipped testcase on the shard.
func packageSeconds(attempts map[string]*attemptDurations) float64 {
	longest := make(map[string]float64)
	for _, attempt := range attempts {
		for name, seconds := range attempt.tests {
			longest[name] = max(longest[name], seconds)
		}
	}
	var total float64
	for _, name := range slices.Sorted(maps.Keys(longest)) {
		total += longest[name]
	}
	return total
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

// reportDurations sums package totals across shards and keeps each listed test's longest run.
func reportDurations(artifacts []github.FetchedArtifact, packages map[string]bool, units map[string]map[string]bool) (map[testUnit]float64, error) {
	durations := make(map[testUnit]float64)
	for _, artifact := range artifacts {
		if len(artifact.Paths) == 0 {
			return nil, errors.New("artifact contains no JUnit XML files")
		}
		r := newReports(packages)
		for _, path := range artifact.Paths {
			if err := r.addFile(path); err != nil {
				return nil, err
			}
		}
		r.addDurations(durations, units)
	}
	return durations, nil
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
