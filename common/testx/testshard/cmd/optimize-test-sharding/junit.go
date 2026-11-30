package main

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go.temporal.io/testx/junit"
)

var retrySuffix = regexp.MustCompile(` \(retry \d+\)$`)

func reportDurations(paths []string, packages []string, depth int) (map[testUnit]float64, error) {
	observed := make(map[string]map[string]float64)
	for _, pkg := range packages {
		observed[pkg] = make(map[string]float64)
	}
	if len(paths) == 0 {
		return nil, errors.New("artifact contains no JUnit XML files")
	}
	for _, path := range paths {
		report, err := junit.Read(path)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", filepath.Base(path), err)
		}
		for _, suite := range report.Suites {
			for _, tc := range suite.Testcases {
				if err := recordDuration(observed, suite.Name, tc); err != nil {
					return nil, err
				}
			}
		}
	}
	return shardingUnits(observed, depth), nil
}

func recordDuration(observed map[string]map[string]float64, suite string, tc junit.Testcase) error {
	times := observed[tc.Classname]
	if times == nil {
		times = observed[suite]
	}
	if tc.Skipped != nil || times == nil {
		return nil
	}
	name := retrySuffix.ReplaceAllString(strings.TrimSuffix(tc.Name, " (final)"), "")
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
	times[name] = max(times[name], seconds)
	return nil
}

// Nested subtests share their owning test’s sharding unit.
// Parent durations already include their subtests, so aggregate leaf durations.
func shardingUnits(observed map[string]map[string]float64, depth int) map[testUnit]float64 {
	units := make(map[testUnit]float64)
	for pkg, times := range observed {
		names := make([]string, 0, len(times))
		for name := range times {
			names = append(names, name)
		}
		slices.Sort(names)
		for i, name := range names {
			if j, _ := slices.BinarySearch(names[i+1:], name+"/"); i+1+j < len(names) && strings.HasPrefix(names[i+1+j], name+"/") {
				continue
			}
			parts := strings.Split(name, "/")
			unit := strings.Join(parts[:min(len(parts), depth)], "/")
			units[testUnit{pkg: pkg, name: unit}] += times[name]
		}
	}
	return units
}
