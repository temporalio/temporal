package main

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"go.temporal.io/testx/junit"
)

var retrySuffix = regexp.MustCompile(` \(retry \d+\)$`)

// skipMessage is what testshard logs when a shard skips a test that another shard owns.
var skipMessage = regexp.MustCompile(`Skipping (\S+) in test shard \d+/\d+ \(it runs in \d+\)`)

// reportDurations returns the duration of every sharding unit that the reports show.
// A sharding unit is a test that some shard reports skipping, so a test that shards at its
// parent is one unit, and a test that runs on every shard is not a unit. The duration is the
// longest that a shard took to run it.
func reportDurations(paths []string, packages []string) (map[testUnit]float64, error) {
	durations := make(map[string]map[string]float64)
	skipped := make(map[string]map[string]bool)
	for _, pkg := range packages {
		durations[pkg] = make(map[string]float64)
		skipped[pkg] = make(map[string]bool)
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
				pkg := tc.Classname
				if _, ok := durations[pkg]; !ok {
					pkg = suite.Name
				}
				if _, ok := durations[pkg]; !ok {
					continue
				}
				if tc.Skipped != nil {
					for _, match := range skipMessage.FindAllStringSubmatch(tc.Skipped.Message, -1) {
						skipped[pkg][match[1]] = true
					}
					continue
				}
				if err := recordDuration(durations[pkg], tc); err != nil {
					return nil, err
				}
			}
		}
	}
	units := make(map[testUnit]float64)
	for pkg, names := range skipped {
		for name := range names {
			if seconds, ok := durations[pkg][name]; ok {
				units[testUnit{pkg: pkg, name: name}] = seconds
			}
		}
	}
	return units, nil
}

func recordDuration(times map[string]float64, tc junit.Testcase) error {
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
