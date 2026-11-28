package main

import (
	"archive/zip"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var retrySuffix = regexp.MustCompile(` \(retry \d+\)$`)

type junitSuite struct {
	Name  string      `xml:"name,attr"`
	Cases []junitCase `xml:"testcase"`
}

type junitCase struct {
	Name    string    `xml:"name,attr"`
	Package string    `xml:"classname,attr"`
	Time    string    `xml:"time,attr"`
	Skipped *struct{} `xml:"skipped"`
}

func reportDurations(files []*zip.File, packages []string, depth int) (map[testUnit]float64, error) {
	observed := make(map[string]map[string]float64)
	for _, pkg := range packages {
		observed[pkg] = make(map[string]float64)
	}
	reports := 0
	for _, file := range files {
		if file.FileInfo().IsDir() || !strings.EqualFold(path.Ext(file.Name), ".xml") {
			continue
		}
		reports++
		report, err := file.Open()
		if err != nil {
			return nil, err
		}
		err = readReport(report, observed)
		_ = report.Close()
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", file.Name, err)
		}
	}
	if reports == 0 {
		return nil, errors.New("artifact contains no JUnit XML files")
	}
	return shardingUnits(observed, depth), nil
}

func readReport(report io.Reader, observed map[string]map[string]float64) error {
	var document struct {
		XMLName xml.Name
		junitSuite
		Suites []junitSuite `xml:"testsuite"`
	}
	decoder := xml.NewDecoder(report)
	if err := decoder.Decode(&document); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, report); err != nil {
		return err
	}
	suites := document.Suites
	switch document.XMLName.Local {
	case "testsuite":
		suites = []junitSuite{document.junitSuite}
	case "testsuites":
	default:
		return fmt.Errorf("unexpected JUnit root %q", document.XMLName.Local)
	}
	for _, suite := range suites {
		for _, tc := range suite.Cases {
			if err := recordDuration(observed, suite.Name, tc); err != nil {
				return err
			}
		}
	}
	return nil
}

func recordDuration(observed map[string]map[string]float64, suite string, tc junitCase) error {
	times := observed[tc.Package]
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
