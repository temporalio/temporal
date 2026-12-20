package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/testshard/internal/lanes"
)

// shardReport holds all JUnit files from one artifact or offline directory.
type shardReport struct {
	name    string
	reports []*junit.Testsuites
}

type testUnit struct {
	pkg, name string
}

type shardEvidence struct {
	name      string
	index     int
	indexes   map[int]bool
	mentioned map[testUnit]bool
	skipped   map[testUnit]map[int]bool // Owner indexes from the skip messages.
}

// verify checks the shard reports of one variant. It returns the number of
// distinct sharding units and the sorted problems.
func verify(reports []shardReport, packages []string, expected map[string]map[string]bool) (int, []string) {
	allowed := make(map[string]bool, len(packages))
	units := make(map[testUnit]bool)
	for _, pkg := range packages {
		allowed[pkg] = true
		for name := range expected[pkg] {
			units[testUnit{pkg, name}] = true
		}
	}
	totals := make(map[int]bool)
	shards := make([]shardEvidence, 0, len(reports))
	for _, report := range reports {
		shard := collectEvidence(report, allowed, totals)
		shards = append(shards, shard)
		for unit := range shard.skipped {
			units[unit] = true
		}
	}
	slices.SortFunc(shards, func(a, b shardEvidence) int {
		return cmp.Or(cmp.Compare(a.index, b.index), strings.Compare(a.name, b.name))
	})
	problems := checkShardIndexes(shards, totals)
	for unit := range units {
		problems = append(problems, checkUnit(unit, shards)...)
	}
	slices.Sort(problems)
	return len(units), problems
}

func collectEvidence(report shardReport, allowed map[string]bool, totals map[int]bool) shardEvidence {
	shard := shardEvidence{
		name:      report.name,
		indexes:   make(map[int]bool),
		mentioned: make(map[testUnit]bool),
		skipped:   make(map[testUnit]map[int]bool),
	}
	for _, xml := range report.reports {
		for _, suite := range xml.Suites {
			suiteName, _ := junit.SplitAttempt(suite.Name)
			for _, tc := range suite.Testcases {
				pkg := tc.Classname
				if !allowed[pkg] {
					pkg = suiteName
				}
				if allowed[pkg] {
					shard.addCase(pkg, tc, totals)
				}
			}
		}
	}
	if len(shard.indexes) == 1 {
		for index := range shard.indexes {
			shard.index = index
		}
	}
	return shard
}

func (s *shardEvidence) addCase(pkg string, tc junit.Testcase, totals map[int]bool) {
	// A passing parent can have only its subtests recorded in the report.
	name, _ := junit.SplitAttempt(tc.Name)
	for {
		s.mentioned[testUnit{pkg, name}] = true
		slash := strings.LastIndexByte(name, '/')
		if slash < 0 {
			break
		}
		name = name[:slash]
	}
	if tc.Skipped == nil {
		return
	}
	for skip := range lanes.ParseSkips(tc.Skipped.Message) {
		s.indexes[skip.Index] = true
		totals[skip.Total] = true
		unit := testUnit{pkg, skip.Test}
		if s.skipped[unit] == nil {
			s.skipped[unit] = make(map[int]bool)
		}
		s.skipped[unit][skip.Owner] = true
	}
}

func checkShardIndexes(shards []shardEvidence, totals map[int]bool) []string {
	var problems []string
	seen := make(map[int]string)
	for _, shard := range shards {
		switch len(shard.indexes) {
		case 0:
			problems = append(problems, fmt.Sprintf("shard %q did not shard: no 'Skipping ... in test shard' message was found; check that the workflow sets TESTSHARD_COUNT and TESTSHARD_INDEX and that the tests honor them", shard.name))
		case 1:
			if previous, ok := seen[shard.index]; ok {
				problems = append(problems, fmt.Sprintf("duplicate shard index %d in %q and %q", shard.index, previous, shard.name))
			}
			seen[shard.index] = shard.name
		default:
			indexes := slices.Sorted(maps.Keys(shard.indexes))
			problems = append(problems, fmt.Sprintf("shard %q reports multiple shard indexes %v", shard.name, indexes))
		}
	}
	shardTotals := slices.Sorted(maps.Keys(totals))
	switch len(shardTotals) {
	case 0:
		return problems
	case 1:
		total := shardTotals[0]
		if total < 2 {
			return append(problems, fmt.Sprintf("invalid shard total %d in skip messages", total))
		}
		if len(shards) != total {
			problems = append(problems, fmt.Sprintf("expected %d shard reports, found %d", total, len(shards)))
		}
		return append(problems, checkIndexRange(seen, total)...)
	default:
		return append(problems, fmt.Sprintf("skip messages disagree on the shard total: %v", shardTotals))
	}
}

func checkIndexRange(seen map[int]string, total int) []string {
	var problems []string
	previous := 0
	for _, index := range slices.Sorted(maps.Keys(seen)) {
		if index < 1 || index > total {
			problems = append(problems, fmt.Sprintf("shard %q reports index %d outside 1..%d", seen[index], index, total))
			continue
		}
		problems = appendMissingIndexes(problems, previous+1, index-1)
		previous = index
	}
	if previous < total {
		problems = appendMissingIndexes(problems, previous+1, total)
	}
	return problems
}

func appendMissingIndexes(problems []string, first, last int) []string {
	switch {
	case first == last:
		return append(problems, fmt.Sprintf("missing shard index %d", first))
	case first < last:
		return append(problems, fmt.Sprintf("missing shard indexes %d through %d", first, last))
	default:
		return problems
	}
}

func checkUnit(unit testUnit, shards []shardEvidence) []string {
	var ran []string
	ranIndexes := make(map[int]bool)
	owners := make(map[int]bool)
	for _, shard := range shards {
		if skips, ok := shard.skipped[unit]; ok {
			maps.Copy(owners, skips)
			continue
		}
		if !shard.mentioned[unit] {
			continue
		}
		if shard.index > 0 {
			ranIndexes[shard.index] = true
			ran = append(ran, strconv.Itoa(shard.index))
		} else {
			ran = append(ran, strconv.Quote(shard.name))
		}
	}

	prefix := fmt.Sprintf("unit %s of package %s", unit.name, unit.pkg)
	if len(ran) == 0 && len(owners) == 0 {
		return []string{prefix + " is expected but no shard reported it"}
	}
	if len(ran) == 0 {
		return []string{prefix + " ran on no shard"}
	}
	var problems []string
	if len(ran) > 1 {
		problems = append(problems, fmt.Sprintf("%s ran on shards [%s]", prefix, strings.Join(ran, ", ")))
	}
	for owner := range owners {
		if !ranIndexes[owner] {
			problems = append(problems, fmt.Sprintf("%s did not run on its reported owner shard %d", prefix, owner))
		}
	}
	return problems
}
