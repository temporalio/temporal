package main

import (
	"path/filepath"
	"testing"

	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type verifySuite struct {
	parallelsuite.Suite[*verifySuite]
}

func TestVerify(t *testing.T) {
	parallelsuite.Run(t, &verifySuite{})
}

func (s *verifySuite) TestCompleteness() {
	tests := []struct {
		name string
		dirs []string
		edit func([]shardReport)
		want []string
	}{
		{
			name: "two shards",
			dirs: []string{"shard-1", "shard-2"},
		},
		{
			name: "unit ran on no shard",
			dirs: []string{"shard-1", "zero-owner"},
			want: []string{"unit TestRight of package example.com/lane ran on no shard"},
		},
		{
			name: "unit ran on multiple shards",
			dirs: []string{"shard-1", "shard-2", "extra-shard"},
			edit: func(reports []shardReport) {
				reports[0].reports[0].Suites[0].Testcases[1].Skipped.Message = "Skipping TestRight in test shard 1/3 (it runs in 2)"
				reports[1].reports[0].Suites[0].Testcases[0].Skipped.Message = "Skipping TestLeft in test shard 2/3 (it runs in 1)"
			},
			want: []string{"unit TestLeft of package example.com/lane ran on shards [1, 3]"},
		},
		{
			name: "sharding was not applied",
			dirs: []string{"unsharded"},
			want: []string{`shard "unsharded" did not shard: no 'Skipping ... in test shard' message was found; check that the workflow sets TESTSHARD_COUNT and TESTSHARD_INDEX and that the tests honor them`},
		},
		{
			name: "duplicate shard index",
			dirs: []string{"shard-1", "shard-2"},
			edit: func(reports []shardReport) {
				reports[1].reports[0].Suites[0].Testcases[0].Skipped.Message = "Skipping TestLeft in test shard 1/2 (it runs in 1)"
			},
			want: []string{
				`duplicate shard index 1 in "shard-1" and "shard-2"`,
				"missing shard index 2",
				"unit TestRight of package example.com/lane did not run on its reported owner shard 2",
			},
		},
		{
			name: "missing shard",
			dirs: []string{"shard-1"},
			want: []string{
				"expected 2 shard reports, found 1",
				"missing shard index 2",
				"unit TestRight of package example.com/lane ran on no shard",
			},
		},
		{
			name: "multiple indexes in one report",
			dirs: []string{"shard-1", "shard-2"},
			edit: func(reports []shardReport) {
				reports[1].reports[0].Suites[0].Testcases[0].Skipped.Message += "\nSkipping TestLeft in test shard 1/2 (it runs in 1)"
			},
			want: []string{
				"missing shard index 2",
				`shard "shard-2" reports multiple shard indexes [1 2]`,
				"unit TestRight of package example.com/lane did not run on its reported owner shard 2",
			},
		},
		{
			name: "different shard totals",
			dirs: []string{"shard-1", "shard-2"},
			edit: func(reports []shardReport) {
				reports[1].reports[0].Suites[0].Testcases[0].Skipped.Message = "Skipping TestLeft in test shard 2/3 (it runs in 1)"
			},
			want: []string{"skip messages disagree on the shard total: [2 3]"},
		},
		{
			name: "wrong owner",
			dirs: []string{"shard-1", "shard-2"},
			edit: func(reports []shardReport) {
				reports[1].reports[0].Suites[0].Testcases[0].Skipped.Message = "Skipping TestLeft in test shard 2/2 (it runs in 2)"
			},
			want: []string{"unit TestLeft of package example.com/lane did not run on its reported owner shard 2"},
		},
		{
			name: "retried unit counts once",
			dirs: []string{"retried", "shard-2"},
		},
		{
			name: "genuine skip counts as selected",
			dirs: []string{"genuine-skip", "shard-2"},
		},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *verifySuite) {
			reports, err := readDirectories(reportDirs(tt.dirs...))
			s.NoError(err)
			for i, name := range tt.dirs {
				reports[i].name = name
			}
			if tt.edit != nil {
				tt.edit(reports)
			}
			_, problems := verify(reports, lanes.Lane{Packages: []string{"example.com/lane"}}, nil)
			s.Equal(tt.want, problems)
		})
	}
}

func (s *verifySuite) TestExpectedUnits() {
	const pkg = "example.com/lane"
	const name = "TestListed"
	expected := map[string]map[string]bool{
		pkg:                     {name: true},
		"example.com/elsewhere": {"TestOutsideLane": true},
	}
	for _, tc := range []struct {
		name string
		runs int
		want []string
	}{
		{
			name: "absent from all reports",
			want: []string{"unit TestListed of package example.com/lane is expected but no shard reported it"},
		},
		{name: "ran once without skip evidence", runs: 1},
		{
			name: "ran twice without skip evidence",
			runs: 2,
			want: []string{"unit TestListed of package example.com/lane ran on shards [1, 2]"},
		},
	} {
		s.Run(tc.name, func(s *verifySuite) {
			reports, err := readDirectories(reportDirs("shard-1", "shard-2"))
			s.NoError(err)
			for _, report := range reports[:tc.runs] {
				suite := &report.reports[0].Suites[0]
				suite.Testcases = append(suite.Testcases, junit.Testcase{Classname: pkg, Name: name})
			}
			// This case never emitted a sharding skip and need not appear in the list.
			suite := &reports[0].reports[0].Suites[0]
			suite.Testcases = append(suite.Testcases, junit.Testcase{Classname: pkg, Name: "TestDynamic"})
			units, problems := verify(reports, lanes.Lane{Packages: []string{pkg}}, expected)
			s.Equal(3, units)
			s.Equal(tc.want, problems)
		})
	}
}

func reportDirs(names ...string) []string {
	dirs := make([]string, 0, len(names))
	for _, name := range names {
		dirs = append(dirs, filepath.Join("testdata", "reports", name))
	}
	return dirs
}
