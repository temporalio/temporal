package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/testx/testshard/internal/lanes"
)

func (s *verifySuite) TestRunOffline() {
	tests := []struct {
		name  string
		dirs  []string
		units map[string]bool
		err   error
		want  string
	}{
		{
			name:  "success",
			dirs:  []string{"shard-2", "shard-1"},
			units: map[string]bool{"TestLeft": true, "TestRight": true},
			want:  "offline: OK (2 shards, 2 units checked)\n",
		},
		{
			name: "failure",
			dirs: []string{"shard-1", "zero-owner"},
			err:  errVerification,
			want: "offline:\n  unit TestRight of package example.com/lane ran on no shard\n",
		},
		{
			name:  "expected unit not reported",
			dirs:  []string{"shard-1", "shard-2"},
			units: map[string]bool{"TestUnreported": true},
			err:   errVerification,
			want:  "offline:\n  unit TestUnreported of package example.com/lane is expected but no shard reported it\n",
		},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *verifySuite) {
			var output bytes.Buffer
			file := filepath.Join("testdata", "test-shard.yml")
			args := []string{"-file", file, "-lane", "functional", "-run", "offline"}
			list := func(_ context.Context, packages map[string]bool, tags []string, configFile string, timeout time.Duration) (map[string]map[string]bool, error) {
				s.Equal(map[string]bool{"example.com/lane": true}, packages)
				s.Equal([]string{"test_dep"}, tags)
				s.Equal(file, configFile)
				s.Equal(10*time.Second, timeout)
				return map[string]map[string]bool{"example.com/lane": tt.units}, nil
			}
			err := run(s.Context(), append(args, reportDirs(tt.dirs...)...), &output, inspectSplitLane, list)
			s.ErrorIs(err, tt.err)
			s.Equal(tt.want, output.String())
		})
	}
}

func (s *verifySuite) TestExpectedFlag() {
	for _, tc := range []struct {
		name     string
		contents string
		want     string
		wantErr  string
	}{
		{
			name:     "valid file",
			contents: "example.com/lane\tTestUnreported\n",
			want:     "offline:\n  unit TestUnreported of package example.com/lane is expected but no shard reported it\n",
		},
		{name: "unreadable file", wantErr: "reading -expected: open "},
		{name: "malformed file", contents: "bad line\n", wantErr: ":1: expected a package path and test name"},
	} {
		s.Run(tc.name, func(s *verifySuite) {
			path := filepath.Join(s.T().TempDir(), "units.tsv")
			if tc.contents != "" {
				s.NoError(os.WriteFile(path, []byte(tc.contents), 0o600))
			}
			var output bytes.Buffer
			args := []string{"-file", filepath.Join("testdata", "test-shard.yml"), "-lane", "functional", "-expected", path}
			list := func(context.Context, map[string]bool, []string, string, time.Duration) (map[string]map[string]bool, error) {
				return nil, errors.New("the verifier invoked the dry run with -expected")
			}
			err := run(s.Context(), append(args, reportDirs("shard-1", "shard-2")...), &output, inspectSplitLane, list)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
			} else {
				s.ErrorIs(err, errVerification)
			}
			s.Equal(tc.want, output.String())
		})
	}
}

func (s *verifySuite) TestListOnly() {
	var output bytes.Buffer
	args := []string{"-file", filepath.Join("testdata", "test-shard.yml"), "-lane", "functional", "-run", "offline", "-list-only", "-list-timeout", "3s"}
	list := func(_ context.Context, _ map[string]bool, _ []string, _ string, timeout time.Duration) (map[string]map[string]bool, error) {
		s.Equal(3*time.Second, timeout)
		return map[string]map[string]bool{"example.com/lane": {"TestLeft": true, "TestRight": true}}, nil
	}
	s.NoError(run(s.Context(), args, &output, inspectSplitLane, list))
	s.Equal("functional: 2 sharding units\n", output.String())
}

func (s *verifySuite) TestListFailure() {
	var output bytes.Buffer
	args := []string{"-file", filepath.Join("testdata", "test-shard.yml"), "-lane", "functional", "-run", "offline"}
	listErr := errors.New("list failed")
	list := func(context.Context, map[string]bool, []string, string, time.Duration) (map[string]map[string]bool, error) {
		return nil, listErr
	}
	s.ErrorIs(run(s.Context(), args, &output, inspectSplitLane, list), listErr)
	s.Empty(output.String())
}

func (s *verifySuite) TestProblemLimit() {
	var output bytes.Buffer
	shards := make([]shardReport, 52)
	for i := range shards {
		shards[i].name = fmt.Sprintf("shard-%02d", len(shards)-1-i)
	}
	s.ErrorIs(printVerification(&output, "variant", shards, expectations{participating: true}), errVerification)
	s.Equal(50, strings.Count(output.String(), "did not shard"))
	s.Contains(output.String(), `variant:
  shard "shard-00" did not shard`)
	s.NotContains(output.String(), `shard "shard-50"`)
	s.True(strings.HasSuffix(output.String(), "  ... and 2 more\n"))
}

func inspectSplitLane(context.Context, lanes.Lane) (map[string]bool, error) {
	return map[string]bool{"example.com/lane": true}, nil
}
