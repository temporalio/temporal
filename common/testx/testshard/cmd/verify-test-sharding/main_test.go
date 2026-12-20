package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func (s *verifySuite) TestRunOffline() {
	tests := []struct {
		name string
		dirs []string
		err  error
		want string
	}{
		{
			name: "success",
			dirs: []string{"shard-2", "shard-1"},
			want: "offline: OK (2 shards, 2 units checked)\n",
		},
		{
			name: "failure",
			dirs: []string{"shard-1", "zero-owner"},
			err:  errVerification,
			want: "offline:\n  unit TestRight of package example.com/lane ran on no shard\n",
		},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *verifySuite) {
			var output bytes.Buffer
			args := []string{"-file", filepath.Join("testdata", "test-shard.yml"), "-lane", "functional", "-run", "offline"}
			err := run(s.Context(), append(args, reportDirs(tt.dirs...)...), &output)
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
			err := run(s.Context(), append(args, reportDirs("shard-1", "shard-2")...), &output)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
			} else {
				s.ErrorIs(err, errVerification)
			}
			s.Equal(tc.want, output.String())
		})
	}
}

func (s *verifySuite) TestProblemLimit() {
	var output bytes.Buffer
	shards := make([]shardReport, 52)
	for i := range shards {
		shards[i].name = fmt.Sprintf("shard-%02d", len(shards)-1-i)
	}
	s.ErrorIs(printVerification(&output, "variant", shards, nil, nil), errVerification)
	s.Equal(50, strings.Count(output.String(), "did not shard"))
	s.Contains(output.String(), `variant:
  shard "shard-00" did not shard`)
	s.NotContains(output.String(), `shard "shard-50"`)
	s.True(strings.HasSuffix(output.String(), "  ... and 2 more\n"))
}
