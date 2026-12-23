package discover

import (
	"testing"
	"time"

	"go.temporal.io/testx/parallelsuite"
)

type listSuite struct {
	parallelsuite.Suite[*listSuite]
}

func TestList(t *testing.T) {
	parallelsuite.Run(t, &listSuite{})
}

func (s *listSuite) TestListEnvironment() {
	const units, manifest = "/tmp/units.tsv", "/repo/.github/test-shard.yml"
	for _, tc := range []struct {
		name    string
		env     []string
		wantEnv []string
	}{
		{
			name:    "preserves unrelated variables",
			env:     []string{"PATH=/bin"},
			wantEnv: []string{"PATH=/bin", "TESTSHARD_LIST_FILE=" + units, "TESTSHARD_CONFIG_FILE=" + manifest},
		},
		{
			name:    "replaces inherited shard settings",
			env:     []string{"TESTSHARD_COUNT=4", "TESTSHARD_INDEX=0", "TESTSHARD_LIST_FILE=old.tsv", "TESTSHARD_CONFIG_FILE=old.yml", "OTHER=a=b"},
			wantEnv: []string{"OTHER=a=b", "TESTSHARD_LIST_FILE=" + units, "TESTSHARD_CONFIG_FILE=" + manifest},
		},
	} {
		s.Run(tc.name, func(s *listSuite) {
			s.Equal(tc.wantEnv, listEnv(tc.env, units, manifest))
		})
	}
}

func (s *listSuite) TestListUnitsSkipsNonParticipatingPackages() {
	units, err := ListUnits(s.Context(), map[string]bool{"example.com/nonparticipating": false}, nil, "", time.Second)
	s.NoError(err)
	s.Empty(units)
}
