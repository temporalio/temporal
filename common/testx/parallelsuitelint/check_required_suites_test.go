package parallelsuitelint

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
)

type requiredSuitesSuite struct {
	parallelsuite.Suite[*requiredSuitesSuite]
}

func TestRequiredSuites(t *testing.T) {
	parallelsuite.Run(t, &requiredSuitesSuite{})
}

func (s *requiredSuitesSuite) TestPolicies() {
	for _, tc := range []struct {
		name     string
		allow    string
		packages []string
	}{
		{
			name:     "default",
			packages: []string{"policy/required"},
		},
		{
			name:     "exact packages",
			allow:    "policy, policy/allowed, policy/neighbor",
			packages: []string{"policy/allowed", "policy/required", "policy/neighbor_test"},
		},
		{
			name:     "recursive packages",
			allow:    "policy/allowed/..., policy/neighbor/...",
			packages: []string{"policy/allowed", "policy/allowed/child", "policy/neighbor_test"},
		},
		{
			name:     "all packages",
			allow:    "...",
			packages: []string{"policy/allowed", "policy/allowed/child"},
		},
		{
			name:     "forwarding adapters",
			packages: []string{"policy/adapted"},
		},
	} {
		s.Run(tc.name, func(s *requiredSuitesSuite) {
			analyzer := New()
			s.NoError(analyzer.Flags.Set("allow-non-parallelsuite-tests", tc.allow))
			analysistest.Run(s.T(), analysistest.TestData(), analyzer, tc.packages...)
		})
	}
}
