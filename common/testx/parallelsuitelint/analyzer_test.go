package parallelsuitelint_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestAnalyzer(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}

func (s *analyzerSuite) TestConventions() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "conventions", "awaitwrapper")
}

func (s *analyzerSuite) TestScope() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "ownership")
}

func (s *analyzerSuite) TestRequiredPolicies() {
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
		s.Run(tc.name, func(s *analyzerSuite) {
			analyzer := parallelsuitelint.New()
			s.NoError(analyzer.Flags.Set("allow-non-parallelsuite-tests", tc.allow))
			analysistest.Run(s.T(), analysistest.TestData(), analyzer, tc.packages...)
		})
	}
}
