package parallelsuitelint_test

import (
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestRequiredSuites() {
	for _, tc := range []struct {
		name     string
		allow    string
		packages []string
	}{
		{
			name:     "default",
			packages: []string{"requiredsuites/required"},
		},
		{
			name:     "exact packages",
			allow:    "requiredsuites, requiredsuites/allowed, requiredsuites/neighbor",
			packages: []string{"requiredsuites/allowed", "requiredsuites/required", "requiredsuites/neighbor_test"},
		},
		{
			name:     "recursive packages",
			allow:    "requiredsuites/allowed/..., requiredsuites/neighbor/...",
			packages: []string{"requiredsuites/allowed", "requiredsuites/allowed/child", "requiredsuites/neighbor_test"},
		},
		{
			name:     "all packages",
			allow:    "...",
			packages: []string{"requiredsuites/allowed", "requiredsuites/allowed/child"},
		},
		{
			name:     "forwarding adapters",
			packages: []string{"requiredsuites/adapted"},
		},
	} {
		s.Run(tc.name, func(s *analyzerSuite) {
			analyzer := parallelsuitelint.New()
			s.NoError(analyzer.Flags.Set("allow-non-parallelsuite-tests", tc.allow))
			analysistest.Run(s.T(), analysistest.TestData(), analyzer, tc.packages...)
		})
	}
}
