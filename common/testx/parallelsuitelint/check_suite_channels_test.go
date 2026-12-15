package parallelsuitelint_test

import (
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestSuiteChannels() {
	analysistest.RunWithSuggestedFixes(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suitechannels")
}
