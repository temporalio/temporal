package parallelsuitelint_test

import (
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestGoroutineScope() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suitegoroutine")
}

func (s *analyzerSuite) TestGoroutineContext() {
	analysistest.RunWithSuggestedFixes(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suitegocontext")
}
