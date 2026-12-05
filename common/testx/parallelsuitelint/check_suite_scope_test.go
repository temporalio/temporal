package parallelsuitelint_test

import (
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestSuiteScope() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suitescope")
}

func (s *analyzerSuite) TestGoroutineScope() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suitegoroutine")
}
