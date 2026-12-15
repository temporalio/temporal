package parallelsuitelint_test

import (
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestSuiteConventions() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "suiteconventions", "suiteconventions/awaitwrapper")
}
