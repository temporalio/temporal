package parallelsuitelint_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestSuiteScope(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

func (s *scopeSuite) TestFixtures() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "ownership")
}
