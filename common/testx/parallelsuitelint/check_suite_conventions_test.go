package parallelsuitelint_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

type conventionsSuite struct {
	parallelsuite.Suite[*conventionsSuite]
}

func TestSuiteConventions(t *testing.T) {
	parallelsuite.Run(t, &conventionsSuite{})
}

func (s *conventionsSuite) TestFixtures() {
	analysistest.Run(s.T(), analysistest.TestData(), parallelsuitelint.Analyzer, "conventions", "awaitwrapper")
}
