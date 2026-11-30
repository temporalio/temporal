package specificerror

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
)

type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestSpecificError(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}

func (s *analyzerSuite) TestDiagnostics() {
	analysistest.Run(s.T(), analysistest.TestData(), Analyzer, "rejections")
}
