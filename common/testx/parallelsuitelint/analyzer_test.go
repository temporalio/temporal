package parallelsuitelint_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

// analyzerSuite runs the analyzer over the fixtures in testdata/src. Each check has its own
// test file named after it, and its fixtures live in the testdata package with the same name.
type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestAnalyzer(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}
