package parallelsuitelint_test

import (
	"os"
	"path/filepath"
	"strings"

	"go.temporal.io/testx/parallelsuitelint"
	"golang.org/x/tools/go/analysis/analysistest"
)

func (s *analyzerSuite) TestSuiteSelects() {
	testdata := analysistest.TestData()
	results := analysistest.RunWithSuggestedFixes(s.T(), testdata, parallelsuitelint.Analyzer, "suiteselects")
	var fixes int
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			fixes += len(diagnostic.SuggestedFixes)
		}
	}
	s.Equal(7, fixes)

	rewritten := s.T().TempDir()
	s.NoError(os.CopyFS(rewritten, os.DirFS(testdata)))
	fixture := filepath.Join(rewritten, "src", "suiteselects")
	s.NoError(os.Remove(filepath.Join(fixture, "unfixed_test.go")))
	source := filepath.Join(fixture, "selects_test.go")
	golden, err := os.ReadFile(source + ".golden")
	s.NoError(err)
	var output strings.Builder
	for line := range strings.SplitAfterSeq(string(golden), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "// want ") {
			output.WriteString(line)
		}
	}
	s.NoError(os.WriteFile(source, []byte(output.String()), 0o600))

	// Loading the rewritten package also checks that all replacements type-check.
	for _, result := range analysistest.Run(s.T(), rewritten, parallelsuitelint.Analyzer, "suiteselects") {
		s.Empty(result.Action.Diagnostics)
	}
}
