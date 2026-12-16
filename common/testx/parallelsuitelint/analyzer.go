package parallelsuitelint

import "golang.org/x/tools/go/analysis"

// Analyzer reports assertions that use a sealed parallelsuite receiver.
// It also checks suite naming, direct assertions, channel operations, selects and suite-based test entrypoints.
var Analyzer = New()

// New returns an analyzer with independent flag settings.
func New() *analysis.Analyzer {
	var allowedPackages string
	analyzer := &analysis.Analyzer{
		Name:      "parallelsuitelint",
		Doc:       "check parallelsuite ownership, naming, assertions, channel operations, selects and test entrypoints",
		FactTypes: []analysis.Fact{new(suiteRunnerFact)},
		Run: func(pass *analysis.Pass) (any, error) {
			sealedSelectCases := checkSuiteScope(pass)
			checkSuiteConventions(pass)
			checkSuiteSequential(pass)
			checkRequiredSuites(pass, allowedPackages)
			checkSuiteChannels(pass, sealedSelectCases)
			return nil, nil //nolint:nilnil // Analysis reports diagnostics and has no result value.
		},
	}
	analyzer.Flags.StringVar(&allowedPackages, "allow-non-parallelsuite-tests", "",
		"comma-separated package import paths allowing ordinary tests; /... includes descendants, ... allows all packages")
	return analyzer
}
