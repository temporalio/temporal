package golangci

import (
	"path/filepath"
	"testing"

	"github.com/golangci/plugin-module-register/register"
	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
)

type pluginSuite struct {
	parallelsuite.Suite[*pluginSuite]
}

func TestPlugin(t *testing.T) {
	parallelsuite.Run(t, &pluginSuite{})
}

func (s *pluginSuite) TestFixtures() {
	for _, tc := range []struct {
		name     string
		settings any
		packages []string
	}{
		// The analyzer's own tests cover the default checks; this only proves the plugin builds with no settings.
		{name: "defaults"},
		{
			name:     "adoption exclusions preserve other checks",
			settings: map[string]any{"allow-non-parallelsuite-tests": []string{"requiredsuites/allowed/..."}},
			packages: []string{"requiredsuites/allowed", "requiredsuites/allowed/child"},
		},
	} {
		s.Run(tc.name, func(s *pluginSuite) {
			constructor, err := register.GetPlugin("parallelsuitelint")
			s.NoError(err)
			plugin, err := constructor(tc.settings)
			s.NoError(err)
			analyzers, err := plugin.BuildAnalyzers()
			s.NoError(err)
			s.Len(analyzers, 1)

			if len(tc.packages) > 0 {
				analysistest.Run(s.T(), filepath.Join(analysistest.TestData(), "..", "..", "testdata"), analyzers[0], tc.packages...)
			}
		})
	}
}

func (s *pluginSuite) TestInvalidSettings() {
	for _, tc := range []struct {
		name     string
		settings any
	}{
		{name: "unknown setting", settings: map[string]any{"typo": true}},
		{name: "wrong value type", settings: map[string]any{"allow-non-parallelsuite-tests": true}},
	} {
		s.Run(tc.name, func(s *pluginSuite) {
			constructor, err := register.GetPlugin("parallelsuitelint")
			s.NoError(err)
			_, err = constructor(tc.settings)
			s.Error(err)
		})
	}
}
