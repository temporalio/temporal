package golangci

import (
	"testing"

	"github.com/golangci/plugin-module-register/register"
	"go.temporal.io/testx/parallelsuite"
)

type pluginSuite struct {
	parallelsuite.Suite[*pluginSuite]
}

func TestPlugin(t *testing.T) {
	parallelsuite.Run(t, &pluginSuite{})
}

func (s *pluginSuite) TestRegistered() {
	constructor, err := register.GetPlugin("failpointlint")
	s.NoError(err)
	plugin, err := constructor(nil)
	s.NoError(err)
	s.Equal(register.LoadModeTypesInfo, plugin.GetLoadMode())

	analyzers, err := plugin.BuildAnalyzers()
	s.NoError(err)
	s.Len(analyzers, 1)
	s.Equal("failpointlint", analyzers[0].Name)
}
