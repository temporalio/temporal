// Package golangci registers failpointlint as a golangci-lint module plugin.
package golangci

import (
	"fmt"

	"github.com/golangci/plugin-module-register/register"
	"go.temporal.io/testx/failpointlint"
	"golang.org/x/tools/go/analysis"
)

type plugin struct{}

func init() {
	register.Plugin("failpointlint", newPlugin)
}

func newPlugin(raw any) (register.LinterPlugin, error) {
	settings, err := register.DecodeSettings[plugin](raw)
	if err != nil {
		return nil, fmt.Errorf("loading failpointlint settings: %w", err)
	}
	return &settings, nil
}

func (*plugin) BuildAnalyzers() ([]*analysis.Analyzer, error) {
	return []*analysis.Analyzer{failpointlint.New()}, nil
}

func (*plugin) GetLoadMode() string {
	return register.LoadModeTypesInfo
}
