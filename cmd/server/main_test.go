package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
)

// runValidateDynamicConfig runs the validate-dynamic-config command on fileName and returns the
// exit code the process would end with.
func runValidateDynamicConfig(fileName string) int {
	app := buildCLI()
	exitCode := 0
	app.ExitErrHandler = func(_ *cli.Context, err error) {
		var exitErr cli.ExitCoder
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		}
	}
	_ = app.Run([]string{"temporal-server", "validate-dynamic-config", fileName})
	return exitCode
}

func writeDynamicConfigFile(t *testing.T, contents string) string {
	t.Helper()
	fileName := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
	require.NoError(t, os.WriteFile(fileName, []byte(contents), 0o600))
	return fileName
}

func TestValidateDynamicConfig_ExitCode(t *testing.T) {
	t.Run("valid file exits 0", func(t *testing.T) {
		require.Equal(t, 0, runValidateDynamicConfig(writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
`)))
	})

	t.Run("warning only exits 0", func(t *testing.T) {
		require.Equal(t, 0, runValidateDynamicConfig(writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
    constraints:
      namespace: samples-namespace
`)))
	})

	t.Run("duplicate key exits 1", func(t *testing.T) {
		require.Equal(t, 1, runValidateDynamicConfig(writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
history.persistenceMaxQPS:
  - value: 200
`)))
	})

	t.Run("missing file exits 1", func(t *testing.T) {
		require.Equal(t, 1, runValidateDynamicConfig(filepath.Join(t.TempDir(), "missing.yaml")))
	})
}
