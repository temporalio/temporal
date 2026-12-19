package main

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// mainArgsEnvVar, when set in a child process, holds the JSON-encoded command-line arguments that
// TestMainExitCode passes to main.
const mainArgsEnvVar = "TEMPORAL_SERVER_TEST_MAIN_ARGS"

// runMain runs main with args in a child process and returns the process's exit code, so the
// test sees exactly the exit code a shell or deploy script would see.
func runMain(t *testing.T, args ...string) int {
	t.Helper()
	encodedArgs, err := json.Marshal(args)
	require.NoError(t, err)
	cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitCode$")
	cmd.Env = append(os.Environ(), mainArgsEnvVar+"="+string(encodedArgs))
	output, err := cmd.CombinedOutput()
	// A non-zero exit code is reported as *exec.ExitError; any other error means the child did
	// not run.
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		require.NoError(t, err, "running child process")
	}
	t.Logf("output of temporal-server %v:\n%s", args, output)
	return cmd.ProcessState.ExitCode()
}

func writeDynamicConfigFile(t *testing.T, contents string) string {
	t.Helper()
	fileName := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
	require.NoError(t, os.WriteFile(fileName, []byte(contents), 0o600))
	return fileName
}

func TestMainExitCode(t *testing.T) {
	if encodedArgs, ok := os.LookupEnv(mainArgsEnvVar); ok {
		// Child process: run main with the given arguments. main calls os.Exit on error; when it
		// returns, this test passes and the child process exits 0.
		var args []string
		require.NoError(t, json.Unmarshal([]byte(encodedArgs), &args))
		os.Args = append([]string{"temporal-server"}, args...)
		main()
		return
	}

	t.Run("valid dynamic config file exits 0", func(t *testing.T) {
		require.Equal(t, 0, runMain(t, "validate-dynamic-config", writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
`)))
	})

	t.Run("dynamic config warning only exits 0", func(t *testing.T) {
		require.Equal(t, 0, runMain(t, "validate-dynamic-config", writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
    constraints:
      namespace: samples-namespace
`)))
	})

	t.Run("dynamic config duplicate key exits 1", func(t *testing.T) {
		require.Equal(t, 1, runMain(t, "validate-dynamic-config", writeDynamicConfigFile(t, `
history.persistenceMaxQPS:
  - value: 100
history.persistenceMaxQPS:
  - value: 200
`)))
	})

	t.Run("missing dynamic config file exits 1", func(t *testing.T) {
		require.Equal(t, 1, runMain(t, "validate-dynamic-config", filepath.Join(t.TempDir(), "missing.yaml")))
	})

	t.Run("unknown flag exits 1", func(t *testing.T) {
		require.Equal(t, 1, runMain(t, "start", "--bogus"))
	})

	t.Run("help for unknown command exits 3", func(t *testing.T) {
		require.Equal(t, 3, runMain(t, "--help", "bogus"))
	})
}
