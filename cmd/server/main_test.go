package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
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

// TestGlobalFlagAfterSubcommandHelpful asserts that when a user passes a
// global flag (such as `-c`, `--config`, `-e`, `--env`, `-r`, `--root`,
// `--zone`, `--config-file`) AFTER a subcommand, the resulting error message
// points them at the correct placement before that subcommand instead of the
// bare "flag provided but not defined" string from urfave/cli.
//
// See https://github.com/temporalio/temporal/issues/6226.
func TestGlobalFlagAfterSubcommandHelpful(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "short config", args: []string{"temporal", "start", "-c", "/etc/temporal"}},
		{name: "long config", args: []string{"temporal", "start", "--config", "/etc/temporal"}},
		{name: "short env", args: []string{"temporal", "start", "-e", "docker"}},
		{name: "long env", args: []string{"temporal", "start", "--env", "docker"}},
		{name: "short root", args: []string{"temporal", "start", "-r", "/etc"}},
		{name: "long root", args: []string{"temporal", "start", "--root", "/etc"}},
		{name: "zone alias", args: []string{"temporal", "start", "--az", "us-east-1a"}},
		{name: "long zone", args: []string{"temporal", "start", "--zone", "us-east-1a"}},
		{name: "config-file", args: []string{"temporal", "start", "--config-file", "/etc/temporal/cfg.yaml"}},
		{name: "validate-dynamic-config long env", args: []string{"temporal", "validate-dynamic-config", "--env", "docker", "dynamicconfig.yaml"}},
		{name: "render-config short config", args: []string{"temporal", "render-config", "-c", "/etc/temporal"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := buildCLI()
			app.Writer = &bytes.Buffer{}
			app.ErrWriter = &bytes.Buffer{}

			err := app.Run(tc.args)

			require.Error(t, err)
			require.Contains(t, err.Error(), "is a global flag",
				"expected a helpful message naming the global flag, got %q", err.Error())
			subcommand := tc.args[1]
			require.Contains(t, err.Error(), "before `"+subcommand+"`",
				"expected guidance about placement before the %s subcommand, got %q", subcommand, err.Error())
		})
	}
}

// TestStartUnknownFlagPreservesOriginalError asserts that unrelated unknown
// flags still return the original urfave/cli error followed by the command
// help (we only rewrite when the flag actually maps to a known global flag).
func TestStartUnknownFlagPreservesOriginalError(t *testing.T) {
	app := buildCLI()
	out := &bytes.Buffer{}
	app.Writer = out
	app.ErrWriter = &bytes.Buffer{}

	err := app.Run([]string{"temporal", "start", "--not-a-real-flag", "x"})

	require.Error(t, err)
	require.Contains(t, err.Error(), "flag provided but not defined")
	require.NotContains(t, err.Error(), "is a global flag")
	require.Contains(t, out.String(), "Incorrect Usage: flag provided but not defined: -not-a-real-flag\n\n")
	require.Contains(t, out.String(), "--service value")
}

// TestStartGlobalFlagAfterSubcommandExample asserts that the suggested
// invocation names the server binary and passes the value with `=`, which
// boolean global flags such as `--allow-no-auth` also accept.
func TestStartGlobalFlagAfterSubcommandExample(t *testing.T) {
	app := buildCLI()
	out := &bytes.Buffer{}
	app.Writer = out
	app.ErrWriter = &bytes.Buffer{}

	err := app.Run([]string{"temporal-server", "start", "--allow-no-auth"})

	const want = "--allow-no-auth is a global flag and must be passed before `start` " +
		"(for example, `temporal-server --allow-no-auth=<value> start ...`)"
	require.EqualError(t, err, want)
	require.Equal(t, "Incorrect Usage: "+want+"\n", out.String())
}

// TestRewriteAsGlobalFlagPlacementError exercises the unit-level helper for
// the cases we care about: non-matching errors pass through, and an error
// that names a flag not defined globally also passes through.
func TestRewriteAsGlobalFlagPlacementError(t *testing.T) {
	app := cli.NewApp()
	app.Name = "temporal"
	app.Flags = []cli.Flag{
		&cli.StringFlag{Name: "config", Aliases: []string{"c"}},
	}
	cCtx := cli.NewContext(app, nil, nil)

	t.Run("non-usage error passes through", func(t *testing.T) {
		orig := errors.New("some other error")
		got, rewritten := rewriteAsGlobalFlagPlacementError(cCtx, orig)
		require.False(t, rewritten)
		require.Same(t, orig, got)
	})

	t.Run("usage error for unknown flag passes through", func(t *testing.T) {
		orig := errors.New("flag provided but not defined: -bogus")
		got, rewritten := rewriteAsGlobalFlagPlacementError(cCtx, orig)
		require.False(t, rewritten)
		require.Same(t, orig, got)
	})

	t.Run("usage error for known global flag is rewritten", func(t *testing.T) {
		orig := errors.New("flag provided but not defined: -c")
		got, rewritten := rewriteAsGlobalFlagPlacementError(cCtx, orig)
		require.True(t, rewritten)
		require.NotSame(t, orig, got)
		require.Contains(t, got.Error(), "--config is a global flag")
	})
}

// TestHelpfulSubcommandFlagErrorNilInputs exercises the nil-safety of the
// top-level OnUsageError callback.
func TestHelpfulSubcommandFlagErrorNilInputs(t *testing.T) {
	app := cli.NewApp()
	cCtx := cli.NewContext(app, nil, nil)
	require.NoError(t, helpfulSubcommandFlagError(cCtx, nil, true))
}
