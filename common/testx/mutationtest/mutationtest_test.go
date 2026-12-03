package mutationtest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/parallelsuite"
)

type mutationSuite struct {
	parallelsuite.Suite[*mutationSuite]
}

func TestMutationTest(t *testing.T) {
	parallelsuite.Run(t, &mutationSuite{})
}

func (s *mutationSuite) TestParseConfigAcceptsUnlimitedOrPositiveRunTimeout() {
	baseArgs := []string{
		"-output-root", s.T().TempDir(),
		"-include-files", "value.go",
		"-test-files", "value_test.go",
	}
	for _, value := range []string{"0", "30s", "20m"} {
		s.Run(value, func(s *mutationSuite) {
			cfg, _, ok := parseConfig(append(slices.Clone(baseArgs), "-run-timeout", value))
			s.True(ok)
			expected, err := time.ParseDuration(value)
			s.NoError(err)
			s.Equal(expected, cfg.runTimeout)
		})
	}
}

func (s *mutationSuite) TestParseConfigRejectsNegativeRunTimeout() {
	_, exitCode, ok := parseConfig([]string{
		"-output-root", s.T().TempDir(),
		"-include-files", "value.go",
		"-test-files", "value_test.go",
		"-run-timeout", "-1s",
	})
	s.False(ok)
	s.Equal(exitMutationSkipped, exitCode)
}

func (s *mutationSuite) TestParseConfigAcceptsListMutationsWithoutRunArguments() {
	cfg, exitCode, ok := parseConfig([]string{"-list-mutations"})
	s.True(ok)
	s.Zero(exitCode)
	s.True(cfg.listMutations)
}

func (s *mutationSuite) TestMainListsMutationsWithoutRunArguments() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationTest$/^TestMainFixtureHelper$")
	cmd.Env = append(os.Environ(),
		"MUTATION_TEST_MAIN_HELPER=true",
		"MUTATION_TEST_LIST=true",
		"MUTATION_TEST_EXPECTED_EXIT=0",
	)
	output, err := cmd.CombinedOutput()
	s.NoError(err, string(output))
	output = []byte(strings.TrimSuffix(string(output), "PASS\n"))
	s.Equal(`Mutation Operators
arithmetic
  arithmetic/assign_invert [default]
  arithmetic/assignment [default]
  arithmetic/base [default]
  arithmetic/bitwise [default]
boolean
  boolean/literal [local]
branch
  branch/case [default]
  branch/else [default]
  branch/if [default]
conditional
  conditional/negated [default]
expression
  expression/comparison [default]
loop
  loop/break [default]
  loop/condition [default]
  loop/range_break [default]
numbers
  numbers/decrementer [default]
  numbers/incrementer [default]
statement
  statement/remove [default]
`, string(output))
}

func (s *mutationSuite) TestMainRejectsMutationSelectionBeforeSideEffects() {
	testCases := []struct {
		name       string
		mutations  string
		exclusions string
		wantErr    string
	}{
		{name: "unknown", mutations: "missing", wantErr: `unknown mutation selector "missing"`},
		{name: "fully excluded", mutations: "branch", exclusions: "branch", wantErr: "mutation selection is empty"},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *mutationSuite) {

			ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
			defer cancel()
			repoDir := s.T().TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationTest$/^TestMainFixtureHelper$")
			cmd.Dir = repoDir
			cmd.Env = append(os.Environ(),
				"MUTATION_TEST_MAIN_HELPER=true",
				"MUTATION_TEST_MUTATIONS="+tc.mutations,
				"MUTATION_TEST_EXCLUDE_MUTATIONS="+tc.exclusions,
				"MUTATION_TEST_EXPECTED_EXIT=2",
			)
			output, err := cmd.CombinedOutput()
			s.NoError(err, string(output))
			s.Contains(string(output), tc.wantErr)
			_, err = os.Stat(filepath.Join(repoDir, "output"))
			s.ErrorIs(err, os.ErrNotExist)
		})
	}
}

func (s *mutationSuite) TestMainRunsDeterministicMutationSuite() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")

	first := runMainFixture(ctx, s.T(), repoDir)
	second := runMainFixture(ctx, s.T(), repoDir)
	s.Equal(first, second)
	s.Equal(4, strings.Count(first["shard-01.log"], "diff --git"))
	s.Equal(3, strings.Count(first["shard-02.log"], "diff --git"))
	s.Equal(2, strings.Count(first["survivors.diff"], "diff --git"))
	for _, name := range []string{"operators.txt", "summary.txt", "uncovered.txt"} {
		want, err := os.ReadFile(filepath.Join("testdata", "want", name))
		s.NoError(err)
		s.Equal(string(want), first[name], "unexpected %s", name)
	}
}

func (s *mutationSuite) TestMainRunsBooleanLiteralOperatorDeterministically() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")

	env := []string{
		"MUTATION_TEST_MUTATIONS=boolean/literal",
		"MUTATION_TEST_INCLUDE_FILES=boolean.go",
		"MUTATION_TEST_EXPECTED_EXIT=0",
	}
	first := runMainFixture(ctx, s.T(), repoDir, env...)
	second := runMainFixture(ctx, s.T(), repoDir, env...)
	s.Equal(first, second)
	s.Equal("boolean/literal\n", first["operators.txt"])
	logs := first["shard-01.log"] + first["shard-02.log"]
	s.Equal(1, strings.Count(logs, "diff --git"))
	s.Contains(logs, "operator: boolean/literal")
}

func (s *mutationSuite) TestMainUsesRequestedShardsForSingleSourceFile() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationTest$/^TestMainFixtureHelper$")
	cmd.Dir = repoDir
	cmd.Env = append(os.Environ(),
		"MUTATION_TEST_MAIN_HELPER=true",
		"MUTATION_TEST_INCLUDE_FILES=value.go",
	)
	output, err := cmd.CombinedOutput()
	s.NoError(err, string(output))
	for _, name := range []string{"shard-01.log", "shard-02.log"} {
		contents, err := os.ReadFile(filepath.Join(repoDir, "output", name))
		s.NoError(err)
		s.Contains(string(contents), "diff --git", "%s did not execute any mutants", name)
	}
}

func (s *mutationSuite) TestMainHonorsWholeRunTimeout() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationTest$/^TestMainFixtureHelper$")
	cmd.Dir = repoDir
	cmd.Env = append(os.Environ(),
		"MUTATION_TEST_MAIN_HELPER=true",
		"MUTATION_TEST_RUN_TIMEOUT=1ns",
		"MUTATION_TEST_EXPECTED_EXIT=2",
	)
	output, err := cmd.CombinedOutput()
	s.NoError(err, string(output))
	_, err = os.Stat(filepath.Join(repoDir, "output", "worktree-01"))
	s.ErrorIs(err, os.ErrNotExist)
}

func (s *mutationSuite) TestMainFixtureHelper() {
	if os.Getenv("MUTATION_TEST_MAIN_HELPER") == "" {
		return
	}
	runTimeout := "25s"
	if configured := os.Getenv("MUTATION_TEST_RUN_TIMEOUT"); configured != "" {
		runTimeout = configured
	}
	includeFiles := "."
	if configured := os.Getenv("MUTATION_TEST_INCLUDE_FILES"); configured != "" {
		includeFiles = configured
	}
	if os.Getenv("MUTATION_TEST_LIST") != "" {
		os.Args = []string{"mutationtest", "-list-mutations"}
	} else {
		os.Args = []string{
			"mutationtest",
			"-output-root", "output",
			"-include-files", includeFiles,
			"-test-files", "value_test.go",
			"-test-tags", "test_dep",
			"-timeout", "5s",
			"-run-timeout", runTimeout,
			"-shard-level", "2",
		}
		if configured := os.Getenv("MUTATION_TEST_MUTATIONS"); configured != "" {
			os.Args = append(os.Args, "-mutations", configured)
		}
		if configured := os.Getenv("MUTATION_TEST_EXCLUDE_MUTATIONS"); configured != "" {
			os.Args = append(os.Args, "-exclude-mutations", configured)
		}
	}
	expectedExit := exitMutationSurvived
	if configured := os.Getenv("MUTATION_TEST_EXPECTED_EXIT"); configured != "" {
		var err error
		expectedExit, err = strconv.Atoi(configured)
		s.NoError(err)
	}
	s.Equal(expectedExit, Main())
}

func runMainFixture(ctx context.Context, t *testing.T, repoDir string, env ...string) map[string]string {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationTest$/^TestMainFixtureHelper$")
	cmd.Dir = repoDir
	cmd.Env = append(os.Environ(), "MUTATION_TEST_MAIN_HELPER=true")
	cmd.Env = append(cmd.Env, env...)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
	_, err = os.Stat(filepath.Join(repoDir, "output", "worktree-01"))
	require.ErrorIs(t, err, os.ErrNotExist)

	artifacts := make(map[string]string)
	for _, name := range []string{
		"operators.txt",
		"summary.txt",
		"uncovered.txt",
		"shard-01.log",
		"shard-02.log",
		"survivors-01.diff",
		"survivors-02.diff",
		"survivors.diff",
	} {
		contents, err := os.ReadFile(filepath.Join(repoDir, "output", name))
		require.NoError(t, err)
		artifacts[name] = string(contents)
	}
	return artifacts
}

func runGitCommand(t *testing.T, dir string, args ...string) string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
	return strings.TrimSpace(string(output))
}
