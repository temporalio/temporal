package mutationtest

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

func (s *mutationSuite) TestExecuteMutantClassifiesResultAndRestoresSource() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")
	originalPath := filepath.Join(repoDir, "value.go")
	original, err := os.ReadFile(originalPath)
	s.NoError(err)
	record := mutantRecord{
		id:       1,
		operator: "conditional/negated",
		file:     "value.go",
		line:     4,
		column:   9,
		digest:   "digest",
		source: []byte(`package smoke

func value(input int) bool {
	return input <= 0
}

func untested(input int) int {
	return input + 1
}
`),
	}

	outcome := executeMutant(ctx, repoDir, config{testTags: "test_dep", timeout: 5 * time.Second}, record)
	s.Equal(mutationKilled, outcome.status)
	s.Contains(outcome.diff, "return input <= 0")
	restored, err := os.ReadFile(originalPath)
	s.NoError(err)
	s.Equal(original, restored, "source was not restored after mutation test")
}

func (s *mutationSuite) TestExecuteMutantClassifiesCompileFailureAsSkipped() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "fixture")
	originalPath := filepath.Join(repoDir, "value.go")
	original, err := os.ReadFile(originalPath)
	s.NoError(err)

	outcome := executeMutant(ctx, repoDir, config{testTags: "test_dep", timeout: 5 * time.Second}, mutantRecord{
		id:       1,
		operator: "test/invalid",
		file:     "value.go",
		source:   []byte("package smoke\n\nfunc value(input int) bool { return input > }\n"),
	})
	s.NoError(outcome.err)
	s.Equal(mutationSkipped, outcome.status)
	restored, err := os.ReadFile(originalPath)
	s.NoError(err)
	s.Equal(original, restored, "source was not restored after compile failure")
}
