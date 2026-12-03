package mutationtest

import (
	"context"
	"os"
	"path/filepath"
)

func (s *mutationSuite) TestExecutionWorkspacesPinRefBeforeCreatingWorktrees() {
	repoDir := copySmokeFixture(s.T())
	runGitCommand(s.T(), repoDir, "init", "--quiet")
	runGitCommand(s.T(), repoDir, "add", ".")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "first")
	firstCommit := runGitCommand(s.T(), repoDir, "rev-parse", "HEAD")

	workspaces := &executionWorkspaces{
		repoRoot: repoDir,
		runDir:   filepath.Join(repoDir, "output"),
		ref:      "HEAD",
	}
	s.NoError(os.MkdirAll(workspaces.runDir, 0o755))
	s.NoError(workspaces.add(s.T().Context()))
	defer func() {
		s.NoError(workspaces.close(context.WithoutCancel(s.T().Context())))
	}()

	s.NoError(os.WriteFile(filepath.Join(repoDir, "value.go"), []byte("package smoke\n"), 0o644))
	runGitCommand(s.T(), repoDir, "add", "value.go")
	runGitCommand(s.T(), repoDir, "-c", "user.name=Mutation Test", "-c", "user.email=mutation@example.com", "commit", "--quiet", "-m", "second")
	s.NoError(workspaces.add(s.T().Context()))

	for _, worktreeDir := range workspaces.dirs {
		s.Equal(firstCommit, runGitCommand(s.T(), worktreeDir, "rev-parse", "HEAD"))
	}
}
