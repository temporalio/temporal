package mutationtest

import (
	"os"
	"path/filepath"
)

func (s *mutationSuite) TestPrepareTestFilesOnlyRenamesUnselectedTests() {
	worktreeDir := s.T().TempDir()
	selectedTest := filepath.Join(worktreeDir, "selected_test.go")
	excludedTest := filepath.Join(worktreeDir, "excluded_test.go")
	sourceFile := filepath.Join(worktreeDir, "source.go")

	s.NoError(os.WriteFile(selectedTest, []byte("package mutationtest\n"), 0o644))
	s.NoError(os.WriteFile(excludedTest, []byte("package mutationtest\n"), 0o644))
	s.NoError(os.WriteFile(sourceFile, []byte("package mutationtest\n"), 0o644))

	err := prepareTestFiles(worktreeDir, []string{"selected_test.go"})
	s.NoError(err)

	_, err = os.Stat(selectedTest)
	s.NoError(err)

	_, err = os.Stat(excludedTest)
	s.ErrorIs(err, os.ErrNotExist)

	_, err = os.Stat(excludedTest + ".excluded")
	s.NoError(err)

	_, err = os.Stat(sourceFile)
	s.NoError(err)
}

func (s *mutationSuite) TestPrepareRunDirPreservesUnrelatedFiles() {
	runDir := s.T().TempDir()
	unrelatedPath := filepath.Join(runDir, "keep.txt")
	s.NoError(os.WriteFile(unrelatedPath, []byte("keep me"), 0o644))
	s.NoError(os.WriteFile(filepath.Join(runDir, "summary.txt"), []byte("stale"), 0o644))

	preparedDir, err := prepareRunDir(s.T().Context(), runDir)
	s.NoError(err)
	s.Equal(runDir, preparedDir)

	contents, err := os.ReadFile(unrelatedPath)
	s.NoError(err)
	s.Equal([]byte("keep me"), contents)
	_, err = os.Stat(filepath.Join(runDir, "summary.txt"))
	s.ErrorIs(err, os.ErrNotExist)
}

func (s *mutationSuite) TestPrepareRunDirRejectsGitRepositoryRoot() {
	repoRoot := s.T().TempDir()
	s.NoError(os.Mkdir(filepath.Join(repoRoot, ".git"), 0o755))
	sentinelPath := filepath.Join(repoRoot, "tracked.go")
	s.NoError(os.WriteFile(sentinelPath, []byte("package tracked\n"), 0o644))

	_, err := prepareRunDir(s.T().Context(), repoRoot)
	s.Error(err)

	contents, readErr := os.ReadFile(sentinelPath)
	s.NoError(readErr)
	s.Equal([]byte("package tracked\n"), contents)
}
