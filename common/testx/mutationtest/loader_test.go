package mutationtest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (s *mutationSuite) TestLoadTargetsReturnsTypedCanonicalFiles() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())

	targets, err := loadTargets(ctx, repoDir, []string{"value.go"}, "test_dep")
	s.NoError(err)
	s.Len(targets, 1)
	s.Equal("example.com/smoke", targets[0].packagePath)
	s.Equal("value.go", targets[0].relativePath)
	s.Equal("example.com/smoke/value.go", targets[0].coveragePath)
	s.NotNil(targets[0].syntax)
	s.NotNil(targets[0].types)
	s.NotNil(targets[0].typesInfo)
}

func copySmokeFixture(t *testing.T) string {
	t.Helper()
	return copyFixture(t, "repo")
}

func copyFixture(t *testing.T, name string) string {
	t.Helper()
	repoDir := t.TempDir()
	require.NoError(t, os.CopyFS(repoDir, os.DirFS(filepath.Join("testdata", name))))
	require.NoError(t, os.Rename(filepath.Join(repoDir, "go.mod.txt"), filepath.Join(repoDir, "go.mod")))
	return repoDir
}
