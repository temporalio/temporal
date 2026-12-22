package objectleak

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type diagnosticsSuite struct {
	parallelsuite.Suite[*diagnosticsSuite]
}

func TestDiagnostics(t *testing.T) {
	parallelsuite.Run(t, &diagnosticsSuite{})
}

func (s *diagnosticsSuite) TestWriteHeapDiagnostics() {
	outputDir := s.T().TempDir()
	heapDumpPath := filepath.Join(outputDir, "heap.dump")
	s.NoError(os.WriteFile(heapDumpPath, []byte("old heap"), 0o644))
	s.NoError(os.Chmod(heapDumpPath, 0o644))

	err := writeHeapDumpFile(outputDir, func(heapDump *os.File) {
		_, err := heapDump.WriteString("heap")
		s.NoError(err)
	})
	s.NoError(err)

	heapDump, err := os.ReadFile(heapDumpPath)
	s.NoError(err)
	s.Equal([]byte("heap"), heapDump)

	heapDumpInfo, err := os.Stat(heapDumpPath)
	s.NoError(err)
	s.Equal(os.FileMode(0o600), heapDumpInfo.Mode().Perm())

	entries, err := os.ReadDir(outputDir)
	s.NoError(err)
	s.Len(entries, 1)
	s.Equal("heap.dump", entries[0].Name())
}
