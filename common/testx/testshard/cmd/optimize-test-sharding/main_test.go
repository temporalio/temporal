package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type outputsSuite struct {
	parallelsuite.Suite[*outputsSuite]
}

func TestOutputs(t *testing.T) {
	parallelsuite.Run(t, &outputsSuite{})
}

func (s *outputsSuite) TestAppendOutputs() {
	path := filepath.Join(s.T().TempDir(), "output")
	s.NoError(appendOutputs(path, ".github/test-shard-timings.yml", true))
	data, err := os.ReadFile(path)
	s.NoError(err)
	s.Equal("file=.github/test-shard-timings.yml\nchanged=true\n", string(data))
}
