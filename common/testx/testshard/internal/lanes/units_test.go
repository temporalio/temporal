package lanes_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type unitsSuite struct {
	parallelsuite.Suite[*unitsSuite]
}

func TestUnits(t *testing.T) {
	parallelsuite.Run(t, &unitsSuite{})
}

func (s *unitsSuite) TestConcurrentAppends() {
	const pkg = "example.com/tests"
	const writers = 32
	path := filepath.Join(s.T().TempDir(), "units.tsv")
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	want := make([]string, 0, writers)
	for i := range writers {
		name := fmt.Sprintf("TestSuite/Test%d", i)
		want = append(want, pkg+"\t"+name+"\n")
		wg.Go(func() { errs <- lanes.AppendUnit(path, pkg, name) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		s.NoError(err)
	}
	data, err := os.ReadFile(path)
	s.NoError(err)
	var lines []string
	for line := range strings.Lines(string(data)) {
		lines = append(lines, line)
	}
	s.ElementsMatch(want, lines)
}

func (s *unitsSuite) TestReadUnits() {
	for _, tc := range []struct {
		name    string
		data    string
		want    map[string]map[string]bool
		wantErr string
	}{
		{
			name: "deduplicate by package and name",
			data: "example.com/a\tTestX\nexample.com/b\tTestX\nexample.com/a\tTestX\nexample.com/a\tTestY/child\n",
			want: map[string]map[string]bool{
				"example.com/a": {"TestX": true, "TestY/child": true},
				"example.com/b": {"TestX": true},
			},
		},
		{name: "empty list", want: map[string]map[string]bool{}},
		{name: "missing tab on second line", data: "example.com/a\tTestX\nexample.com/b TestY\n", wantErr: ":2: expected"},
		{name: "extra column", data: "example.com/a\tTestX\textra\n", wantErr: ":1: expected"},
		{name: "empty package", data: "\tTestX\n", wantErr: ":1: expected"},
		{name: "empty test name", data: "example.com/a\t\n", wantErr: ":1: expected"},
	} {
		s.Run(tc.name, func(s *unitsSuite) {
			path := filepath.Join(s.T().TempDir(), "units.tsv")
			s.NoError(os.WriteFile(path, []byte(tc.data), 0o600))
			units, err := lanes.ReadUnits(path)
			if tc.wantErr != "" {
				s.ErrorContains(err, path+tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(tc.want, units)
		})
	}
}
