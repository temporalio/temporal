package suitesequential

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type suite struct{ parallelsuite.Suite[*suite] }

func Run(t *testing.T) { parallelsuite.Run(t, &suite{}) }

func (s *suite) TestMarked(parallelsuite.Sequential) {
	s.T().Setenv("K", "V")
	s.RunSequential("sub", func(s *suite) {
		s.T().Chdir(".")
	})
}

func (s *suite) TestMarkedWithRun(parallelsuite.Sequential) {
	s.Run("sub", func(s *suite) {}) // want "use RunSequential in a method that declares parallelsuite.Sequential"
}

func (s *suite) TestUnmarkedWithRun() {
	s.Run("sub", func(s *suite) {})
}

func (s *suite) TestMarkedWithArgument(_ parallelsuite.Sequential, name string) {
	s.T().Setenv(name, "V")
}

func (s *suite) TestUnmarked() {
	s.T().Setenv("K", "V") // want "Setenv needs the suite method to declare parallelsuite.Sequential"
	s.T().Chdir(".")       // want "Chdir needs the suite method to declare parallelsuite.Sequential"
}

func (s *suite) TestUnmarkedSubtest() {
	s.RunSequential("sub", func(s *suite) {
		s.T().Setenv("K", "V") // want "Setenv needs the suite method to declare parallelsuite.Sequential"
	})
}

func (s *suite) TestNoProcessState() {
	s.T().Cleanup(func() {})
}

func helper(t *testing.T) {
	t.Setenv("K", "V")
}
