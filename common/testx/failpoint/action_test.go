package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type actionSuite struct {
	parallelsuite.Suite[*actionSuite]
}

func TestActionSuite(t *testing.T) {
	parallelsuite.Run(t, &actionSuite{})
}

func (s *actionSuite) TestString() {
	s.Equal("None", failpoint.ActionNone.String())
	s.Equal("Pause", failpoint.ActionPause.String())
	s.Equal("On", failpoint.ActionOn.String())
	s.Equal("Action(99)", failpoint.Action(99).String())
}
