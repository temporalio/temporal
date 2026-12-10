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
	for _, tc := range []struct {
		action failpoint.Action
		want   string
	}{
		{failpoint.ActionNone, "None"},
		{failpoint.ActionReturn, "Return"},
		{failpoint.ActionCall, "Call"},
		{failpoint.ActionBlock, "Block"},
		{failpoint.ActionPause, "Pause"},
		{failpoint.ActionOn, "On"},
		{failpoint.ActionError, "Error"},
		{failpoint.ActionDelay, "Delay"},
		{failpoint.ActionPanic, "Panic"},
		{failpoint.Action(99), "Action(99)"},
	} {
		s.Run(tc.want, func(s *actionSuite) {
			s.Equal(tc.want, tc.action.String())
		})
	}
}
