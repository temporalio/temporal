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
		{action: failpoint.ActionNone, want: "None"},
		{action: failpoint.ActionOn, want: "On"},
		{action: failpoint.ActionPause, want: "Pause"},
		{action: failpoint.Action(99), want: "Action(99)"},
	} {
		s.Run(tc.want, func(s *actionSuite) {
			s.Equal(tc.want, tc.action.String())
		})
	}
}
