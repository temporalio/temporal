package tests

import (
	"testing"

	activitypb "go.temporal.io/api/activity/v1"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/tests/testcore"
)

// activityImplementation is one of the activity implementations that parity tests compare.
type activityImplementation struct {
	name  string
	drive func(*testing.T, *testcore.TestEnv, activityConfig, []model.Event) parityActivity
}

var (
	legacyWorkflowActivity = activityImplementation{
		name: "WorkflowActivity",
		drive: func(t *testing.T, env *testcore.TestEnv, cfg activityConfig, trace []model.Event) parityActivity {
			return newWFADriver(t, env, cfg).driveTrace(t, trace)
		},
	}
	chasmWorkflowActivity = activityImplementation{
		name: "ChasmWorkflowActivity",
		drive: func(t *testing.T, env *testcore.TestEnv, cfg activityConfig, trace []model.Event) parityActivity {
			cfg.HandoffOptions = &activitypb.HandoffOptions{}
			return newWFADriver(t, env, cfg).driveTrace(t, handOffFailingAttempts(trace))
		},
	}
	standaloneActivity = activityImplementation{
		name: "StandaloneActivity",
		drive: func(t *testing.T, env *testcore.TestEnv, cfg activityConfig, trace []model.Event) parityActivity {
			return newSAADriver(t, env, cfg).driveTrace(t, trace)
		},
	}

	// allActivityImplementations is for behavior every activity shares.
	allActivityImplementations = []activityImplementation{legacyWorkflowActivity, chasmWorkflowActivity, standaloneActivity}
	// workflowActivityImplementations is for behavior that involves the parent workflow.
	workflowActivityImplementations = []activityImplementation{legacyWorkflowActivity, chasmWorkflowActivity}
	// chasmActivityImplementations is for behavior of the shared CHASM engine that legacy workflow
	// activities do not have.
	chasmActivityImplementations = []activityImplementation{chasmWorkflowActivity, standaloneActivity}
)

// runParity drives the same trace through each implementation in its own subtest and hands the
// resulting activity to check. Choose the widest group the behavior applies to, so that a new test
// covers every implementation unless it says otherwise.
func (s *activityParityTestSuite) runParity(
	implementations []activityImplementation,
	env *testcore.TestEnv,
	cfg activityConfig,
	trace []model.Event,
	check func(*testing.T, parityActivity),
) {
	for _, implementation := range implementations {
		s.Run(implementation.name, func(s *activityParityTestSuite) {
			t := s.T()
			check(t, implementation.drive(t, env, cfg, trace))
		})
	}
}

// handOffFailingAttempts inserts a handoff into each attempt that the trace goes on to fail or time
// out. Before handoff, such a failure is retried under the handoff retry policy and keeps the activity
// attempt; only after handoff does it follow the main retry policy, as it does for an activity
// without handoff options.
func handOffFailingAttempts(trace []model.Event) []model.Event {
	result := make([]model.Event, 0, len(trace))
	for i, e := range trace {
		result = append(result, e)
		if e.Type == model.PollType && attemptFails(trace[i+1:]) {
			result = append(result, model.Handoff)
		}
	}
	return result
}

// attemptFails reports whether the attempt that events continue ends in a failure or attempt timeout.
func attemptFails(events []model.Event) bool {
	for _, e := range events {
		switch e.Type {
		case model.PollType:
			return false
		case model.RespondFailedType, model.RespondFailedByIDType,
			model.StartToCloseElapsesType, model.HeartbeatElapsesType:
			return true
		default:
		}
	}
	return false
}

func (s *ActivityDriverSuite) TestHandOffFailingAttempts() {
	for _, tc := range []struct {
		name            string
		trace, expected []model.Event
	}{
		{
			name:     "OnlyAttemptsThatFail",
			trace:    []model.Event{model.Poll, model.FailRetryably, model.BackoffElapses, model.Poll, model.Complete},
			expected: []model.Event{model.Poll, model.Handoff, model.FailRetryably, model.BackoffElapses, model.Poll, model.Complete},
		},
		{
			name:     "ImmediatelyAfterPickup",
			trace:    []model.Event{model.Poll, model.Heartbeat, model.HeartbeatElapses},
			expected: []model.Event{model.Poll, model.Handoff, model.Heartbeat, model.HeartbeatElapses},
		},
		{
			name:     "NotForScheduleToClose",
			trace:    []model.Event{model.Poll, model.ScheduleToCloseElapses},
			expected: []model.Event{model.Poll, model.ScheduleToCloseElapses},
		},
	} {
		s.Run(tc.name, func(s *ActivityDriverSuite) {
			s.Equal(tc.expected, handOffFailingAttempts(tc.trace))
		})
	}
}
