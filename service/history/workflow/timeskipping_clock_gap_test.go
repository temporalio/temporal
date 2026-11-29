package workflow

import (
	"time"

	commonpb "go.temporal.io/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// advancingTimeSkippingClock models physical time passing after target selection.
type advancingTimeSkippingClock struct {
	clock.TimeSource
	base  time.Time
	calls int
}

func (c *advancingTimeSkippingClock) Now() time.Time {
	c.calls++
	if c.calls == 1 {
		return c.base
	}
	return c.base.Add(3 * time.Nanosecond)
}

func (s *mutableStateSuite) TestTimeSkippingClockAdvancesBeforeEventCreation() {
	for _, tc := range []struct {
		name             string
		targetDelay      time.Duration
		expectedIncrease time.Duration
	}{
		{name: "TargetBecomesPast", targetDelay: time.Nanosecond},
		{name: "TargetBecomesCurrent", targetDelay: 3 * time.Nanosecond},
		{name: "TargetRemainsFuture", targetDelay: 5 * time.Nanosecond, expectedIncrease: 2 * time.Nanosecond},
	} {
		s.Run(tc.name, func() {
			base := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
			initialOffset := 10 * time.Nanosecond
			source := &advancingTimeSkippingClock{
				TimeSource: clock.NewEventTimeSource().Update(base),
				base:       base,
			}
			s.mockConfig.WorkflowTimeSkippingEnabled = func(string) bool { return true }
			s.mockConfig.TimeSkippingMaxAccumulatedDuration = func() time.Duration { return time.Hour }
			s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
				Config:                     &commonpb.TimeSkippingConfig{Enabled: true, MaxSessionSkipCount: 100},
				AccumulatedSkippedDuration: durationpb.New(initialOffset),
			}
			s.mutableState.timeSource = source
			s.mutableState.wrapTimeSourceWithTimeSkipping()
			s.mutableState.pendingTimerInfoIDs = map[string]*persistencespb.TimerInfo{
				"next": {TimerId: "next", ExpiryTime: timestamppb.New(base.Add(initialOffset + tc.targetDelay))},
			}
			s.mutableState.executionInfo.LastCompletedWorkflowTaskStartedEventId = 1
			s.mutableState.executionInfo.WorkflowRunExpirationTime = nil
			s.mutableState.executionInfo.WorkflowExecutionExpirationTime = nil

			needRegen := s.mutableState.closeTransactionHandleWorkflowTimeSkipping(
				s.T().Context(), historyi.TransactionPolicyActive,
			)

			s.Require().Equal(initialOffset+tc.expectedIncrease, s.mutableState.accumulatedSkippedDuration())
			s.Require().Equal(tc.expectedIncrease > 0, needRegen)
			s.Require().Equal(int32(1), s.mutableState.executionInfo.TimeSkippingInfo.SessionSkipCount)
		})
	}
}

// Existing history keeps its original interpretation when replayed.
func (s *mutableStateSuite) TestTimeSkippingReplaysExistingNegativeDelta() {
	base := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		Config:                     &commonpb.TimeSkippingConfig{Enabled: true, MaxSessionSkipCount: 100},
		AccumulatedSkippedDuration: durationpb.New(10 * time.Nanosecond),
	}
	// Construct the historical event directly, bypassing new-event normalization.
	event := s.mutableState.hBuilder.AddWorkflowExecutionTimeSkippingTransitionedEvent(base, false)
	event.EventTime = timestamppb.New(base.Add(2 * time.Nanosecond))
	event.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().TargetTime = timestamppb.New(base)

	err := s.mutableState.ApplyWorkflowExecutionTimeSkippingTransitionedEvent(s.T().Context(), event)

	s.Require().NoError(err)
	s.Require().Equal(8*time.Nanosecond, s.mutableState.accumulatedSkippedDuration())
}
