package activity

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/metrics"
)

type prepareRetryRecordingStore struct {
	*Activity
	calls int
	err   error
	pause bool
}

func (s *prepareRetryRecordingStore) PrepareRetry(ctx chasm.MutableContext, a *Activity) error {
	s.calls++
	if s.pause {
		return TransitionPaused.Apply(a, ctx, pauseEvent{metricsHandler: metrics.NoopMetricsHandler})
	}
	return s.err
}

func TestPrepareRetryDuringScheduledHandoffTimeout(t *testing.T) {
	a, ctx := newHandoffRetryTestActivity(t)
	owner := &prepareRetryRecordingStore{Activity: a}
	a.Store = chasm.NewMockParentPtr[ActivityStore](owner)
	now := ctx.Now(a)
	ctx.HandleNow = func(chasm.Component) time.Time { return now }
	attempt := a.LastAttempt.Get(ctx)
	initialAttempt := attempt.GetCount()
	deadline := attempt.GetHandoffState().GetStartToCloseStartedTime().AsTime().Add(a.GetStartToCloseTimeout().AsDuration())
	timeoutTask := &activitypb.HandoffStartToCloseTimeoutTask{Stamp: attempt.GetHandoffState().GetStartToCloseStamp()}

	retryState, err := a.tryReschedule(ctx, retryEvent{overridingRetryInterval: 90 * time.Second, failure: &failurepb.Failure{Message: "submission failed"}})
	require.NoError(t, err)
	require.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, a.GetStatus())
	require.Equal(t, 1, owner.calls, "started handoff retry invokes the hook")

	now = deadline
	handler := newHandoffStartToCloseTimeoutTaskHandler()
	attrs := chasm.TaskAttributes{ScheduledTime: now}
	valid, err := handler.Validate(ctx, a, chasm.TaskInvocation{TaskAttributes: attrs}, timeoutTask)
	require.NoError(t, err)
	require.True(t, valid)
	require.NoError(t, handler.Execute(ctx, a, attrs, timeoutTask))
	require.Equal(t, initialAttempt+1, attempt.GetCount())
	require.Equal(t, activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, attempt.GetPendingRetryType())
	require.Equal(t, 2, owner.calls, "scheduled timeout invokes the hook before activity retry")
}

func TestPrepareRetryErrorDuringScheduledHandoffTimeout(t *testing.T) {
	a, ctx := newHandoffRetryTestActivity(t)
	a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
	hookErr := errors.New("prepare retry failed")
	owner := &prepareRetryRecordingStore{Activity: a, err: hookErr}
	a.Store = chasm.NewMockParentPtr[ActivityStore](owner)
	attempt := a.LastAttempt.Get(ctx)
	originalCount, originalStamp := attempt.GetCount(), attempt.GetStamp()

	_, err := a.tryReschedule(ctx, retryEvent{
		serverTimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		failure:           createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_START_TO_CLOSE),
	})
	require.ErrorIs(t, err, hookErr)
	require.Equal(t, 1, owner.calls)
	require.Equal(t, originalCount, attempt.GetCount())
	require.Equal(t, originalStamp, attempt.GetStamp())
	require.Empty(t, ctx.Tasks)
}

func TestPrepareRetryPausesScheduledHandoffTimeout(t *testing.T) {
	a, ctx := newHandoffRetryTestActivity(t)
	a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
	owner := &prepareRetryRecordingStore{Activity: a, pause: true}
	a.Store = chasm.NewMockParentPtr[ActivityStore](owner)
	attempt := a.LastAttempt.Get(ctx)
	originalCount := attempt.GetCount()

	state, err := a.tryReschedule(ctx, retryEvent{
		serverTimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		failure:           createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_START_TO_CLOSE),
	})
	require.NoError(t, err)
	require.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, state)
	require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED, a.GetStatus())
	require.Equal(t, originalCount+1, attempt.GetCount())
	require.Equal(t, activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, attempt.GetPendingRetryType())
	require.Empty(t, ctx.Tasks)

	_, err = a.Unpause(ctx, &activitypb.UnpauseActivityExecutionRequest{
		FrontendRequest: &workflowservice.UnpauseActivityExecutionRequest{},
	})
	require.NoError(t, err)
	require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, a.GetStatus())
	require.NotEmpty(t, ctx.Tasks)
}
