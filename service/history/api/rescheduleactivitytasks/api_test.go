package rescheduleactivitytasks

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/cluster/clustertest"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

type testEnv struct {
	shard           *historyi.MockShardContext
	workflowContext *historyi.MockWorkflowContext
	mutableState    *historyi.MockMutableState
	checker         api.WorkflowConsistencyChecker
}

func newTestEnv(t *testing.T, running bool) *testEnv {
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	registry.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
	shard.EXPECT().GetConfig().Return(tests.NewDynamicConfig()).AnyTimes()
	shard.EXPECT().GetLogger().Return(log.NewTestLogger()).AnyTimes()
	shard.EXPECT().GetThrottledLogger().Return(log.NewTestLogger()).AnyTimes()
	shard.EXPECT().GetTimeSource().Return(clock.NewRealTimeSource()).AnyTimes()
	shard.EXPECT().GetClusterMetadata().Return(clustertest.NewMetadataForTest(cluster.NewTestClusterMetadataConfig(true, true))).AnyTimes()
	shard.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()
	shard.EXPECT().GetShardID().Return(int32(1)).AnyTimes()

	mutableState := historyi.NewMockMutableState(ctrl)
	mutableState.EXPECT().IsWorkflowExecutionRunning().Return(running).AnyTimes()
	mutableState.EXPECT().GetWorkflowType().Return(&commonpb.WorkflowType{Name: "workflow-type"}).AnyTimes()
	mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{WorkflowId: tests.WorkflowID}).AnyTimes()
	mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: tests.RunID}).AnyTimes()
	mutableState.EXPECT().GetEffectiveVersioningBehavior().Return(enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED).AnyTimes()
	mutableState.EXPECT().GetNextEventID().Return(int64(100)).AnyTimes()

	workflowContext := historyi.NewMockWorkflowContext(ctrl)
	workflowContext.EXPECT().LoadMutableState(gomock.Any(), shard).Return(mutableState, nil).AnyTimes()
	workflowCache := wcache.NewMockCache(ctrl)
	workflowCache.EXPECT().GetOrCreateChasmExecution(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(workflowContext, wcache.NoopReleaseFn, nil).AnyTimes()

	return &testEnv{
		shard:           shard,
		workflowContext: workflowContext,
		mutableState:    mutableState,
		checker:         api.NewWorkflowConsistencyChecker(shard, workflowCache),
	}
}

// expectActivity makes scheduledEventID a running activity at attempt.
func (e *testEnv) expectActivity(scheduledEventID int64, attempt int32) *persistencespb.ActivityInfo {
	ai := &persistencespb.ActivityInfo{
		ScheduledEventId:   scheduledEventID,
		StartedEventId:     scheduledEventID + 1,
		Attempt:            attempt,
		TaskQueue:          "task-queue",
		FirstScheduledTime: timestamp.TimeNowPtrUtcAddSeconds(-10),
		StartedTime:        timestamp.TimeNowPtrUtcAddSeconds(-5),
	}
	e.mutableState.EXPECT().GetActivityInfo(scheduledEventID).Return(ai, true).AnyTimes()
	return ai
}

func newToken(scheduledEventID int64, attempt int32) *tokenspb.Task {
	return &tokenspb.Task{
		NamespaceId:      tests.NamespaceID.String(),
		WorkflowId:       tests.WorkflowID,
		RunId:            tests.RunID,
		ScheduledEventId: scheduledEventID,
		ActivityId:       "activity",
		ActivityType:     "activity-type",
		Attempt:          attempt,
	}
}

func retryableLeaseExpiredFailure() gomock.Matcher {
	return gomock.Cond(func(f *failurepb.Failure) bool {
		return f.GetMessage() == "Activity worker lease expired" && !f.GetServerFailureInfo().GetNonRetryable()
	})
}

func TestInvokeReschedulesRunningAttemptsInOneUpdate(t *testing.T) {
	env := newTestEnv(t, true)
	first := env.expectActivity(5, 1)
	second := env.expectActivity(7, 3)
	// This attempt already ended: the activity has moved on to attempt 2.
	env.expectActivity(9, 2)
	for _, ai := range []*persistencespb.ActivityInfo{first, second} {
		env.mutableState.EXPECT().RecordLastActivityCompleteTime(ai)
		env.mutableState.EXPECT().RetryActivity(ai, retryableLeaseExpiredFailure()).Return(enumspb.RETRY_STATE_IN_PROGRESS, nil)
	}
	env.workflowContext.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), env.shard).Return(nil).Times(1)

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 1), newToken(7, 3), newToken(9, 1)}, env.shard, env.checker)
	require.NoError(t, err)
}

func TestInvokeFailsActivityWithNoRetriesLeft(t *testing.T) {
	env := newTestEnv(t, true)
	ai := env.expectActivity(5, 3)
	env.mutableState.EXPECT().RecordLastActivityCompleteTime(ai)
	env.mutableState.EXPECT().RetryActivity(ai, gomock.Any()).Return(enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, nil)
	env.mutableState.EXPECT().AddActivityTaskFailedEvent(
		int64(5), int64(6), retryableLeaseExpiredFailure(), enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, consts.IdentityHistoryService, nil,
	).Return(nil, nil)
	env.mutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	env.mutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	env.mutableState.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(nil, nil)
	env.workflowContext.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), env.shard).Return(nil)

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 3)}, env.shard, env.checker)
	require.NoError(t, err)
}

func TestInvokeSkipsUpdateWhenNoAttemptIsRunning(t *testing.T) {
	env := newTestEnv(t, true)
	env.mutableState.EXPECT().GetActivityInfo(int64(5)).Return(nil, false)

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 1)}, env.shard, env.checker)
	require.NoError(t, err)
}

func TestInvokeWorkflowCompleted(t *testing.T) {
	env := newTestEnv(t, false)

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 1)}, env.shard, env.checker)
	require.ErrorIs(t, err, consts.ErrWorkflowCompleted)
}

func TestInvokeStaleState(t *testing.T) {
	env := newTestEnv(t, true)
	env.expectActivity(5, 1)
	env.mutableState.EXPECT().RecordLastActivityCompleteTime(gomock.Any())
	env.mutableState.EXPECT().RetryActivity(gomock.Any(), gomock.Any()).Return(enumspb.RETRY_STATE_IN_PROGRESS, nil)
	// The activity is beyond the cached state's last event, so the cache is stale and nothing is written.
	env.mutableState.EXPECT().GetActivityInfo(int64(200)).Return(nil, false)

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 1), newToken(200, 1)}, env.shard, env.checker)
	require.ErrorIs(t, err, consts.ErrStaleState)
}

func TestInvokeRejectsTokensFromTwoWorkflows(t *testing.T) {
	env := newTestEnv(t, true)
	other := newToken(5, 1)
	other.WorkflowId = "other-workflow"

	err := Invoke(t.Context(), tests.NamespaceID, []*tokenspb.Task{newToken(5, 1), other}, env.shard, env.checker)
	require.ErrorContains(t, err, "must belong to one workflow execution")
}

func TestLatestClock(t *testing.T) {
	older := &clockspb.VectorClock{ShardId: 1, Clock: 5, ClusterId: 1}
	newer := &clockspb.VectorClock{ShardId: 1, Clock: 9, ClusterId: 1}
	tokens := []*tokenspb.Task{{}, {Clock: older}, {Clock: newer}, {Clock: older}}

	require.Same(t, newer, latestClock(tokens))
	require.Nil(t, latestClock([]*tokenspb.Task{{}}))
}
