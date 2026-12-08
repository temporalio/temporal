package forcerescheduleactivities

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestInvokeRetriesWithBackoffOnce(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	ctx := t.Context()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	timeSource := clock.NewEventTimeSource().Update(now)
	shardContext := shard.NewTestContextWithTimeSource(
		ctrl, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, tests.NewDynamicConfig(), timeSource,
	)
	t.Cleanup(shardContext.StopForTest)
	shardContext.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1))
	shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).Times(2)
	shardContext.Resource.NamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.LocalNamespaceEntry, nil).Times(2)
	shardContext.MockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any())

	registry := hsm.NewRegistry()
	require.NoError(t, workflow.RegisterStateMachine(registry))
	shardContext.SetStateMachineRegistry(registry)
	ms := workflow.NewMutableState(
		shardContext, shardContext.MockEventsCache, shardContext.GetLogger(), tests.LocalNamespaceEntry,
		tests.WorkflowID, tests.RunID, now,
	)
	const retryDelay = 3 * time.Second
	_, ai, err := ms.AddActivityTaskScheduledEvent(4, &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId:             "activity",
		ActivityType:           &commonpb.ActivityType{Name: "activity-type"},
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "activity-queue"},
		ScheduleToCloseTimeout: durationpb.New(time.Minute),
		StartToCloseTimeout:    durationpb.New(20 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(retryDelay),
			BackoffCoefficient: 2,
		},
	}, false)
	require.NoError(t, err)
	token := newToken(ai.GetScheduledEventId())
	_, err = ms.AddActivityTaskStartedEvent(ai, token.GetScheduledEventId(), "request-id", "worker", nil, nil, nil, "", token.GetClock())
	require.NoError(t, err)
	token.StartVersion = ai.GetStartVersion()
	ms.PopTasks()

	checker := api.NewMockWorkflowConsistencyChecker(ctrl)
	wfContext := historyi.NewMockWorkflowContext(ctrl)
	wfContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, shardContext).Return(nil)
	lease := api.NewWorkflowLease(wfContext, func(err error) { require.NoError(t, err) }, ms)
	checker.EXPECT().GetWorkflowLease(ctx, token.GetClock(), tests.WorkflowKey, locks.PriorityHigh).Return(lease, nil).Times(2)

	require.NoError(t, Invoke(ctx, token, shardContext, checker))
	require.NoError(t, Invoke(ctx, token, shardContext, checker))
	require.Equal(t, common.EmptyEventID, ai.GetStartedEventId())
	require.Equal(t, now, ai.GetLastAttemptCompleteTime().AsTime())
	require.Equal(t, []tasks.Task{&tasks.ActivityRetryTimerTask{
		WorkflowKey:         tests.WorkflowKey,
		Version:             ai.GetVersion(),
		VisibilityTimestamp: now.Add(retryDelay),
		EventID:             token.GetScheduledEventId(),
		Attempt:             2,
		Stamp:               ai.GetStamp(),
	}}, ms.PopTasks()[tasks.CategoryTimer])
}

func TestInvokeSkipsObsoleteAttempts(t *testing.T) {
	t.Parallel()

	token := newToken(5)

	for _, tc := range []struct {
		name         string
		workflowDone bool
		activity     *persistencespb.ActivityInfo
		missingRun   bool
	}{
		{name: "workflow completed", workflowDone: true},
		{name: "activity completed"},
		{name: "run deleted", missingRun: true},
		{name: "activity has not started", activity: &persistencespb.ActivityInfo{
			Attempt: 1, StartVersion: 100, StartedClock: token.GetClock(),
		}},
		{name: "newer attempt", activity: &persistencespb.ActivityInfo{
			StartedEventId: common.TransientEventID, Attempt: 2, StartVersion: 100, StartedClock: token.GetClock(),
		}},
		{name: "different start version", activity: &persistencespb.ActivityInfo{
			StartedEventId: common.TransientEventID, Attempt: 1, StartVersion: 101, StartedClock: token.GetClock(),
		}},
		{name: "attempt number reused after reset", activity: &persistencespb.ActivityInfo{
			StartedEventId: common.TransientEventID, Attempt: 1, StartVersion: 100,
			StartedClock: &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 43},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ctx := t.Context()
			shardContext := mockActiveShard(ctrl)
			checker := api.NewMockWorkflowConsistencyChecker(ctrl)
			getLease := checker.EXPECT().GetWorkflowLease(ctx, token.GetClock(), tests.WorkflowKey, locks.PriorityHigh)
			if tc.missingRun {
				getLease.Return(nil, serviceerror.NewNotFound("run deleted"))
			} else {
				ms := historyi.NewMockMutableState(ctrl)
				ms.EXPECT().IsWorkflowExecutionRunning().Return(!tc.workflowDone)
				if !tc.workflowDone {
					ms.EXPECT().GetActivityInfo(token.GetScheduledEventId()).Return(tc.activity, tc.activity != nil)
				}
				wfContext := historyi.NewMockWorkflowContext(ctrl)
				getLease.Return(api.NewWorkflowLease(wfContext, func(err error) { require.NoError(t, err) }, ms), nil)
			}
			require.NoError(t, Invoke(ctx, token, shardContext, checker))
		})
	}
}

func TestInvokeSkipsUnsupportedTokens(t *testing.T) {
	t.Parallel()

	require.NoError(t, Invoke(t.Context(), nil, nil, nil))

	token := newToken(5)
	token.ComponentRef = []byte("standalone-activity")
	require.NoError(t, Invoke(t.Context(), token, nil, nil))

	token.ComponentRef = nil
	token.RunId = ""
	require.NoError(t, Invoke(t.Context(), token, nil, nil))
}

func TestInvokeRecordsTerminalFailure(t *testing.T) {
	t.Parallel()

	for _, retryState := range []enumspb.RetryState{
		enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
		enumspb.RETRY_STATE_CANCEL_REQUESTED,
	} {
		t.Run(retryState.String(), func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ctx := t.Context()
			shardContext := mockActiveShard(ctrl)
			token := newToken(5)
			ai := &persistencespb.ActivityInfo{
				StartedEventId:  common.TransientEventID,
				StartedIdentity: "worker",
				StartedClock:    token.GetClock(),
				Attempt:         token.GetAttempt(),
				StartVersion:    token.GetStartVersion(),
				Version:         token.GetStartVersion() + 1,
			}
			checker := api.NewMockWorkflowConsistencyChecker(ctrl)
			ms := historyi.NewMockMutableState(ctrl)
			wfContext := historyi.NewMockWorkflowContext(ctrl)
			lease := api.NewWorkflowLease(wfContext, func(err error) { require.NoError(t, err) }, ms)
			checker.EXPECT().GetWorkflowLease(ctx, token.GetClock(), tests.WorkflowKey, locks.PriorityHigh).Return(lease, nil)
			ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
			ms.EXPECT().GetActivityInfo(token.GetScheduledEventId()).Return(ai, true)
			workerFailure := gomock.Cond(func(actual *failurepb.Failure) bool {
				return proto.Equal(failure.NewServerFailure("Activity worker lease expired", false), actual)
			})
			gomock.InOrder(
				ms.EXPECT().RecordLastActivityCompleteTime(ai),
				ms.EXPECT().RetryActivity(ai, workerFailure).Return(retryState, nil),
				ms.EXPECT().AddActivityTaskFailedEvent(token.GetScheduledEventId(), ai.GetStartedEventId(), workerFailure, retryState, ai.GetStartedIdentity(), nil).Return(nil, nil),
				ms.EXPECT().HasPendingWorkflowTask().Return(false),
				ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(false),
				ms.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(nil, nil),
				wfContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, shardContext).Return(nil),
			)
			require.NoError(t, Invoke(ctx, token, shardContext, checker))
		})
	}
}

func mockActiveShard(ctrl *gomock.Controller) *historyi.MockShardContext {
	registry := namespace.NewMockRegistry(ctrl)
	registry.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.LocalNamespaceEntry, nil)
	metadata := cluster.NewMockMetadata(ctrl)
	metadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName)
	shardContext := historyi.NewMockShardContext(ctrl)
	shardContext.EXPECT().GetNamespaceRegistry().Return(registry)
	shardContext.EXPECT().GetClusterMetadata().Return(metadata)
	return shardContext
}

func newToken(scheduledEventID int64) *tokenspb.Task {
	return &tokenspb.Task{
		NamespaceId:      tests.NamespaceID.String(),
		WorkflowId:       tests.WorkflowID,
		RunId:            tests.RunID,
		ScheduledEventId: scheduledEventID,
		Attempt:          1,
		StartVersion:     100,
		Version:          100,
		Clock:            &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 42},
	}
}
