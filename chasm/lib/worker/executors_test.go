package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	"go.temporal.io/server/chasm/lib/set"
	"go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common/tasktoken"
	"go.uber.org/mock/gomock"
)

func TestLeaseExpiryValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status workerpb.WorkerGroupStatus
		valid  bool
	}{
		{name: "active group", status: workerpb.WORKER_GROUP_STATUS_ACTIVE, valid: true},
		{name: "inactive group", status: workerpb.WORKER_GROUP_STATUS_INACTIVE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			group := &WorkerGroup{WorkerGroupState: &workerpb.WorkerGroupState{
				Status: tc.status,
			}}
			valid, err := (&leaseExpiryTaskExecutor{}).Validate(&chasm.MockContext{}, group,
				chasm.TaskInvocation{},
				&workerpb.LeaseExpiryTask{})
			require.NoError(t, err)
			require.Equal(t, tc.valid, valid)
		})
	}
}

// newExpiredRecoveryBatch binds activities with tokens to a worker, expires the worker's lease, and returns the
// resulting recovery batch.
func newExpiredRecoveryBatch(t *testing.T, newTokens func(namespaceID string) [][]byte) (context.Context, *chasmtest.Engine, *recoveryBatch, string, [][]byte) {
	t.Helper()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "worker")
	_, err := h.RecordHeartbeat(ctx, request)
	require.NoError(t, err)
	group := readHeartbeatGroup(ctx, t, chasm.ExecutionKey{
		NamespaceID: request.GetNamespaceId(),
		BusinessID:  request.GetWorkerGroupingKey(),
	})
	groupRef := chasm.NewComponentRef[*WorkerGroup](group.key)
	tokens := newTokens(group.key.NamespaceID)
	var mutation set.Mutation[string]
	for _, token := range tokens {
		mutation.Add = append(mutation.Add, string(token))
	}
	_, _, err = chasm.UpdateComponent(ctx, groupRef,
		func(group *WorkerGroup, ctx chasm.MutableContext, _ chasm.NoValue) (chasm.NoValue, error) {
			return nil, group.applyActivityBindings(ctx, map[string]set.Mutation[string]{"worker": mutation})
		}, nil)
	require.NoError(t, err)

	timeSource.Advance(time.Minute)
	_, err = engine.FirePureTasks(groupRef, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateCompleted, readHeartbeatGroup(ctx, t, group.key).state)
	batch, err := chasm.ReadComponent(ctx, groupRef,
		func(group *WorkerGroup, ctx chasm.Context, _ chasm.NoValue) (*recoveryBatch, error) {
			return group.RecoveryBatches[0].Get(ctx), nil
		}, nil)
	require.NoError(t, err)
	return ctx, engine, batch, group.key.NamespaceID, tokens
}

func newWorkflowActivityToken(t *testing.T, namespaceID string, activityID string) []byte {
	token, err := tasktoken.NewSerializer().Serialize(&tokenspb.Task{
		NamespaceId:      namespaceID,
		WorkflowId:       "workflow-id",
		RunId:            "run-id",
		ActivityId:       activityID,
		Attempt:          1,
		ScheduledEventId: 5,
	})
	require.NoError(t, err)
	return token
}

func TestRecoverActivitiesTaskRetriesAfterExpiry(t *testing.T) {
	t.Parallel()
	ctx, engine, batch, namespaceID, tokens := newExpiredRecoveryBatch(t, func(namespaceID string) [][]byte {
		return [][]byte{newWorkflowActivityToken(t, namespaceID, "activity-id")}
	})

	historyClient := historyservicemock.NewMockHistoryServiceClient(gomock.NewController(t))
	expected := &historyservice.ForceRescheduleActivitiesRequest{
		NamespaceId: namespaceID,
		ShardId:     1,
		TaskTokens:  tokens,
	}
	transportErr := serviceerror.NewUnavailable("response lost")
	gomock.InOrder(
		historyClient.EXPECT().ForceRescheduleActivities(gomock.Any(), expected).Return(nil, transportErr),
		historyClient.EXPECT().ForceRescheduleActivities(gomock.Any(), expected).Return(&historyservice.ForceRescheduleActivitiesResponse{}, nil),
	)
	executor := &recoverActivitiesTaskExecutor{historyClient: historyClient}
	task := &workerpb.RecoverActivitiesTask{}
	dropped, err := chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.False(t, dropped)
	require.ErrorIs(t, err, transportErr)
	dropped, err = chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.NoError(t, err)
	require.False(t, dropped)
	dropped, err = chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.NoError(t, err)
	require.True(t, dropped)
}

func TestRecoverActivitiesTaskRetriesFailedTokens(t *testing.T) {
	t.Parallel()
	ctx, engine, batch, namespaceID, tokens := newExpiredRecoveryBatch(t, func(namespaceID string) [][]byte {
		return [][]byte{
			newWorkflowActivityToken(t, namespaceID, "activity-a"),
			newWorkflowActivityToken(t, namespaceID, "activity-b"),
		}
	})

	historyClient := historyservicemock.NewMockHistoryServiceClient(gomock.NewController(t))
	gomock.InOrder(
		historyClient.EXPECT().ForceRescheduleActivities(gomock.Any(), &historyservice.ForceRescheduleActivitiesRequest{
			NamespaceId: namespaceID,
			ShardId:     1,
			TaskTokens:  tokens,
		}).Return(&historyservice.ForceRescheduleActivitiesResponse{FailedTaskTokens: tokens[1:]}, nil),
		// Only the attempt that failed is sent again.
		historyClient.EXPECT().ForceRescheduleActivities(gomock.Any(), &historyservice.ForceRescheduleActivitiesRequest{
			NamespaceId: namespaceID,
			ShardId:     1,
			TaskTokens:  tokens[1:],
		}).Return(&historyservice.ForceRescheduleActivitiesResponse{}, nil),
	)
	executor := &recoverActivitiesTaskExecutor{historyClient: historyClient}
	task := &workerpb.RecoverActivitiesTask{}
	dropped, err := chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.False(t, dropped)
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailable)
	dropped, err = chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.NoError(t, err)
	require.False(t, dropped)
	dropped, err = chasmtest.ExecuteSideEffectTask(ctx, engine, batch, executor, chasm.TaskAttributes{}, task)
	require.NoError(t, err)
	require.True(t, dropped)
}
