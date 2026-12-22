package worker

import (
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

func TestRecoverActivitiesTaskRetriesAfterExpiry(t *testing.T) {
	t.Parallel()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "worker")
	_, err := h.RecordHeartbeat(ctx, request)
	require.NoError(t, err)
	group := readHeartbeatGroup(ctx, t, chasm.ExecutionKey{
		NamespaceID: request.GetNamespaceId(),
		BusinessID:  request.GetWorkerGroupingKey(),
	})
	groupRef := chasm.NewComponentRef[*WorkerGroup](group.key)
	token, err := tasktoken.NewSerializer().Serialize(&tokenspb.Task{
		NamespaceId:      group.key.NamespaceID,
		WorkflowId:       "workflow-id",
		RunId:            "run-id",
		ActivityId:       "activity-id",
		Attempt:          1,
		ScheduledEventId: 5,
	})
	require.NoError(t, err)
	_, _, err = chasm.UpdateComponent(ctx, groupRef,
		func(group *WorkerGroup, ctx chasm.MutableContext, _ chasm.NoValue) (chasm.NoValue, error) {
			return nil, group.applyActivityBindings(ctx, map[string]set.Mutation[string]{"worker": {Add: []string{string(token)}}})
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

	historyClient := historyservicemock.NewMockHistoryServiceClient(gomock.NewController(t))
	expected := &historyservice.ForceRescheduleActivitiesRequest{
		NamespaceId: group.key.NamespaceID,
		ShardId:     1,
		TaskTokens:  [][]byte{token},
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
