package pauseactivity

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestChasmPauseUsesExistingWorkflowLease(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	mutableState := historyi.NewMockMutableState(controller)
	workflowContext := historyi.NewMockWorkflowContext(controller)
	shard := historyi.NewMockShardContext(controller)
	checker := api.NewMockWorkflowConsistencyChecker(controller)
	chasmContext := &chasm.MockMutableContext{}
	child := &activity.Activity{ActivityState: &activitypb.ActivityState{
		Status: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED, LastPauseState: &activitypb.ActivityPauseState{RequestId: "request-id"},
	}}
	wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *activity.Activity]{
		42: chasm.NewComponentField(chasmContext, child),
	}}
	info := &persistencespb.ActivityInfo{ScheduledEventId: 42, ActivityId: "activity", Paused: true}
	var leased bool
	lease := api.NewWorkflowLease(workflowContext, func(err error) {
		require.NoError(t, err)
		require.True(t, leased)
		leased = false
	}, mutableState)
	checker.EXPECT().GetWorkflowLease(gomock.Any(), nil, gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *clockspb.VectorClock, definition.WorkflowKey, locks.Priority) (api.WorkflowLease, error) {
			require.False(t, leased)
			leased = true
			return lease, nil
		},
	).Times(1)
	mutableState.EXPECT().IsWorkflowExecutionRunning().Return(true).Times(2)
	mutableState.EXPECT().GetActivityByActivityID("activity").Return(info, true).Times(2)
	mutableState.EXPECT().ChasmWorkflowForActivity(gomock.Any(), int64(42)).DoAndReturn(
		func(context.Context, int64) (*chasmworkflow.Workflow, chasm.MutableContext, error) {
			require.True(t, leased)
			return wf, chasmContext, nil
		},
	).Times(2)
	mutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "namespace"}, &persistencespb.NamespaceConfig{}, "cluster",
	))
	mutableState.EXPECT().UpdateActivity(int64(42), gomock.Any()).DoAndReturn(
		func(_ int64, update historyi.ActivityUpdater) error {
			require.True(t, leased)
			return update(info, mutableState)
		},
	)
	workflowContext.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), shard).DoAndReturn(
		func(context.Context, historyi.ShardContext) error {
			require.True(t, leased)
			return nil
		},
	).Times(1)
	shard.EXPECT().GetTimeSource().Return(clock.NewRealTimeSource())

	_, err := Invoke(t.Context(), &historyservice.PauseActivityRequest{
		NamespaceId: "namespace-id",
		FrontendRequest: &workflowservice.PauseActivityRequest{
			Namespace: "namespace", RequestId: "request-id", Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow", RunId: "run"},
			Activity: &workflowservice.PauseActivityRequest_Id{Id: "activity"},
		},
	}, shard, checker)
	require.NoError(t, err)
	require.False(t, leased)
}
