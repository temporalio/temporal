package updateactivityoptions

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	apiactivitypb "go.temporal.io/api/activity/v1" //nolint:importas
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestChasmUpdateUsesExistingWorkflowLease(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	mutableState := historyi.NewMockMutableState(controller)
	workflowContext := historyi.NewMockWorkflowContext(controller)
	shard := historyi.NewMockShardContext(controller)
	checker := api.NewMockWorkflowConsistencyChecker(controller)
	chasmContext := &chasm.MockMutableContext{}
	child := &activity.Activity{ActivityState: &activitypb.ActivityState{
		Status: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED, LastUpdateOptionsRequestId: "request-id",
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
	mutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	mutableState.EXPECT().GetActivityByActivityID("activity").Return(info, true)
	mutableState.EXPECT().ChasmWorkflowForActivity(gomock.Any(), int64(42)).DoAndReturn(
		func(context.Context, int64) (*chasmworkflow.Workflow, chasm.MutableContext, error) {
			require.True(t, leased)
			return wf, chasmContext, nil
		},
	).Times(2)
	workflowContext.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), shard).DoAndReturn(
		func(context.Context, historyi.ShardContext) error {
			require.True(t, leased)
			return nil
		},
	).Times(1)
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger())
	shard.EXPECT().GetNamespaceRegistry().Return(nil)
	shard.EXPECT().GetConfig().Return(tests.NewDynamicConfig())

	_, err := Invoke(t.Context(), &historyservice.UpdateActivityOptionsRequest{
		NamespaceId: "namespace-id", RequestId: "request-id",
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			Namespace: "namespace", Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow", RunId: "run"},
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity"},
			ActivityOptions: &apiactivitypb.ActivityOptions{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
		},
	}, shard, checker)
	require.NoError(t, err)
	require.False(t, leased)
}
