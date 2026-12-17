package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestChasmPendingActivityDoesNotProjectWorkflowVersionMetadata(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) }}}
	child := &activity.Activity{ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED}, LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{})}
	wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *activity.Activity]{42: chasm.NewComponentField(ctx, child)}}
	ms := historyi.NewMockMutableState(gomock.NewController(t))
	ms.EXPECT().ChasmEnabled().Return(true)
	ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, ctx, nil)
	ai := &persistencespb.ActivityInfo{
		ScheduledEventId: 42, ActivityId: "activity", LastWorkerDeploymentVersion: "deployment:build",
		LastDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build"},
		BuildIdInfo:           &persistencespb.ActivityInfo_LastIndependentlyAssignedBuildId{LastIndependentlyAssignedBuildId: "build"},
	}
	info, err := GetPendingActivityInfo(context.Background(), ms, ai)
	require.NoError(t, err)
	require.Empty(t, info.GetLastWorkerDeploymentVersion()) //nolint:staticcheck // Verify the deprecated Describe field stays empty.
	require.Nil(t, info.GetLastDeploymentVersion())
	require.Nil(t, info.GetAssignedBuildId())
}

func TestChasmPendingActivityCancellationTakesPrecedenceOverPause(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		cancelRequested bool
		wantState       enumspb.PendingActivityState
	}{
		{name: "paused", wantState: enumspb.PENDING_ACTIVITY_STATE_PAUSED},
		{name: "paused with cancellation requested", cancelRequested: true, wantState: enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) }}}
			child := &activity.Activity{ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED}, LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{})}
			wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *activity.Activity]{42: chasm.NewComponentField(ctx, child)}}
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().ChasmEnabled().Return(true)
			ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, ctx, nil)
			ai := &persistencespb.ActivityInfo{ScheduledEventId: 42, ActivityId: "activity", Paused: true, CancelRequested: tc.cancelRequested}

			info, err := GetPendingActivityInfo(context.Background(), ms, ai)
			require.NoError(t, err)
			require.Equal(t, tc.wantState, info.GetState())
			require.True(t, info.GetPaused())
		})
	}
}
