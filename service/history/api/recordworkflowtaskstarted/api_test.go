package recordworkflowtaskstarted

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

type mutableStateModifier func(*historyi.MockMutableState)

func TestRecordWorkflowTaskStarted_Errors(t *testing.T) {
	t.Run("Stamp Mismatch", func(t *testing.T) {
		resp, err := invoke(t, func(mutableState *historyi.MockMutableState) {
			executionInfo := &persistencespb.WorkflowExecutionInfo{WorkflowTaskStamp: 1}
			mutableState.EXPECT().GetExecutionInfo().Return(executionInfo).Times(1)
		})()

		require.Nil(t, resp)
		require.Error(t, err)
		var obsoleteErr *serviceerrors.ObsoleteMatchingTask
		require.ErrorAs(t, err, &obsoleteErr)
		require.Contains(t, err.Error(), "Workflow task stamp mismatch")
	})

	t.Run("Task Not Found", func(t *testing.T) {
		resp, err := invoke(t, func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(nil).Times(1)
		})()

		require.Nil(t, resp)
		require.Error(t, err)
		var notFoundErr *serviceerror.NotFound
		require.ErrorAs(t, err, &notFoundErr)
		require.Contains(t, err.Error(), "Workflow task not found")
	})

	t.Run("Workflow Completed", func(t *testing.T) {
		resp, err := invoke(t, func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().IsWorkflowExecutionRunning().Return(false).Times(1)
		})()

		require.Nil(t, resp)
		require.Error(t, err)
		require.Equal(t, consts.ErrWorkflowCompleted, err)
	})
}

// After an MCN handover, a cell that is no longer active for a workflow may still hold matching tasks
// for it. Those tasks must be validated against this cell's copy of the workflow before the active
// check, so that obsolete tasks are dropped by matching instead of being redispatched forever.
func TestRecordWorkflowTaskStarted_NotActiveCluster(t *testing.T) {
	t.Run("Task already started elsewhere is reported as started", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{
				ScheduledEventID: 42,
				StartedEventID:   43,
				RequestID:        "other-request",
			}).Times(1)
		})()

		require.Nil(t, resp)
		var alreadyStartedErr *serviceerrors.TaskAlreadyStarted
		require.ErrorAs(t, err, &alreadyStartedErr)
	})

	t.Run("Stamp mismatch is reported as obsolete", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, func(mutableState *historyi.MockMutableState) {
			executionInfo := &persistencespb.WorkflowExecutionInfo{WorkflowTaskStamp: 1}
			mutableState.EXPECT().GetExecutionInfo().Return(executionInfo).Times(1)
		})()

		require.Nil(t, resp)
		var obsoleteErr *serviceerrors.ObsoleteMatchingTask
		require.ErrorAs(t, err, &obsoleteErr)
	})

	t.Run("Workflow completed is reported as completed", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().IsWorkflowExecutionRunning().Return(false).Times(1)
		})()

		require.Nil(t, resp)
		require.Equal(t, consts.ErrWorkflowCompleted, err)
	})

	t.Run("Valid task is rejected as namespace not active", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, func(*historyi.MockMutableState) {})()

		require.Nil(t, resp)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})

	t.Run("Retry of a start recorded by the same request is rejected as namespace not active", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{
				ScheduledEventID: 42,
				StartedEventID:   43,
				RequestID:        "test-request",
			}).Times(1)
		})()

		require.Nil(t, resp)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})
}

func invoke(t *testing.T, modifyMutableState mutableStateModifier) func() (*historyservice.RecordWorkflowTaskStartedResponseWithRawHistory, error) {
	return invokeInCluster(t, cluster.TestCurrentClusterName, modifyMutableState)
}

func invokeInCluster(
	t *testing.T,
	currentClusterName string,
	modifyMutableState mutableStateModifier,
) func() (*historyservice.RecordWorkflowTaskStartedResponseWithRawHistory, error) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	testNamespaceID := tests.NamespaceID
	workflowID := uuid.NewString()
	runID := uuid.NewString()
	scheduledEventID := int64(42)

	request := &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId: testNamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      runID,
		},
		ScheduledEventId: scheduledEventID,
		RequestId:        "test-request",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			Identity: "test-worker",
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: "test-tq",
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
		},
	}

	mockNamespaceRegistry := namespace.NewMockRegistry(ctrl)
	mockNamespaceRegistry.EXPECT().GetNamespaceByID(testNamespaceID).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockClusterMetadata := cluster.NewMockMetadata(ctrl)
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(currentClusterName).AnyTimes()
	shardContext := historyi.NewMockShardContext(ctrl)
	shardContext.EXPECT().GetNamespaceRegistry().Return(mockNamespaceRegistry).AnyTimes()
	shardContext.EXPECT().GetClusterMetadata().Return(mockClusterMetadata).AnyTimes()
	shardContext.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()

	mutableState := historyi.NewMockMutableState(ctrl)
	modifyMutableState(mutableState) // must come before setting defaults
	mutableState.EXPECT().GetWorkflowTaskByID(scheduledEventID).Return(&historyi.WorkflowTaskInfo{
		ScheduledEventID: scheduledEventID,
		Stamp:            0,
	}).AnyTimes()
	mutableState.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
	mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()

	mutableState.EXPECT().GetNextEventID().Return(scheduledEventID + 1).AnyTimes()
	mutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(testNamespaceID.String(), workflowID, runID)).AnyTimes()

	mockWorkflowContext := historyi.NewMockWorkflowContext(ctrl)
	mockWorkflowContext.EXPECT().UpdateRegistry(gomock.Any()).Return(nil).AnyTimes()
	workflowLease := api.NewWorkflowLease(mockWorkflowContext, func(_ error) {}, mutableState)

	consistencyChecker := api.NewMockWorkflowConsistencyChecker(ctrl)
	consistencyChecker.EXPECT().GetWorkflowLease(
		gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
	).Return(workflowLease, nil)

	config := &configs.Config{}

	return func() (*historyservice.RecordWorkflowTaskStartedResponseWithRawHistory, error) {
		return Invoke(ctx, request, shardContext, config, nil, nil, consistencyChecker)
	}
}
