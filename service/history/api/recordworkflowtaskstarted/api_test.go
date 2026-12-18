package recordworkflowtaskstarted

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

func TestStaleStartPreservesAdmittedUpdate(t *testing.T) {
	const updateID = "update"
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	sh := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{RangeId: 1}, tests.NewDynamicConfig())
	defer sh.StopForTest()
	sh.Resource.ClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false).AnyTimes()
	c := cache.NewHostLevelCache(sh.GetConfig(), sh.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{})
	we := &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: uuid.NewString()}
	wc, release, err := c.GetOrCreateWorkflowExecution(ctx, sh, tests.NamespaceID, we, locks.PriorityHigh)
	require.NoError(t, err)
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetNamespaceEntry().Return(tests.GlobalNamespaceEntry).AnyTimes()
	ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	ms.EXPECT().VisitUpdates(gomock.Any()).AnyTimes()
	ms.EXPECT().GetCompletedUpdate(ctx, updateID).Return(nil, serviceerror.NewNotFound("missing"))
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
	ms.EXPECT().IsDirty().Return(false).AnyTimes()
	ms.EXPECT().GetQueryRegistry().Return(workflow.NewQueryRegistry()).AnyTimes()
	ms.EXPECT().RemoveSpeculativeWorkflowTaskTimeoutTask().AnyTimes()
	ms.EXPECT().GetWorkflowTaskByID(int64(5)).Return(nil)
	// Admit the update while the original task is pending.
	wc.(*workflow.ContextImpl).MutableState = ms
	reg := wc.UpdateRegistry(ctx)
	upd, _, err := reg.FindOrCreate(ctx, updateID)
	require.NoError(t, err)
	req := &updatepb.Request{
		Meta:  &updatepb.Meta{UpdateId: updateID},
		Input: &updatepb.Input{Name: "handler"},
	}
	require.NoError(t, upd.Admit(req, workflow.WithEffects(effect.Immediate(ctx), ms)))

	// Matching delivers the stale start after the replacement was scheduled.
	checker := api.NewMockWorkflowConsistencyChecker(ctrl)
	checker.EXPECT().GetWorkflowLease(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(api.NewWorkflowLease(wc, release, ms), nil)
	_, err = Invoke(ctx, &historyservice.RecordWorkflowTaskStartedRequest{WorkflowExecution: we, ScheduledEventId: 5}, sh, nil, nil, nil, checker)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	// Reacquire the workflow as the start of the replacement task would.
	wc, release, err = c.GetOrCreateWorkflowExecution(ctx, sh, tests.NamespaceID, we, locks.PriorityHigh)
	require.NoError(t, err)
	defer release(nil)
	wc.(*workflow.ContextImpl).MutableState = ms
	messages := wc.UpdateRegistry(ctx).Send(ctx, true, 8)
	require.Len(t, messages, 1)
	require.Equal(t, updateID, messages[0].GetProtocolInstanceId())
}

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
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, withoutSession(func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{
				ScheduledEventID: 42,
				StartedEventID:   43,
				RequestID:        "other-request",
			}).Times(1)
		}))()

		require.Nil(t, resp)
		var alreadyStartedErr *serviceerrors.TaskAlreadyStarted
		require.ErrorAs(t, err, &alreadyStartedErr)
	})

	t.Run("Stamp mismatch is reported as obsolete", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, withoutSession(func(mutableState *historyi.MockMutableState) {
			executionInfo := &persistencespb.WorkflowExecutionInfo{WorkflowTaskStamp: 1}
			mutableState.EXPECT().GetExecutionInfo().Return(executionInfo).Times(1)
		}))()

		require.Nil(t, resp)
		var obsoleteErr *serviceerrors.ObsoleteMatchingTask
		require.ErrorAs(t, err, &obsoleteErr)
	})

	t.Run("Workflow completed is reported as completed", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, withoutSession(func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().IsWorkflowExecutionRunning().Return(false).Times(1)
		}))()

		require.Nil(t, resp)
		require.Equal(t, consts.ErrWorkflowCompleted, err)
	})

	t.Run("Valid task is rejected as namespace not active", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, withoutSession(func(*historyi.MockMutableState) {}))()

		require.Nil(t, resp)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})

	t.Run("Retry of a start recorded by the same request is rejected as namespace not active", func(t *testing.T) {
		resp, err := invokeInCluster(t, cluster.TestAlternativeClusterName, withoutSession(func(mutableState *historyi.MockMutableState) {
			mutableState.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{
				ScheduledEventID: 42,
				StartedEventID:   43,
				RequestID:        "test-request",
			}).Times(1)
		}))()

		require.Nil(t, resp)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})
}

// withoutSession sets up an unbound workflow with no pending session activities, so the session checks pass.
func withoutSession(modify mutableStateModifier) mutableStateModifier {
	return func(ms *historyi.MockMutableState) {
		modify(ms)
		ms.EXPECT().HasExclusiveBinding().Return(false).AnyTimes()
		ms.EXPECT().SessionWorkerQueue().Return("").AnyTimes()
		ms.EXPECT().HasPendingSessionActivities().Return(false).AnyTimes()
	}
}

func invoke(t *testing.T, modifyMutableState mutableStateModifier, modifyRequest ...func(*historyservice.RecordWorkflowTaskStartedRequest)) func() (*historyservice.RecordWorkflowTaskStartedResponseWithRawHistory, error) {
	return invokeInCluster(t, cluster.TestCurrentClusterName, modifyMutableState, modifyRequest...)
}

func invokeInCluster(
	t *testing.T,
	currentClusterName string,
	modifyMutableState mutableStateModifier,
	modifyRequest ...func(*historyservice.RecordWorkflowTaskStartedRequest),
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

	for _, modify := range modifyRequest {
		modify(request)
	}

	mockNamespaceRegistry := namespace.NewMockRegistry(ctrl)
	mockNamespaceRegistry.EXPECT().GetNamespaceByID(testNamespaceID).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockClusterMetadata := cluster.NewMockMetadata(ctrl)
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(currentClusterName).AnyTimes()
	shardContext := historyi.NewMockShardContext(ctrl)
	shardContext.EXPECT().GetNamespaceRegistry().Return(mockNamespaceRegistry).AnyTimes()
	shardContext.EXPECT().GetClusterMetadata().Return(mockClusterMetadata).AnyTimes()
	shardContext.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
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

/*
TestRecordWorkflowTaskStartedSingleSessionRejection tests destination checks on duplicate starts:
1. Bind the workflow to exclusive worker queue S and mark its workflow task already started.
2. Retry the start without single-session options or with another stable identity.
3. Reject the request as obsolete.
*/
func TestRecordWorkflowTaskStartedSingleSessionRejection(t *testing.T) {
	for _, tc := range []struct {
		name, stableIdentity string
		singleSession        bool
	}{
		{name: "normal poll cannot start bound workflow"},
		{name: "different session cannot start bound workflow", singleSession: true, stableIdentity: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := invoke(t, func(ms *historyi.MockMutableState) {
				ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
					SessionState:    &persistencespb.SessionState{ExclusiveWorker: true},
					StickyTaskQueue: "S",
				}).AnyTimes()
				ms.EXPECT().HasExclusiveBinding().Return(true).AnyTimes()
				ms.EXPECT().SessionWorkerQueue().Return("S").AnyTimes()
				// Validate the destination even for a duplicate task-start request.
				ms.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{
					ScheduledEventID: 42, StartedEventID: 43, RequestID: "test-request",
				})
			}, func(req *historyservice.RecordWorkflowTaskStartedRequest) {
				if tc.singleSession {
					req.PollRequest.SessionOptions = &sessionpb.WorkerSessionOptions{
						Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tc.stableIdentity}},
					}
				}
			})()
			require.Nil(t, resp)
			var obsolete *serviceerrors.ObsoleteMatchingTask
			require.ErrorAs(t, err, &obsolete)
		})
	}
}

/*
TestRecordWorkflowTaskStartedBoundOffStickyQueue tests a start of a bound workflow's task from another queue:
 1. Bind the workflow to multi-session worker queue X.
 2. Start its workflow task from the normal queue.
 3. Reject the start as obsolete, keeping the binding: the bound worker takes the original task.
*/
func TestRecordWorkflowTaskStartedBoundOffStickyQueue(t *testing.T) {
	resp, err := invoke(t, func(ms *historyi.MockMutableState) {
		ms.EXPECT().HasExclusiveBinding().Return(false).AnyTimes()
		ms.EXPECT().SessionWorkerQueue().Return("X").AnyTimes()
		ms.EXPECT().CurrentTaskQueue().Return(&taskqueuepb.TaskQueue{Name: "X", Kind: enumspb.TASK_QUEUE_KIND_STICKY}).AnyTimes()
		ms.EXPECT().GetNextEventID().Return(int64(100)).AnyTimes()
		ms.EXPECT().GetWorkflowKey().Return(definition.WorkflowKey{}).AnyTimes()
	})()
	require.Nil(t, resp)
	var obsolete *serviceerrors.ObsoleteMatchingTask
	require.ErrorAs(t, err, &obsolete)
}

/*
TestRecordWorkflowTaskStartedRefusesWorkerWithoutSessions tests a start by a worker without sessions of a workflow
whose session activities wait for a binding:
 1. Leave the workflow unbound with a pending session activity.
 2. Start its workflow task from a worker without session options.
 3. Refuse with FailedPrecondition, so Matching keeps the task for a session worker.
*/
func TestRecordWorkflowTaskStartedRefusesWorkerWithoutSessions(t *testing.T) {
	resp, err := invoke(t, func(ms *historyi.MockMutableState) {
		ms.EXPECT().HasExclusiveBinding().Return(false).AnyTimes()
		ms.EXPECT().SessionWorkerQueue().Return("").AnyTimes()
		ms.EXPECT().HasPendingSessionActivities().Return(true).AnyTimes()
	})()
	require.Nil(t, resp)
	var failedPrecondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &failedPrecondition)
}

/*
TestRecordWorkflowTaskStartedOverrideAdmission tests which session workers can take a workflow with a versioning
override:
 1. Give the unbound workflow a pinned or auto-upgrade versioning override.
 2. Start its workflow task from a single-session or multi-session worker.
 3. Refuse with FailedPrecondition, so Matching keeps the task, when the worker is single-session and the override is
    not pinned. A multi-session worker takes the workflow with any override: the start fails later, on the stale
    mutable state this test sets up.
*/
func TestRecordWorkflowTaskStartedOverrideAdmission(t *testing.T) {
	pinned := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
		Pinned: &workflowpb.VersioningOverride_PinnedOverride{Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED},
	}}
	autoUpgrade := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true}}
	singleSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
		SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "S"},
	}}
	multiSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
		MultiSession: &sessionpb.MultiSessionOptions{},
	}}
	for _, tc := range []struct {
		name     string
		override *workflowpb.VersioningOverride
		options  *sessionpb.WorkerSessionOptions
		refused  bool
	}{
		{name: "auto-upgrade override on a single-session worker", override: autoUpgrade, options: singleSession, refused: true},
		{name: "pinned override on a multi-session worker", override: pinned, options: multiSession},
		{name: "auto-upgrade override on a multi-session worker", override: autoUpgrade, options: multiSession},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := invoke(t, func(ms *historyi.MockMutableState) {
				ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
					VersioningInfo: &workflowpb.WorkflowExecutionVersioningInfo{VersioningOverride: tc.override},
				}).AnyTimes()
				ms.EXPECT().HasExclusiveBinding().Return(false).AnyTimes()
				ms.EXPECT().SessionWorkerQueue().Return("").AnyTimes()
				ms.EXPECT().GetWorkflowTaskByID(gomock.Any()).Return(&historyi.WorkflowTaskInfo{ScheduledEventID: 42}).AnyTimes()
				// The task's scheduled event is past the next event ID, so the start stops at the stale state check.
				ms.EXPECT().GetNextEventID().Return(int64(1)).AnyTimes()
			}, func(req *historyservice.RecordWorkflowTaskStartedRequest) {
				req.PollRequest.SessionOptions = tc.options
			})()
			require.Nil(t, resp)
			if tc.refused {
				var failedPrecondition *serviceerror.FailedPrecondition
				require.ErrorAs(t, err, &failedPrecondition)
				return
			}
			require.ErrorIs(t, err, consts.ErrStaleState)
		})
	}
}
