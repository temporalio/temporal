package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/limiter"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	persistenceclient "go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testhooks"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	contextSuite struct {
		suite.Suite
		*require.Assertions

		mockShard *shard.ContextTest

		workflowContext *ContextImpl
	}
)

func TestContextSuite(t *testing.T) {
	suite.Run(t, new(contextSuite))
}

func (s *contextSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	configs := tests.NewDynamicConfig()

	controller := gomock.NewController(s.T())
	s.mockShard = shard.NewTestContext(
		controller,
		&persistencespb.ShardInfo{ShardId: 1},
		configs,
	)
	mockEngine := historyi.NewMockEngine(controller)
	mockEngine.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	mockEngine.EXPECT().NotifyNewHistoryEvent(gomock.Any()).AnyTimes()
	s.mockShard.SetEngineForTesting(mockEngine)
	s.NoError(RegisterStateMachine(s.mockShard.StateMachineRegistry()))
	mockClusterMetadata := s.mockShard.Resource.ClusterMetadata
	mockNamespaceCache := s.mockShard.Resource.NamespaceCache
	mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false).AnyTimes()
	mockClusterMetadata.EXPECT().GetClusterID().Return(cluster.TestCurrentClusterInitialFailoverVersion).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestSingleDCClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.LocalNamespaceEntry, nil).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespace(tests.Namespace).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	s.workflowContext = NewContext(
		configs,
		tests.WorkflowKey,
		chasm.WorkflowArchetypeID,
		log.NewNoopLogger(),
		log.NewNoopLogger(),
		metrics.NoopMetricsHandler,
		limiter.NewKeyedBytesLimiter(),
		testhooks.TestHooks{},
	)
}

// TestCreateWorkflowExecutionRetriedWrite verifies that a create that persistence retried returns the error of the last
// attempt, whose type callers and the RPC boundary use, and that it notifies the queues only after a success.
func (s *contextSuite) TestCreateWorkflowExecutionRetriedWrite() {
	inDoubtErr := serviceerror.NewUnavailable("connection lost during commit")
	outcomes := []struct {
		name     string
		attempts []error
		// reacquired is whether the shard must learn that the write may have committed.
		reacquired bool
	}{
		{"InDoubtThenRateLimited", []error{inDoubtErr, persistence.ErrPersistenceSystemLimitExceeded}, true},
		{"InDoubtThenSizeLimitExceeded", []error{inDoubtErr, &persistence.TransactionSizeLimitError{Msg: "transaction too large"}}, true},
		{"InDoubtEveryTime", []error{inDoubtErr, inDoubtErr}, true},
		{"InDoubtThenCurrentConditionFailed", []error{inDoubtErr, &persistence.CurrentWorkflowConditionFailedError{Msg: "condition failed"}}, true},
		{"InDoubtThenWorkflowConditionFailed", []error{inDoubtErr, &persistence.WorkflowConditionFailedError{Msg: "condition failed"}}, true},
		{"CurrentConditionFailed", []error{&persistence.CurrentWorkflowConditionFailedError{Msg: "condition failed"}}, false},
		{"RateLimited", []error{persistence.ErrPersistenceSystemLimitExceeded}, false},
		{"InDoubtThenSuccess", []error{inDoubtErr, nil}, false},
	}
	modes := []struct {
		name                 string
		mode                 persistence.CreateWorkflowMode
		prevRunID            string
		prevLastWriteVersion int64
	}{
		{"BrandNew", persistence.CreateWorkflowModeBrandNew, "", 0},
		{"UpdateCurrent", persistence.CreateWorkflowModeUpdateCurrent, "previous-run-id", 1},
		{"BypassCurrent", persistence.CreateWorkflowModeBypassCurrent, "", 0},
	}
	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	for _, mode := range modes {
		for _, outcome := range outcomes {
			s.Run(mode.name+"/"+outcome.name, func() {
				controller := gomock.NewController(s.T())
				executionManager := persistence.NewMockExecutionManager(controller)
				var calls []any
				for _, err := range outcome.attempts {
					calls = append(calls, executionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, request *persistence.CreateWorkflowExecutionRequest) (*persistence.CreateWorkflowExecutionResponse, error) {
							s.Require().Equal(mode.mode, request.Mode)
							s.Require().Equal(mode.prevRunID, request.PreviousRunID)
							return tests.CreateWorkflowExecutionResponse, err
						}))
				}
				gomock.InOrder(calls...)

				newTasks := map[tasks.Category][]tasks.Task{
					tasks.CategoryTransfer: {tasks.NewFakeTask(tests.WorkflowKey, tasks.CategoryTransfer, time.Time{})},
				}
				engine := historyi.NewMockEngine(controller)
				engine.EXPECT().Stop().AnyTimes()
				if outcome.attempts[len(outcome.attempts)-1] == nil {
					engine.EXPECT().NotifyNewTasks(newTasks)
				}
				shardContext := shard.NewStubContext(
					controller,
					shard.ContextConfigOverrides{
						ShardInfo:       &persistencespb.ShardInfo{ShardId: 1, RangeId: 1},
						Config:          tests.NewDynamicConfig(),
						Registry:        s.mockShard.Resource.NamespaceCache,
						ClusterMetadata: s.mockShard.Resource.ClusterMetadata,
						ExecutionManager: persistence.NewExecutionPersistenceRetryableClient(
							executionManager,
							backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(2),
							persistenceclient.IsPersistenceTransientError,
						),
					},
					engine,
				)
				defer shardContext.StopForTest()
				shardContext.SetEngineForTesting(engine)
				reacquired := make(chan struct{}, 1)
				if outcome.reacquired {
					// The shard notifies every queue after it re-acquires.
					engine.EXPECT().NotifyNewTasks(gomock.Not(gomock.Eq(newTasks))).AnyTimes()
					shardContext.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
						func(context.Context, *persistence.UpdateShardRequest) error {
							reacquired <- struct{}{}
							return nil
						})
				}

				mutableState := historyi.NewMockMutableState(controller)
				mutableState.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
				mutableState.EXPECT().IsWorkflow().Return(true).AnyTimes()
				mutableState.EXPECT().GetNamespaceEntry().Return(tests.LocalNamespaceEntry).AnyTimes()
				mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()

				err := s.workflowContext.CreateWorkflowExecution(
					context.Background(),
					shardContext,
					mode.mode,
					mode.prevRunID,
					mode.prevLastWriteVersion,
					mutableState,
					&persistence.WorkflowSnapshot{
						ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
							NamespaceId: tests.NamespaceID.String(),
							WorkflowId:  tests.WorkflowID,
						},
						ExecutionState: &persistencespb.WorkflowExecutionState{RunId: tests.RunID},
						Tasks:          newTasks,
					},
					nil,
					historyi.TransactionPolicyPassive,
				)
				if outcome.reacquired {
					await.RequireTrue(s.T(), func() bool { return len(reacquired) == 1 },
						await.Timeout(2*time.Second), await.Messagef("the shard was not re-acquired"))
				}
				// The caller must get the same error value, because callers use type switches on it.
				s.Require().Equal(outcome.attempts[len(outcome.attempts)-1], err)
			})
		}
	}
}

func (s *contextSuite) TestMergeReplicationTasks_NoNewRun() {
	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		nil, // no new run
	)
	s.NoError(err)
	s.Empty(currentWorkflowMutation.Tasks)
}

func (s *contextSuite) TestMergeReplicationTasks_LocalNamespace() {
	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		// no replication tasks
	}
	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Empty(currentWorkflowMutation.Tasks) // verify no change to tasks
	s.Empty(newWorkflowSnapshot.Tasks)     // verify no change to tasks
}

func (s *contextSuite) TestMergeReplicationTasks_SingleReplicationTask() {
	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey:         tests.WorkflowKey,
					VisibilityTimestamp: time.Now(),
					FirstEventID:        5,
					NextEventID:         10,
					Version:             tests.Version,
				},
				&tasks.HistoryReplicationTask{
					WorkflowKey:         tests.WorkflowKey,
					VisibilityTimestamp: time.Now(),
					FirstEventID:        10,
					NextEventID:         20,
					Version:             tests.Version,
				},
			},
		},
	}

	newRunID := uuid.NewString()
	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey: definition.NewWorkflowKey(
						string(tests.NamespaceID),
						tests.WorkflowID,
						newRunID,
					),
					VisibilityTimestamp: time.Now(),
					FirstEventID:        1,
					NextEventID:         3,
					Version:             tests.Version,
				},
			},
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Len(currentWorkflowMutation.Tasks[tasks.CategoryReplication], 2)
	s.Empty(newWorkflowSnapshot.Tasks[tasks.CategoryReplication]) // verify no change to tasks

	mergedReplicationTasks := currentWorkflowMutation.Tasks[tasks.CategoryReplication]
	s.Empty(mergedReplicationTasks[0].(*tasks.HistoryReplicationTask).NewRunID)
	s.Equal(newRunID, mergedReplicationTasks[1].(*tasks.HistoryReplicationTask).NewRunID)
}

func (s *contextSuite) TestMergeReplicationTasks_SyncVersionedTransitionTask_ShouldMergeTaskAndEquivalent() {
	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.SyncVersionedTransitionTask{
					WorkflowKey:  tests.WorkflowKey,
					FirstEventID: 5,
					NextEventID:  10,
					VersionedTransition: &persistencespb.VersionedTransition{
						NamespaceFailoverVersion: 1,
						TransitionCount:          1,
					},
					TaskEquivalents: []tasks.Task{
						&tasks.HistoryReplicationTask{
							WorkflowKey:         tests.WorkflowKey,
							VisibilityTimestamp: time.Now(),
							FirstEventID:        5,
							NextEventID:         10,
							Version:             tests.Version,
						},
					},
				},
			},
		},
	}

	newRunID := uuid.NewString()
	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey: definition.NewWorkflowKey(
						string(tests.NamespaceID),
						tests.WorkflowID,
						newRunID,
					),
					VisibilityTimestamp: time.Now(),
					FirstEventID:        1,
					NextEventID:         3,
					Version:             tests.Version,
				},
			},
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Len(currentWorkflowMutation.Tasks[tasks.CategoryReplication], 1)
	s.Empty(newWorkflowSnapshot.Tasks[tasks.CategoryReplication]) // verify no change to tasks

	mergedReplicationTasks := currentWorkflowMutation.Tasks[tasks.CategoryReplication]
	s.Equal(newRunID, mergedReplicationTasks[0].(*tasks.SyncVersionedTransitionTask).NewRunID)
	s.Equal(newRunID, mergedReplicationTasks[0].(*tasks.SyncVersionedTransitionTask).TaskEquivalents[0].(*tasks.HistoryReplicationTask).NewRunID)

}

func (s *contextSuite) TestMergeReplicationTasks_MultipleReplicationTasks() {
	// The case can happen when importing a workflow:
	// current workflow will be terminated and imported workflow can contain multiple replication tasks
	// This case is not supported right now
	// NOTE: ^ should be the case and both current and new runs should have replication tasks. However, the
	// actual implementation in WorkflowImporter will close the transaction of the new run with Passive
	// policy resulting in 0 replication tasks.
	// However the implementation of mergeUpdateWithNewReplicationTasks should still handle this case and not error out.

	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey:         tests.WorkflowKey,
					VisibilityTimestamp: time.Now(),
					FirstEventID:        9,
					NextEventID:         10,
					Version:             tests.Version,
				},
			},
		},
	}

	newRunID := uuid.NewString()
	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey: definition.NewWorkflowKey(
						string(tests.NamespaceID),
						tests.WorkflowID,
						newRunID,
					),
					VisibilityTimestamp: time.Now(),
					FirstEventID:        1,
					NextEventID:         3,
					Version:             tests.Version,
				},
				&tasks.HistoryReplicationTask{
					WorkflowKey: definition.NewWorkflowKey(
						string(tests.NamespaceID),
						tests.WorkflowID,
						newRunID,
					),
					VisibilityTimestamp: time.Now(),
					FirstEventID:        3,
					NextEventID:         6,
					Version:             tests.Version,
				},
				&tasks.HistoryReplicationTask{
					WorkflowKey: definition.NewWorkflowKey(
						string(tests.NamespaceID),
						tests.WorkflowID,
						newRunID,
					),
					VisibilityTimestamp: time.Now(),
					FirstEventID:        6,
					NextEventID:         10,
					Version:             tests.Version,
				},
			},
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Len(currentWorkflowMutation.Tasks[tasks.CategoryReplication], 1) // verify no change to tasks
	s.Len(newWorkflowSnapshot.Tasks[tasks.CategoryReplication], 3)     // verify no change to tasks
}

func (s *contextSuite) TestMergeReplicationTasks_CurrentRunRunning() {
	// The case can happen when suppressing a current running workflow to be zombie
	// and creating a new workflow at the same time

	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
		},
		Tasks: map[tasks.Category][]tasks.Task{},
	}

	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Empty(currentWorkflowMutation.Tasks) // verify no change to tasks
	s.Empty(newWorkflowSnapshot.Tasks)     // verify no change to tasks
}

func (s *contextSuite) TestMergeReplicationTasks_OnlyCurrentRunHasReplicationTasks() {
	// The case can happen when importing a workflow (via replication task)
	// current workflow may be terminated and the imported workflow since it's received via replication task
	// will not generate replication tasks again.

	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey:         tests.WorkflowKey,
					VisibilityTimestamp: time.Now(),
					FirstEventID:        5,
					NextEventID:         6,
					Version:             tests.Version,
				},
			},
		},
	}

	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Len(currentWorkflowMutation.Tasks[tasks.CategoryReplication], 1) // verify no change to tasks
	s.Empty(newWorkflowSnapshot.Tasks)                                 // verify no change to tasks
}

func (s *contextSuite) TestMergeReplicationTasks_OnlyNewRunHasReplicationTasks() {
	// TODO: check if this case can happen or not.

	currentWorkflowMutation := &persistence.WorkflowMutation{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		Tasks: map[tasks.Category][]tasks.Task{},
	}

	newWorkflowSnapshot := &persistence.WorkflowSnapshot{
		ExecutionState: &persistencespb.WorkflowExecutionState{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		},
		Tasks: map[tasks.Category][]tasks.Task{
			tasks.CategoryReplication: {
				&tasks.HistoryReplicationTask{
					WorkflowKey:         tests.WorkflowKey,
					VisibilityTimestamp: time.Now(),
					FirstEventID:        5,
					NextEventID:         6,
					Version:             tests.Version,
				},
			},
		},
	}

	err := s.workflowContext.mergeUpdateWithNewReplicationTasks(
		currentWorkflowMutation,
		newWorkflowSnapshot,
	)
	s.NoError(err)
	s.Empty(currentWorkflowMutation.Tasks)                         // verify no change to tasks
	s.Len(newWorkflowSnapshot.Tasks[tasks.CategoryReplication], 1) // verify no change to tasks
}

func (s *contextSuite) TestRefreshTask() {
	now := time.Now()

	baseMutableState := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId:        tests.NamespaceID.String(),
			WorkflowId:         tests.WorkflowID,
			WorkflowRunTimeout: timestamp.DurationFromSeconds(200),
			ExecutionTime:      timestamppb.New(now),
			VersionHistories: &historyspb.VersionHistories{
				Histories: []*historyspb.VersionHistory{
					{
						BranchToken: []byte("token#1"),
						Items: []*historyspb.VersionHistoryItem{
							{EventId: 1, Version: common.EmptyVersion},
						},
					},
				},
			},
			TransitionHistory: []*persistencespb.VersionedTransition{
				{
					NamespaceFailoverVersion: common.EmptyVersion,
					TransitionCount:          1,
				},
			},
			ExecutionStats: &persistencespb.ExecutionStats{
				HistorySize: 128,
			},
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId:     tests.RunID,
			State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime: timestamppb.New(now),
		},
		NextEventId: 2,
	}

	testCases := []struct {
		name                  string
		persistedMutableState func() *persistencespb.WorkflowMutableState
		setupMock             func(mockShard *shard.ContextTest)
	}{
		{
			name: "open workflow",
			persistedMutableState: func() *persistencespb.WorkflowMutableState {
				return common.CloneProto(baseMutableState)
			},
			setupMock: func(mockShard *shard.ContextTest) {
				mockShard.MockEventsCache.EXPECT().GetEvent(
					gomock.Any(),
					mockShard.GetShardID(),
					gomock.Any(),
					common.FirstEventID,
					gomock.Any(),
				).Return(&historypb.HistoryEvent{
					EventId:    1,
					EventTime:  timestamppb.New(now),
					EventType:  enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					Version:    common.EmptyVersion,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{},
				}, nil).Times(2)
				mockShard.Resource.ExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
						s.Equal(persistence.UpdateWorkflowModeUpdateCurrent, request.Mode)
						s.NotEmpty(request.UpdateWorkflowMutation.Tasks)
						s.Empty(request.UpdateWorkflowEvents)
						return tests.UpdateWorkflowExecutionResponse, nil
					}).Times(1)
			},
		},
		{
			name: "completed workflow",
			persistedMutableState: func() *persistencespb.WorkflowMutableState {
				base := common.CloneProto(baseMutableState)
				base.ExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
				base.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
				base.NextEventId = 3
				base.ExecutionInfo.VersionHistories.Histories[0].Items[0].EventId = 2
				base.ExecutionInfo.TransitionHistory[0].TransitionCount = 2
				base.ExecutionInfo.CloseTime = timestamppb.New(now.Add(time.Second))
				return base
			},
			setupMock: func(mockShard *shard.ContextTest) {
				mockShard.Resource.ExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
						s.NotEmpty(request.UpdateWorkflowMutation.Tasks)
						s.Equal(persistence.UpdateWorkflowModeIgnoreCurrent, request.Mode)
						return tests.UpdateWorkflowExecutionResponse, nil
					}).Times(1)
			},
		},
		{
			name: "zombie workflow",
			persistedMutableState: func() *persistencespb.WorkflowMutableState {
				base := common.CloneProto(baseMutableState)
				base.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
				return base
			},
			setupMock: func(mockShard *shard.ContextTest) {
				mockShard.MockEventsCache.EXPECT().GetEvent(
					gomock.Any(),
					mockShard.GetShardID(),
					gomock.Any(),
					common.FirstEventID,
					gomock.Any(),
				).Return(&historypb.HistoryEvent{
					EventId:    1,
					EventTime:  timestamppb.New(now),
					EventType:  enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					Version:    common.EmptyVersion,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{},
				}, nil).Times(2)
				mockShard.Resource.ExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
						s.NotEmpty(request.UpdateWorkflowMutation.Tasks)
						s.Equal(persistence.UpdateWorkflowModeBypassCurrent, request.Mode)
						return tests.UpdateWorkflowExecutionResponse, nil
					}).Times(1)
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			var err error
			s.workflowContext.MutableState, err = NewMutableStateFromDB(
				s.mockShard,
				s.mockShard.MockEventsCache,
				s.mockShard.GetLogger(),
				tests.LocalNamespaceEntry,
				tc.persistedMutableState(),
				1,
			)
			s.NoError(err)

			tc.setupMock(s.mockShard)

			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			s.workflowContext.metricsHandler = handler

			err = s.workflowContext.RefreshTasks(context.Background(), s.mockShard)
			s.NoError(err)

			// A refresh writes no events, so even a closed run must not record completion stats again.
			snapshot := capture.Snapshot()
			for _, metricName := range []string{metrics.HistorySize.Name(), metrics.HistoryCount.Name()} {
				recordings := snapshot[metricName]
				s.Len(recordings, 1, metricName)
				s.Equal(metrics.ExecutionStatsScope, recordings[0].Tags[metrics.OperationTagName], metricName)
			}
		})
	}
}
func intermediatePage(pageNumber int32, markerName string) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{
		IntermediatePage: true,
		PageNumber:       pageNumber,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER,
			Attributes: &commandpb.Command_RecordMarkerCommandAttributes{
				RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{MarkerName: markerName},
			},
		}},
	}
}

func finalPage(pageNumber int32, commands []*commandpb.Command) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{
		PageNumber: pageNumber,
		Commands:   commands,
	}
}

func (s *contextSuite) setTaskCompletionBufferSizeLimit(limit int) {
	s.workflowContext.config.WorkflowTaskCompletionBufferSizeLimit = func(string) int { return limit }
	mockMutableState := historyi.NewMockMutableState(gomock.NewController(s.T()))
	mockMutableState.EXPECT().GetNamespaceEntry().Return(tests.LocalNamespaceEntry).AnyTimes()
	mockMutableState.EXPECT().GetStartedWorkflowTask().Return(&historyi.WorkflowTaskInfo{}).AnyTimes()
	mockMutableState.EXPECT().GetQueryRegistry().Return(NewQueryRegistry()).AnyTimes()
	mockMutableState.EXPECT().RemoveSpeculativeWorkflowTaskTimeoutTask().AnyTimes()
	s.workflowContext.MutableState = mockMutableState
}

// TestTaskCompletionBuffer_AttemptIsolation verifies that a buffer left behind by a
// different (schedID, attempt) is treated as stale: a page for a new attempt drops
// the old buffer, and a final page for the old attempt no longer sees its pages.
func (s *contextSuite) TestTaskCompletionBuffer_AttemptIsolation() {
	const schedID = int64(10)
	s.setTaskCompletionBufferSizeLimit(0)

	// Attempt 1 buffers page 0.
	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(0, "attempt1")))

	// A page for attempt 2 arrives on the same context (timeout -> retry path, which
	// does not Clear()). It must drop attempt 1's buffer and start fresh.
	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 2, intermediatePage(0, "attempt2")))

	// Attempt 1's final page can no longer find its buffer.
	_, _, err := s.workflowContext.GetMergedTaskCompletionPages(schedID, 1, finalPage(1, nil))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
}

// TestTaskCompletionBuffer_GapDetection verifies that a missing intermediate page in
// the expected range surfaces buffer-lost rather than silently dropping commands.
func (s *contextSuite) TestTaskCompletionBuffer_GapDetection() {
	const schedID = int64(11)
	s.setTaskCompletionBufferSizeLimit(0)

	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(0, "p0")))
	// Page 1 never buffered; final page claims pages 0 and 1 preceded it.
	_, _, err := s.workflowContext.GetMergedTaskCompletionPages(schedID, 1, finalPage(2, nil))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
}

// TestTaskCompletionBuffer_Idempotency verifies that a resent page does not overwrite
// the first write and the merge still yields the original commands in order.
func (s *contextSuite) TestTaskCompletionBuffer_Idempotency() {
	const schedID = int64(12)
	s.setTaskCompletionBufferSizeLimit(0)

	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(0, "first")))
	// Resend page 0 with different content; first write must win.
	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(0, "second")))

	merged, _, err := s.workflowContext.GetMergedTaskCompletionPages(schedID, 1, finalPage(1, intermediatePage(1, "final").Commands))
	s.NoError(err)
	s.Len(merged, 1)
	s.Equal("first", merged[0].GetRecordMarkerCommandAttributes().GetMarkerName())
}

func (s *contextSuite) TestTaskCompletionBuffer_PageCountLimit() {
	const schedID = int64(13)
	s.setTaskCompletionBufferSizeLimit(0)

	err := s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(maxWorkflowTaskCompletionPages, "too-many"))
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)

	s.NoError(s.workflowContext.AppendTaskCompletionPage(schedID, 1, intermediatePage(0, "p0")))
	_, _, err = s.workflowContext.GetMergedTaskCompletionPages(schedID, 1, finalPage(maxWorkflowTaskCompletionPages, nil))
	s.ErrorAs(err, &invalidArgument)
}

// TestTaskCompletionBuffer_PerWorkflowCapTerminates verifies that a page pushing the
// cumulative buffer past the per-workflow limit returns the terminate sentinel and
// releases the process budget.
func (s *contextSuite) TestTaskCompletionBuffer_PerWorkflowCapTerminates() {
	s.setTaskCompletionBufferSizeLimit(1)
	s.workflowContext.paginationLimiter = limiter.NewKeyedBytesLimiter()

	// 1-byte per-workflow limit: any non-empty page exceeds it.
	err := s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "big"))
	s.ErrorIs(err, ErrTaskCompletionBufferSizeExceeded)
	s.Nil(s.workflowContext.taskCompletionBuffer)
	s.Equal(int64(0), s.workflowContext.paginationLimiter.Used())
}

// TestTaskCompletionBuffer_ProcessLimitRejects verifies that a page which would push the
// process total over the limit is rejected with buffer-lost without storing anything.
func (s *contextSuite) TestTaskCompletionBuffer_ProcessLimitRejects() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget

	s.setTaskCompletionBufferSizeLimit(0)

	processLimit := int64(s.workflowContext.config.WorkflowTaskCompletionBufferTotalSizeLimit())
	ok, _ := budget.TryReserve("filler", processLimit, 0, 0)
	s.True(ok)

	err := s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0"))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
	s.Nil(s.workflowContext.taskCompletionBuffer)
}

// TestTaskCompletionBuffer_NamespaceRatioRejects verifies that a page which would
// push a namespace over its share (ratio * process limit) is rejected with
// buffer-lost even though the process itself has plenty of room.
func (s *contextSuite) TestTaskCompletionBuffer_NamespaceRatioRejects() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget

	s.setTaskCompletionBufferSizeLimit(0)
	// Process budget is effectively unbounded; the namespace share is ~1 byte, so any
	// real page trips the per-namespace cap and not the process cap.
	s.workflowContext.config.WorkflowTaskCompletionBufferTotalSizeLimit = func() int { return 1 << 30 }
	s.workflowContext.config.WorkflowTaskCompletionBufferNamespaceRatio = func(string) float64 { return 1e-9 }

	err := s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0"))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
	s.Nil(s.workflowContext.taskCompletionBuffer)
	s.Equal(int64(0), budget.Used())
}

// TestTaskCompletionBuffer_ProcessLimitDropsPartialBuffer verifies that a process limit
// rejection of a later page drops the whole partial buffer and releases its
// already-reserved bytes
func (s *contextSuite) TestTaskCompletionBuffer_ProcessLimitDropsPartialBuffer() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget

	s.setTaskCompletionBufferSizeLimit(0)
	processLimit := int64(s.workflowContext.config.WorkflowTaskCompletionBufferTotalSizeLimit())

	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
	page0Size := s.workflowContext.taskCompletionBuffer.totalSize
	s.Positive(page0Size)

	ok, _ := budget.TryReserve("filler", processLimit-page0Size, 0, 0)
	s.True(ok)

	err := s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(1, "p1"))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
	s.Nil(s.workflowContext.taskCompletionBuffer)
	s.Equal(processLimit-page0Size, budget.Used())
}

// TestTaskCompletionBuffer_BudgetReleasedOnMergeAndClear verifies that a successful merge
// keeps the buffer reservation until the returned release func is called, and that
// Clear() releases a buffer that was not merged
func (s *contextSuite) TestTaskCompletionBuffer_BudgetReleasedOnMergeAndClear() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget

	// Disable the per-workflow cap so it never interferes with the process-counter assertions.
	s.setTaskCompletionBufferSizeLimit(0)

	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(1, "p1")))
	reserved := budget.Used()
	s.Positive(reserved)

	_, release, err := s.workflowContext.GetMergedTaskCompletionPages(10, 1, finalPage(2, nil))
	s.NoError(err)
	s.Nil(s.workflowContext.taskCompletionBuffer)

	// The reservation outlives the buffer until the transaction is persisted.
	s.workflowContext.reconcileTaskCompletionBuffer()
	s.workflowContext.Clear()
	s.Equal(reserved, budget.Used())

	release()
	s.Equal(int64(0), budget.Used())

	// And after Clear() of a fresh buffer.
	s.setTaskCompletionBufferSizeLimit(0)
	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
	s.Positive(budget.Used())
	s.workflowContext.Clear()
	s.Equal(int64(0), budget.Used())
}

// TestTaskCompletionBuffer_BudgetReleasedOnFailedMerge verifies that a merge that fails
// with BufferLost releases the buffer reservation right away
func (s *contextSuite) TestTaskCompletionBuffer_BudgetReleasedOnFailedMerge() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget
	s.setTaskCompletionBufferSizeLimit(0)

	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
	s.Positive(budget.Used())

	// Page 1 was never buffered.
	_, release, err := s.workflowContext.GetMergedTaskCompletionPages(10, 1, finalPage(2, nil))
	var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
	s.ErrorAs(err, &bufferLost)
	s.Nil(release)
	s.Nil(s.workflowContext.taskCompletionBuffer)
	s.Equal(int64(0), budget.Used())
}

// TestTaskCompletionBuffer_NewPaginationLimit verifies that a new pagination request only
// gets WorkflowTaskCompletionBufferNewPaginationRatio of the process
// limit and the namespace share, while in-flight paginations can use
// the full limits.
func (s *contextSuite) TestTaskCompletionBuffer_NewPaginationLimit() {
	const processLimit = 1000
	const newPaginationRatio = 0.5
	testCases := []struct {
		name           string
		namespaceRatio float64
		namespace      string
		namespaceBytes int64
	}{
		{
			name:           "process limit",
			namespaceRatio: 1,
			namespace:      "other-namespace",
			namespaceBytes: 600,
		},
		{
			name:           "namespace share",
			namespaceRatio: 0.5,
			namespace:      tests.Namespace.String(),
			namespaceBytes: 300,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			budget := limiter.NewKeyedBytesLimiter()
			s.workflowContext.paginationLimiter = budget
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.workflowContext.metricsHandler = metricsHandler
			s.setTaskCompletionBufferSizeLimit(0)
			s.workflowContext.config.WorkflowTaskCompletionBufferTotalSizeLimit = func() int { return processLimit }
			s.workflowContext.config.WorkflowTaskCompletionBufferNamespaceRatio = func(string) float64 { return tc.namespaceRatio }
			s.workflowContext.config.WorkflowTaskCompletionBufferNewPaginationRatio = func(string) float64 { return newPaginationRatio }

			s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
			ok, _ := budget.TryReserve(tc.namespace, tc.namespaceBytes, 0, 0)
			s.True(ok)

			// In-flight pagination is admitted above the new pagination threshold.
			s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(1, "p1")))

			// A page for a different workflow task clears the stale buffer and starts a new pagination.
			err := s.workflowContext.AppendTaskCompletionPage(11, 1, intermediatePage(0, "p0"))
			_, isBufferLost := errors.AsType[*serviceerror.WorkflowTaskCompletionBufferLost](err)
			s.True(isBufferLost)
			recordings := capture.Snapshot()[metrics.WorkflowTaskCompletionBufferLost.Name()]
			s.Len(recordings, 1)
			s.Equal(map[string]string{"reason": string(metrics.BufferLostReasonNewPaginationLimit)}, recordings[0].Tags)
		})
	}
}

// TestTaskCompletionBuffer_MemoryLimitReason verifies that a page of an in-flight
// pagination rejected by the full process limit is recorded with the memory_limit reason.
func (s *contextSuite) TestTaskCompletionBuffer_MemoryLimitReason() {
	budget := limiter.NewKeyedBytesLimiter()
	s.workflowContext.paginationLimiter = budget
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.workflowContext.metricsHandler = metricsHandler
	s.setTaskCompletionBufferSizeLimit(0)
	processLimit := int64(s.workflowContext.config.WorkflowTaskCompletionBufferTotalSizeLimit())

	s.NoError(s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(0, "p0")))
	ok, _ := budget.TryReserve("filler", processLimit-s.workflowContext.taskCompletionBuffer.totalSize, 0, 0)
	s.True(ok)

	err := s.workflowContext.AppendTaskCompletionPage(10, 1, intermediatePage(1, "p1"))
	_, isBufferLost := errors.AsType[*serviceerror.WorkflowTaskCompletionBufferLost](err)
	s.True(isBufferLost)
	recordings := capture.Snapshot()[metrics.WorkflowTaskCompletionBufferLost.Name()]
	s.Len(recordings, 1)
	s.Equal(string(metrics.BufferLostReasonMemoryLimit), recordings[0].Tags["reason"])
}

// newContextWithSpeculativeMutableState returns the suite's context holding a cached mutable state with a
// pending speculative CHASM transition applied at speculativeVersion.
func (s *contextSuite) newContextWithSpeculativeMutableState(speculativeVersion int64) *historyi.MockMutableState {
	controller := gomock.NewController(s.T())
	mockChasmTree := historyi.NewMockChasmTree(controller)
	mockChasmTree.EXPECT().SpeculativeTransitionFailoverVersion().Return(speculativeVersion, true)
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
	mockMutableState := historyi.NewMockMutableState(controller)
	mockMutableState.EXPECT().ChasmTree().Return(mockChasmTree).AnyTimes()
	s.workflowContext.MutableState = mockMutableState
	return mockMutableState
}

func (s *contextSuite) TestLoadMutableState_SpeculativeChasmTransitionSameFailoverVersion() {
	failoverVersion := tests.LocalNamespaceEntry.FailoverVersion(tests.WorkflowID)
	mockMutableState := s.newContextWithSpeculativeMutableState(failoverVersion)
	mockMutableState.EXPECT().StartTransaction(tests.LocalNamespaceEntry).Return(false, nil)

	ms, err := s.workflowContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.Same(mockMutableState, ms)
}

func (s *contextSuite) TestLoadMutableState_SpeculativeChasmTransitionFailoverVersionChanged() {
	failoverVersion := tests.LocalNamespaceEntry.FailoverVersion(tests.WorkflowID)
	mockMutableState := s.newContextWithSpeculativeMutableState(failoverVersion + 1)
	mockMutableState.EXPECT().GetQueryRegistry().Return(NewQueryRegistry())
	mockMutableState.EXPECT().RemoveSpeculativeWorkflowTaskTimeoutTask()
	readErr := serviceerror.NewUnavailable("read failed")
	s.mockShard.Resource.ExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), &persistence.GetWorkflowExecutionRequest{
		ShardID:     s.mockShard.GetShardID(),
		NamespaceID: tests.WorkflowKey.NamespaceID,
		WorkflowID:  tests.WorkflowKey.WorkflowID,
		RunID:       tests.WorkflowKey.RunID,
		ArchetypeID: chasm.WorkflowArchetypeID,
	}).Return(nil, readErr)

	_, err := s.workflowContext.LoadMutableState(context.Background(), s.mockShard)
	s.ErrorIs(err, readErr)
	s.Nil(s.workflowContext.MutableState)
}
