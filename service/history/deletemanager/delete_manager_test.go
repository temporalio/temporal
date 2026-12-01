package deletemanager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	deleteManagerWorkflowSuite struct {
		suite.Suite
		*require.Assertions

		controller            *gomock.Controller
		mockCache             *wcache.MockCache
		mockShardContext      *historyi.MockShardContext
		mockClock             *clock.EventTimeSource
		mockNamespaceRegistry *namespace.MockRegistry
		mockMetadata          *cluster.MockMetadata
		mockVisibilityManager *manager.MockVisibilityManager

		deleteManager DeleteManager
	}
)

func TestDeleteManagerSuite(t *testing.T) {
	s := &deleteManagerWorkflowSuite{}
	suite.Run(t, s)
}

func (s *deleteManagerWorkflowSuite) SetupSuite() {

}

func (s *deleteManagerWorkflowSuite) TearDownSuite() {

}

func (s *deleteManagerWorkflowSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockCache = wcache.NewMockCache(s.controller)
	s.mockClock = clock.NewEventTimeSource()
	s.mockNamespaceRegistry = namespace.NewMockRegistry(s.controller)
	s.mockMetadata = cluster.NewMockMetadata(s.controller)
	s.mockVisibilityManager = manager.NewMockVisibilityManager(s.controller)
	s.mockVisibilityManager.EXPECT().GetIndexName().Return("").AnyTimes()

	config := tests.NewDynamicConfig()
	s.mockShardContext = historyi.NewMockShardContext(s.controller)
	s.mockShardContext.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()
	s.mockShardContext.EXPECT().GetNamespaceRegistry().Return(s.mockNamespaceRegistry).AnyTimes()
	s.mockShardContext.EXPECT().GetClusterMetadata().Return(s.mockMetadata).AnyTimes()

	s.deleteManager = NewDeleteManager(
		s.mockShardContext,
		s.mockCache,
		config,
		s.mockClock,
		s.mockVisibilityManager,
	)
}

func (s *deleteManagerWorkflowSuite) TestDeleteDeletedWorkflowExecution() {
	we := commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetCurrentBranchToken().Return([]byte{22, 8, 78}, nil)
	closeExecutionVisibilityTaskID := int64(39)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		CloseVisibilityTaskId: closeExecutionVisibilityTaskID,
	})
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{})
	mockMutableState.EXPECT().GetWorkflowCloseTime(gomock.Any()).Return(time.Unix(0, 0).UTC(), nil)
	mockMutableState.EXPECT().GetLastWriteVersion().Return(tests.Version, nil)
	mockMutableState.EXPECT().ChasmTree().Return(workflow.NoopChasmTree).AnyTimes()
	stage := tasks.DeleteWorkflowExecutionStageNone

	s.mockShardContext.EXPECT().DeleteWorkflowExecution(
		gomock.Any(),
		definition.WorkflowKey{
			NamespaceID: tests.NamespaceID.String(),
			WorkflowID:  tests.WorkflowID,
			RunID:       tests.RunID,
		},
		chasm.WorkflowArchetypeID,
		tests.Version,
		[]byte{22, 8, 78},
		closeExecutionVisibilityTaskID,
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		&stage,
		false,
	).Return(nil)
	mockWeCtx.EXPECT().Clear()

	err := s.deleteManager.DeleteWorkflowExecution(
		context.Background(),
		tests.NamespaceID,
		&we,
		mockWeCtx,
		mockMutableState,
		&stage,
	)
	s.NoError(err)
}

func (s *deleteManagerWorkflowSuite) TestDeleteDeletedWorkflowExecution_Error() {
	we := commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetCurrentBranchToken().Return([]byte{22, 8, 78}, nil)
	closeExecutionVisibilityTaskID := int64(39)
	mockMutableState.EXPECT().GetExecutionInfo().MinTimes(1).Return(&persistencespb.WorkflowExecutionInfo{
		CloseVisibilityTaskId: closeExecutionVisibilityTaskID,
	})
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{})
	mockMutableState.EXPECT().GetWorkflowCloseTime(gomock.Any()).Return(time.Unix(0, 0).UTC(), nil)
	mockMutableState.EXPECT().GetLastWriteVersion().Return(tests.Version, nil)
	mockMutableState.EXPECT().ChasmTree().Return(workflow.NoopChasmTree).AnyTimes()
	stage := tasks.DeleteWorkflowExecutionStageNone

	s.mockShardContext.EXPECT().DeleteWorkflowExecution(
		gomock.Any(),
		definition.WorkflowKey{
			NamespaceID: tests.NamespaceID.String(),
			WorkflowID:  tests.WorkflowID,
			RunID:       tests.RunID,
		},
		chasm.WorkflowArchetypeID,
		tests.Version,
		[]byte{22, 8, 78},
		closeExecutionVisibilityTaskID,
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		&stage,
		false,
	).Return(serviceerror.NewInternal("test error"))

	err := s.deleteManager.DeleteWorkflowExecution(
		context.Background(),
		tests.NamespaceID,
		&we,
		mockWeCtx,
		mockMutableState,
		&stage,
	)
	s.Error(err)
}

func (s *deleteManagerWorkflowSuite) TestDeleteWorkflowExecutionByRetention() {
	testCases := []struct {
		name                  string
		visibilityNeverQueued bool
		visibilityTaskID      int64
		wantSkipped           tasks.DeleteWorkflowExecutionStage
	}{
		{
			name:                  "NeverQueued",
			visibilityNeverQueued: true,
			wantSkipped:           tasks.DeleteWorkflowExecutionStageReplication | tasks.DeleteWorkflowExecutionStageVisibility,
		},
		{
			name:        "Unknown",
			wantSkipped: tasks.DeleteWorkflowExecutionStageReplication,
		},
		{
			name:                  "TaskIDPresent",
			visibilityNeverQueued: true,
			visibilityTaskID:      39,
			wantSkipped:           tasks.DeleteWorkflowExecutionStageReplication,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			we := &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			}
			mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
			mockMutableState := historyi.NewMockMutableState(s.controller)
			mockMutableState.EXPECT().GetCurrentBranchToken().Return(nil, nil)
			mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
				CloseVisibilityTaskId: tc.visibilityTaskID,
				VisibilityNeverQueued: tc.visibilityNeverQueued,
			})
			mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{})
			mockMutableState.EXPECT().GetWorkflowCloseTime(gomock.Any()).Return(time.Unix(0, 0).UTC(), nil)
			mockMutableState.EXPECT().ChasmTree().Return(workflow.NoopChasmTree)
			stage := tasks.DeleteWorkflowExecutionStageNone
			skippedBeforeDelete := tasks.DeleteWorkflowExecutionStageNone

			s.mockShardContext.EXPECT().DeleteWorkflowExecution(
				gomock.Any(),
				definition.WorkflowKey{
					NamespaceID: tests.NamespaceID.String(),
					WorkflowID:  tests.WorkflowID,
					RunID:       tests.RunID,
				},
				workflow.NoopChasmTree.ArchetypeID(),
				common.EmptyVersion,
				gomock.Nil(),
				tc.visibilityTaskID,
				time.Unix(0, 0).UTC(),
				time.Unix(0, 0).UTC(),
				time.Unix(0, 0).UTC(),
				gomock.Cond(func(stage *tasks.DeleteWorkflowExecutionStage) bool {
					skippedBeforeDelete = *stage
					return true
				}),
				true,
			).Return(nil)
			mockWeCtx.EXPECT().Clear()

			err := s.deleteManager.DeleteWorkflowExecutionByRetention(
				s.T().Context(),
				tests.NamespaceID,
				we,
				mockWeCtx,
				mockMutableState,
				&stage,
			)
			s.Require().NoError(err)
			s.Require().Equal(tc.wantSkipped, skippedBeforeDelete)
		})
	}
}

func (s *deleteManagerWorkflowSuite) TestDeleteWorkflowExecutionByRetention_TimeSkipped_PassesCreateTime() {
	we := commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}
	startTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	initialSkip := 2 * time.Hour

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetCurrentBranchToken().Return([]byte{22, 8, 78}, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(5 * time.Hour),
			InitialSkippedDuration:     durationpb.New(initialSkip),
		},
	})
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		StartTime: timestamppb.New(startTime),
	})
	mockMutableState.EXPECT().GetWorkflowCloseTime(gomock.Any()).Return(time.Unix(0, 0).UTC(), nil)
	mockMutableState.EXPECT().ChasmTree().Return(workflow.NoopChasmTree).AnyTimes()
	stage := tasks.DeleteWorkflowExecutionStageNone

	s.mockShardContext.EXPECT().DeleteWorkflowExecution(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		startTime,
		startTime.Add(-initialSkip),
		gomock.Any(),
		true,
	).Return(nil)
	mockWeCtx.EXPECT().Clear()

	err := s.deleteManager.DeleteWorkflowExecutionByRetention(
		context.Background(),
		tests.NamespaceID,
		&we,
		mockWeCtx,
		mockMutableState,
		&stage,
	)
	s.NoError(err)
}

func (s *deleteManagerWorkflowSuite) TestDeleteWorkflowExecution_OpenWorkflow() {
	we := commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	closeExecutionVisibilityTaskID := int64(39)
	mockMutableState.EXPECT().GetCurrentBranchToken().Return([]byte{22, 8, 78}, nil)
	mockMutableState.EXPECT().GetExecutionInfo().MinTimes(1).Return(&persistencespb.WorkflowExecutionInfo{
		CloseVisibilityTaskId: closeExecutionVisibilityTaskID,
	})
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{})
	mockMutableState.EXPECT().GetWorkflowCloseTime(gomock.Any()).Return(time.Unix(0, 0).UTC(), nil)
	mockMutableState.EXPECT().GetLastWriteVersion().Return(tests.Version, nil)
	mockMutableState.EXPECT().ChasmTree().Return(workflow.NoopChasmTree).AnyTimes()
	stage := tasks.DeleteWorkflowExecutionStageNone

	s.mockShardContext.EXPECT().DeleteWorkflowExecution(
		gomock.Any(),
		definition.WorkflowKey{
			NamespaceID: tests.NamespaceID.String(),
			WorkflowID:  tests.WorkflowID,
			RunID:       tests.RunID,
		},
		chasm.WorkflowArchetypeID,
		tests.Version,
		[]byte{22, 8, 78},
		closeExecutionVisibilityTaskID,
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		time.Unix(0, 0).UTC(),
		&stage,
		false,
	).Return(nil)
	mockWeCtx.EXPECT().Clear()

	err := s.deleteManager.DeleteWorkflowExecution(
		context.Background(),
		tests.NamespaceID,
		&we,
		mockWeCtx,
		mockMutableState,
		&stage,
	)
	s.NoError(err)
}
