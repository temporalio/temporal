package ndc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/historybuilder"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

type (
	replicationEventCapture struct {
		embedded.Logger
		records []otellog.Record
	}

	workflowReplicatorSuite struct {
		suite.Suite
		*require.Assertions

		controller            *gomock.Controller
		mockShard             *shard.ContextTest
		mockEventCache        *events.MockCache
		mockWorkflowCache     *wcache.MockCache
		mockNamespaceCache    *namespace.MockRegistry
		mockRemoteAdminClient *adminservicemock.MockAdminServiceClient
		mockExecutionManager  *persistence.MockExecutionManager
		logger                log.Logger
		serializer            serialization.Serializer

		workflowID string
		runID      string
		now        time.Time

		workflowStateReplicator *WorkflowStateReplicatorImpl
	}
)

func (c *replicationEventCapture) Emit(_ context.Context, record otellog.Record) {
	c.records = append(c.records, record)
}

func (*replicationEventCapture) Enabled(context.Context, otellog.EnabledParameters) bool {
	return true
}

func TestWorkflowReplicatorSuite(t *testing.T) {
	s := new(workflowReplicatorSuite)
	suite.Run(t, s)
}

func (s *workflowReplicatorSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	// s.mockTaskRefresher = workflow.NewMockTaskRefresher(s.controller)

	config := tests.NewDynamicConfig()
	config.ExternalPayloadsEnabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 10,
			RangeId: 1,
		},
		config,
	)

	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("test-cluster").AnyTimes()

	s.mockExecutionManager = s.mockShard.Resource.ExecutionMgr
	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockWorkflowCache = wcache.NewMockCache(s.controller)
	s.mockEventCache = s.mockShard.MockEventsCache
	s.mockRemoteAdminClient = s.mockShard.Resource.RemoteAdminClient
	eventReapplier := NewMockEventsReapplier(s.controller)
	s.logger = s.mockShard.GetLogger()

	s.workflowID = "some random workflow ID"
	s.runID = uuid.NewString()
	s.now = time.Now().UTC()
	s.serializer = serialization.NewSerializer()
	s.workflowStateReplicator = NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		eventReapplier,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
}

func (s *workflowReplicatorSuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *workflowReplicatorSuite) Test_ApplyWorkflowState_BrandNew() {
	namespaceID := uuid.NewString()
	namespaceName := "namespaceName"
	sourceCluster := "test"
	branchInfo := &persistencespb.HistoryBranch{
		TreeId:    s.runID,
		BranchId:  uuid.NewString(),
		Ancestors: nil,
	}
	historyBranch, err := s.serializer.HistoryBranchToBlob(branchInfo)
	s.NoError(err)
	completionEventBatchId := int64(5)
	nextEventID := int64(7)
	request := &historyservice.ReplicateWorkflowStateRequest{
		WorkflowState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				WorkflowId:  s.workflowID,
				NamespaceId: namespaceID,
				VersionHistories: &historyspb.VersionHistories{
					CurrentVersionHistoryIndex: 0,
					Histories: []*historyspb.VersionHistory{
						{
							BranchToken: historyBranch.GetData(),
							Items: []*historyspb.VersionHistoryItem{
								{
									EventId: int64(6),
									Version: int64(100),
								},
							},
						},
					},
				},
				CompletionEventBatchId: completionEventBatchId,
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  s.runID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			},
			NextEventId: nextEventID,
		},
		RemoteCluster: sourceCluster,
		NamespaceId:   namespaceID,
	}
	we := &commonpb.WorkflowExecution{
		WorkflowId: s.workflowID,
		RunId:      s.runID,
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		we,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil).Times(1)

	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(nil, serviceerror.NewNotFound("ms not found"))
	mockWeCtx.EXPECT().CreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		persistence.CreateWorkflowModeBrandNew,
		"",
		int64(0),
		gomock.Any(),
		gomock.Any(),
		[]*persistence.WorkflowEvents{},
		gomock.Any(),
	).Return(nil)
	s.mockStandbyNamespace(namespaceID, namespaceName, sourceCluster)
	var historyBlobs []*commonpb.DataBlob
	var nodeIDs []int64
	for _, batch := range [][]*historypb.HistoryEvent{
		{{EventId: 1, Version: 100}, {EventId: 2, Version: 100}},
		{{EventId: 3, Version: 100}, {EventId: 4, Version: 100}, {EventId: 5, Version: 100}, {EventId: 6, Version: 100}},
	} {
		blob, err := s.serializer.SerializeEvents(batch)
		s.NoError(err)
		historyBlobs = append(historyBlobs, blob)
		nodeIDs = append(nodeIDs, batch[0].GetEventId())
	}
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetWorkflowExecutionRawHistoryV2Response{
			HistoryBatches: historyBlobs,
			HistoryNodeIds: nodeIDs,
		},
		nil,
	)
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("test"))
	s.mockExecutionManager.EXPECT().AppendRawHistoryNodes(gomock.Any(), gomock.Any()).Return(nil, nil).Times(2)
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))
	fakeStartHistory := &historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{},
		},
	}
	fakeCompletionEvent := &historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{
			WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{},
		},
	}
	s.mockEventCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), common.FirstEventID, gomock.Any()).Return(fakeStartHistory, nil).AnyTimes()
	s.mockEventCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), completionEventBatchId, gomock.Any()).Return(fakeCompletionEvent, nil).AnyTimes()
	err = s.workflowStateReplicator.SyncWorkflowState(context.Background(), request)
	s.NoError(err)
}

func (s *workflowReplicatorSuite) TestApplyWorkflowStateAncestorReuse() {
	for _, tc := range []struct {
		name         string
		localVersion int64
	}{
		{name: "matching history", localVersion: 100},
		{name: "divergent history", localVersion: 99},
	} {
		s.Run(tc.name, func() { s.applyWorkflowStateWithAncestors(tc.localVersion) })
	}
}

func (s *workflowReplicatorSuite) applyWorkflowStateWithAncestors(localVersion int64) {
	namespaceID := uuid.NewString()
	namespaceName := "namespaceName"
	sourceCluster := "test"
	branchInfo := &persistencespb.HistoryBranch{
		TreeId:   uuid.NewString(),
		BranchId: uuid.NewString(),
		Ancestors: []*persistencespb.HistoryBranchRange{
			{
				BranchId:    uuid.NewString(),
				BeginNodeId: 1,
				EndNodeId:   3,
			},
			{
				BranchId:    uuid.NewString(),
				BeginNodeId: 3,
				EndNodeId:   4,
			},
		},
	}
	historyBranch, err := s.serializer.HistoryBranchToBlob(branchInfo)
	s.NoError(err)
	completionEventBatchId := int64(5)
	nextEventID := int64(7)
	request := &historyservice.ReplicateWorkflowStateRequest{
		WorkflowState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				WorkflowId:  s.workflowID,
				NamespaceId: namespaceID,
				VersionHistories: &historyspb.VersionHistories{
					CurrentVersionHistoryIndex: 0,
					Histories: []*historyspb.VersionHistory{
						{
							BranchToken: historyBranch.GetData(),
							Items: []*historyspb.VersionHistoryItem{
								{
									EventId: int64(6),
									Version: int64(100),
								},
							},
						},
					},
				},
				CompletionEventBatchId: completionEventBatchId,
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  s.runID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			},
			NextEventId: nextEventID,
		},
		RemoteCluster: sourceCluster,
		NamespaceId:   namespaceID,
	}
	we := &commonpb.WorkflowExecution{
		WorkflowId: s.workflowID,
		RunId:      s.runID,
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		we,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil).Times(1)
	s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      branchInfo.GetTreeId(),
		},
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil).Times(1)

	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(nil, serviceerror.NewNotFound("ms not found"))
	mockWeCtx.EXPECT().CreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		persistence.CreateWorkflowModeBrandNew,
		"",
		int64(0),
		gomock.Any(),
		gomock.Any(),
		[]*persistence.WorkflowEvents{},
		gomock.Any(),
	).Return(nil)
	s.mockStandbyNamespace(namespaceID, namespaceName, sourceCluster)
	expectedHistory := []*historypb.History{
		{
			Events: []*historypb.HistoryEvent{
				{
					EventId: 1,
					Version: 100,
				},
				{
					EventId: 2,
					Version: 100,
				},
			},
		},
		{
			Events: []*historypb.HistoryEvent{
				{
					EventId: 3,
					Version: 100,
				},
			},
		},
		{
			Events: []*historypb.HistoryEvent{
				{
					EventId: 4,
					Version: 100,
				},
			},
		},
		{
			Events: []*historypb.HistoryEvent{
				{
					EventId: 5,
					Version: 100,
				},
				{
					EventId: 6,
					Version: 100,
				},
			},
		},
	}
	var historyBlobs []*commonpb.DataBlob
	var nodeIds []int64
	for _, history := range expectedHistory {
		blob, err := s.serializer.SerializeEvents(history.GetEvents())
		s.NoError(err)
		historyBlobs = append(historyBlobs, blob)
		nodeIds = append(nodeIds, history.GetEvents()[0].GetEventId())
	}
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetWorkflowExecutionRawHistoryV2Response{
			HistoryBatches: historyBlobs,
			HistoryNodeIds: nodeIds,
		},
		nil,
	)
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchByBatchResponse{
		History: []*historypb.History{
			{
				Events: []*historypb.HistoryEvent{
					{
						EventId: 1,
						Version: localVersion,
					},
					{
						EventId: 2,
						Version: localVersion,
					},
				},
			},
		},
	}, nil)
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))
	appends := 3
	if localVersion != 100 {
		appends = 4
	}
	s.mockExecutionManager.EXPECT().AppendRawHistoryNodes(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *persistence.AppendRawHistoryNodesRequest) (*persistence.AppendHistoryNodesResponse, error) {
			if localVersion != 100 {
				branch, err := s.mockExecutionManager.GetHistoryBranchUtil().ParseHistoryBranchInfo(req.BranchToken)
				s.NoError(err)
				s.NotEqual(branchInfo.BranchId, branch.BranchId)
				s.Empty(branch.Ancestors)
			}
			return nil, nil
		},
	).Times(appends)
	fakeStartHistory := &historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{},
		},
	}
	fakeCompletionEvent := &historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{
			WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{},
		},
	}
	s.mockEventCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), common.FirstEventID, gomock.Any()).Return(fakeStartHistory, nil).AnyTimes()
	s.mockEventCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), completionEventBatchId, gomock.Any()).Return(fakeCompletionEvent, nil).AnyTimes()
	err = s.workflowStateReplicator.SyncWorkflowState(context.Background(), request)
	s.NoError(err)
}

// mockStandbyNamespace uses a global namespace because the replicated history has a nonzero failover version.
// The source cluster owns that version, and the receiving cluster is on standby.
func (s *workflowReplicatorSuite) mockStandbyNamespace(namespaceID, namespaceName, sourceCluster string) {
	const failoverVersion int64 = 100

	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, failoverVersion).Return(sourceCluster).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: namespaceName},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: sourceCluster,
			Clusters:          []string{sourceCluster, "test-cluster"},
		},
		failoverVersion,
	), nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name(namespaceName), nil).AnyTimes()
}

func (s *workflowReplicatorSuite) TestApplyWorkflowStateBackfillIncomplete() {
	testCases := []struct {
		name          string
		remoteBatches [][]*historypb.HistoryEvent
		appends       int
		errorContains string
	}{
		{
			// The source returned the ancestor range but nothing from the run's own branch.
			name: "ends at ancestor",
			remoteBatches: [][]*historypb.HistoryEvent{
				{{EventId: 1, Version: 100}, {EventId: 2, Version: 100}},
				{{EventId: 3, Version: 100}},
			},
			appends:       2,
			errorContains: "Backfill history ended early. Expected events up to 6, but got up to 3",
		},
		{
			name: "gap",
			remoteBatches: [][]*historypb.HistoryEvent{
				{{EventId: 1, Version: 100}, {EventId: 2, Version: 100}},
				{{EventId: 5, Version: 100}, {EventId: 6, Version: 100}},
			},
			appends:       1,
			errorContains: "Backfill history is not contiguous. Expected event 3, but got 5",
		},
		{
			name: "version mismatch",
			remoteBatches: [][]*historypb.HistoryEvent{
				{{EventId: 1, Version: 100}, {EventId: 2, Version: 100}},
				{{EventId: 3, Version: 99}},
			},
			appends:       1,
			errorContains: "Backfill event version does not match. Expected 100, but got 99",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			namespaceID := uuid.NewString()
			runID := uuid.NewString()
			branchInfo := &persistencespb.HistoryBranch{
				TreeId:   runID,
				BranchId: uuid.NewString(),
				Ancestors: []*persistencespb.HistoryBranchRange{
					{
						BranchId:    uuid.NewString(),
						BeginNodeId: 1,
						EndNodeId:   4,
					},
				},
			}
			historyBranch, err := s.serializer.HistoryBranchToBlob(branchInfo)
			s.NoError(err)
			request := &historyservice.ReplicateWorkflowStateRequest{
				WorkflowState: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:  s.workflowID,
						NamespaceId: namespaceID,
						VersionHistories: &historyspb.VersionHistories{
							Histories: []*historyspb.VersionHistory{
								{
									BranchToken: historyBranch.GetData(),
									Items:       []*historyspb.VersionHistoryItem{{EventId: 6, Version: 100}},
								},
							},
						},
						CompletionEventBatchId: 5,
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:  runID,
						State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
						Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
					},
					NextEventId: 7,
				},
				RemoteCluster: "test",
				NamespaceId:   namespaceID,
			}
			mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
			s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
				gomock.Any(),
				s.mockShard,
				namespace.ID(namespaceID),
				&commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: runID},
				locks.PriorityHigh,
			).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
			mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(nil, serviceerror.NewNotFound("ms not found"))
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
				&persistencespb.NamespaceInfo{Name: "namespaceName"},
				nil,
				false,
				nil,
				int64(100),
			), nil).AnyTimes()

			var historyBlobs []*commonpb.DataBlob
			var nodeIDs []int64
			for _, batch := range tc.remoteBatches {
				blob, err := s.serializer.SerializeEvents(batch)
				s.NoError(err)
				historyBlobs = append(historyBlobs, blob)
				nodeIDs = append(nodeIDs, batch[0].GetEventId())
			}
			s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
				&adminservice.GetWorkflowExecutionRawHistoryV2Response{
					HistoryBatches: historyBlobs,
					HistoryNodeIds: nodeIDs,
				},
				nil,
			)
			s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("test"))
			s.mockExecutionManager.EXPECT().AppendRawHistoryNodes(gomock.Any(), gomock.Any()).Return(nil, nil).Times(tc.appends)

			err = s.workflowStateReplicator.SyncWorkflowState(context.Background(), request)
			s.ErrorContains(err, tc.errorContains)
			// Internal errors are retried by replication tasks; InvalidArgument and DataLoss are not.
			_, isInternal := errors.AsType[*serviceerror.Internal](err)
			s.True(isInternal)
		})
	}
}

func (s *workflowReplicatorSuite) Test_ApplyWorkflowState_NoClosedWorkflow_Error() {
	err := s.workflowStateReplicator.SyncWorkflowState(context.Background(), &historyservice.ReplicateWorkflowStateRequest{
		WorkflowState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				WorkflowId: s.workflowID,
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  s.runID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
		},
		RemoteCluster: "test",
	})
	var internalErr *serviceerror.Internal
	s.ErrorAs(err, &internalErr)
}

func (s *workflowReplicatorSuite) Test_ApplyWorkflowState_ExistWorkflow_Resend() {
	namespaceID := uuid.NewString()
	branchInfo := &persistencespb.HistoryBranch{
		TreeId:    uuid.NewString(),
		BranchId:  uuid.NewString(),
		Ancestors: nil,
	}
	historyBranch, err := s.serializer.HistoryBranchToBlob(branchInfo)
	s.NoError(err)
	completionEventBatchId := int64(5)
	nextEventID := int64(7)
	request := &historyservice.ReplicateWorkflowStateRequest{
		WorkflowState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				WorkflowId:  s.workflowID,
				NamespaceId: namespaceID,
				VersionHistories: &historyspb.VersionHistories{
					CurrentVersionHistoryIndex: 0,
					Histories: []*historyspb.VersionHistory{
						{
							BranchToken: historyBranch.GetData(),
							Items: []*historyspb.VersionHistoryItem{
								{
									EventId: int64(100),
									Version: int64(100),
								},
							},
						},
					},
				},
				CompletionEventBatchId: completionEventBatchId,
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  s.runID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			},
			NextEventId: nextEventID,
		},
		RemoteCluster: "test",
	}
	we := &commonpb.WorkflowExecution{
		WorkflowId: s.workflowID,
		RunId:      s.runID,
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		we,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: &historyspb.VersionHistories{
			CurrentVersionHistoryIndex: 0,
			Histories: []*historyspb.VersionHistory{
				{
					Items: []*historyspb.VersionHistoryItem{
						{
							EventId: int64(1),
							Version: int64(1),
						},
					},
				},
			},
		},
	})
	err = s.workflowStateReplicator.SyncWorkflowState(context.Background(), request)
	var expectedErr *serviceerrors.RetryReplication
	s.ErrorAs(err, &expectedErr)
	s.Equal(expectedErr.NamespaceId, namespaceID)
	s.Equal(expectedErr.WorkflowId, s.workflowID)
	s.Equal(expectedErr.RunId, s.runID)
	s.Equal(int64(1), expectedErr.StartEventId)
	s.Equal(int64(1), expectedErr.StartEventVersion)
}

func (s *workflowReplicatorSuite) Test_ApplyWorkflowState_ExistWorkflow_SyncHSM() {
	namespaceID := uuid.NewString()
	branchInfo := &persistencespb.HistoryBranch{
		TreeId:    uuid.NewString(),
		BranchId:  uuid.NewString(),
		Ancestors: nil,
	}
	historyBranch, err := s.serializer.HistoryBranchToBlob(branchInfo)
	s.NoError(err)
	completionEventBatchId := int64(5)
	nextEventID := int64(7)
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: historyBranch.GetData(),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(100),
						Version: int64(100),
					},
				},
			},
		},
	}
	request := &historyservice.ReplicateWorkflowStateRequest{
		WorkflowState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				WorkflowId:             s.workflowID,
				NamespaceId:            namespaceID,
				VersionHistories:       versionHistories,
				CompletionEventBatchId: completionEventBatchId,
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  s.runID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			},
			NextEventId: nextEventID,
		},
		RemoteCluster: "test",
	}
	we := &commonpb.WorkflowExecution{
		WorkflowId: s.workflowID,
		RunId:      s.runID,
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateWorkflowExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		we,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: versionHistories,
	})
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()

	engine := historyi.NewMockEngine(s.controller)
	s.mockShard.SetEngineForTesting(engine)
	currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(versionHistories)
	s.NoError(err)
	engine.EXPECT().SyncHSM(gomock.Any(), &historyi.SyncHSMRequest{
		WorkflowKey: definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID),
		StateMachineNode: &persistencespb.StateMachineNode{
			Children: request.WorkflowState.ExecutionInfo.SubStateMachinesByType,
		},
		EventVersionHistory: currentVersionHistory,
	}).Times(1)
	engine.EXPECT().Stop().AnyTimes()

	err = s.workflowStateReplicator.SyncWorkflowState(context.Background(), request)
	s.NoError(err)
}

type VersionedTransitionMatcher struct {
	expected *persistencespb.VersionedTransition
}

// Matches implements gomock.Matcher
func (m *VersionedTransitionMatcher) Matches(x any) bool {
	// Type assertion to ensure the argument is of the correct type
	got, ok := x.(*persistencespb.VersionedTransition)
	if !ok {
		return false
	}

	// Use proto.Equal to compare the actual protobuf messages
	return m.expected.TransitionCount == got.TransitionCount && m.expected.NamespaceFailoverVersion == got.NamespaceFailoverVersion
}

// String is used for descriptive error messages when the matcher fails
func (m *VersionedTransitionMatcher) String() string {
	return fmt.Sprintf("is equal to %v", m.expected)
}

// Helper function to create the matcher
func EqVersionedTransition(expected *persistencespb.VersionedTransition) gomock.Matcher {
	return &VersionedTransitionMatcher{expected: expected}
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_NotFound_CapturesCreatedState() {
	s.mockShard.GetConfig().EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	eventCapture := &replicationEventCapture{}
	workflowStateReplicator := s.workflowStateReplicator
	workflowStateReplicator.eventLogger = eventCapture
	mockTransactionManager := NewMockTransactionManager(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager

	namespaceID := uuid.NewString()
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
			SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
				State: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:  s.workflowID,
						NamespaceId: namespaceID,
						TransitionHistory: []*persistencespb.VersionedTransition{
							{NamespaceFailoverVersion: 2, TransitionCount: 10},
						},
						VersionHistories:         versionhistory.NewVersionHistories(&historyspb.VersionHistory{}),
						WorkflowExecutionTimeout: timestamp.DurationPtr(time.Hour),
						WorkflowRunTimeout:       timestamp.DurationPtr(time.Hour),
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:  s.runID,
						State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
						Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					},
					NextEventId: 42,
				},
			},
		},
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).
		Return(nil, serviceerror.NewNotFound("mutable state not found"))
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(
		namespace.NewNamespaceForTest(
			&persistencespb.NamespaceInfo{Name: "test-namespace"},
			nil,
			false,
			nil,
			int64(100),
		),
		nil,
	)
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).
		Return(namespace.Name("test-namespace"), nil)
	s.mockEventCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), common.FirstEventID, gomock.Any()).
		Return(&historypb.HistoryEvent{
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{},
			},
		}, nil).AnyTimes()
	mockTransactionManager.EXPECT().CreateWorkflow(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		gomock.AssignableToTypeOf(&WorkflowImpl{}),
	).DoAndReturn(func(_ context.Context, _ chasm.ArchetypeID, wf Workflow) error {
		wf.GetMutableState().GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
		wf.GetReleaseFn()(nil)
		return nil
	})

	err := workflowStateReplicator.ReplicateVersionedTransition(
		context.Background(),
		chasm.WorkflowArchetypeID,
		versionedTransitionArtifact,
		"source-cluster",
	)
	s.NoError(err)
	s.Require().Len(eventCapture.records, 1)
	record := eventCapture.records[0]
	s.Equal(wideevents.ReplicationLifecycleEventName, record.EventName())
	fields := make(map[string]attribute.Value)
	record.WalkAttributes(func(kv attribute.KeyValue) bool {
		fields[string(kv.Key)] = kv.Value
		return true
	})
	s.Equal(string(wideevents.ReplicationApplied), fields["phase"].AsString())
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE.String(), fields["state"].AsString())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING.String(), fields["status"].AsString())
	s.Equal(int64(42), fields["applied_next_event_id"].AsInt64())
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_SameBranch_SyncSnapshot() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher
	namespaceID := uuid.NewString()
	s.workflowStateReplicator.transactionMgr = NewMockTransactionManager(s.controller)
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
			SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
				State: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:       s.workflowID,
						NamespaceId:      namespaceID,
						VersionHistories: versionHistories,
						TransitionHistory: []*persistencespb.VersionedTransition{
							{NamespaceFailoverVersion: 1, TransitionCount: 10},
							{NamespaceFailoverVersion: 2, TransitionCount: 20},
						},
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId: s.runID,
					},
				},
			},
		},
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.runID,
		},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: versionHistories,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 18},
		},
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetPendingChildIds().Return(nil).Times(1)
	mockMutableState.EXPECT().ApplySnapshot(versionedTransitionArtifact.GetSyncWorkflowStateSnapshotAttributes().State)
	mockTransactionManager.EXPECT().UpdateWorkflow(gomock.Any(), false, chasm.WorkflowArchetypeID, gomock.Any(), nil).Return(nil).Times(1)
	mockTaskRefresher.EXPECT().
		PartialRefresh(gomock.Any(), gomock.Any(), EqVersionedTransition(&persistencespb.VersionedTransition{
			NamespaceFailoverVersion: 2,
			TransitionCount:          19,
		}), nil, false,
		).Return(nil).Times(1)

	err := workflowStateReplicator.ReplicateVersionedTransition(context.Background(), chasm.WorkflowArchetypeID, versionedTransitionArtifact, "test")
	s.NoError(err)
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_DifferentBranch_SyncState() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher
	namespaceID := uuid.NewString()
	s.workflowStateReplicator.transactionMgr = NewMockTransactionManager(s.controller)
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
			SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
				State: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:       s.workflowID,
						NamespaceId:      namespaceID,
						VersionHistories: versionHistories,
						TransitionHistory: []*persistencespb.VersionedTransition{
							{NamespaceFailoverVersion: 1, TransitionCount: 10},
							{NamespaceFailoverVersion: 2, TransitionCount: 20},
						},
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId: s.runID,
					},
				},
			},
		},
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.runID,
		},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: versionHistories,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 13}, // local transition is stale
		},
	}).AnyTimes()
	mockMutableState.EXPECT().GetPendingChildIds().Return(nil).Times(1)
	mockMutableState.EXPECT().ApplySnapshot(versionedTransitionArtifact.GetSyncWorkflowStateSnapshotAttributes().State)
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockTransactionManager.EXPECT().UpdateWorkflow(gomock.Any(), true, chasm.WorkflowArchetypeID, gomock.Any(), nil).Return(nil).Times(1)
	mockTaskRefresher.EXPECT().Refresh(gomock.Any(), mockMutableState, gomock.Any()).Return(nil).Times(1)

	err := workflowStateReplicator.ReplicateVersionedTransition(context.Background(), chasm.WorkflowArchetypeID, versionedTransitionArtifact, "test")
	s.NoError(err)
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_SameBranch_SyncMutation() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher
	namespaceID := uuid.NewString()
	s.workflowStateReplicator.transactionMgr = NewMockTransactionManager(s.controller)
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes{
			SyncWorkflowStateMutationAttributes: &replicationspb.SyncWorkflowStateMutationAttributes{
				StateMutation: &persistencespb.WorkflowMutableStateMutation{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:       s.workflowID,
						NamespaceId:      namespaceID,
						VersionHistories: versionHistories,
						TransitionHistory: []*persistencespb.VersionedTransition{
							{NamespaceFailoverVersion: 1, TransitionCount: 10},
							{NamespaceFailoverVersion: 2, TransitionCount: 20},
						},
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId: s.runID,
					},
				},
				ExclusiveStartVersionedTransition: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 1, TransitionCount: 10,
				},
			},
		},
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.runID,
		},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: versionHistories,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 18},
		},
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetPendingChildIds().Return(nil).Times(1)
	mockMutableState.EXPECT().ApplyMutation(versionedTransitionArtifact.GetSyncWorkflowStateMutationAttributes().StateMutation)
	mockTransactionManager.EXPECT().UpdateWorkflow(gomock.Any(), false, chasm.WorkflowArchetypeID, gomock.Any(), nil).Return(nil).Times(1)
	mockTaskRefresher.EXPECT().
		PartialRefresh(gomock.Any(), gomock.Any(), EqVersionedTransition(&persistencespb.VersionedTransition{
			NamespaceFailoverVersion: 2,
			TransitionCount:          19,
		}), nil, false,
		).Return(nil).Times(1)

	err := workflowStateReplicator.ReplicateVersionedTransition(context.Background(), chasm.WorkflowArchetypeID, versionedTransitionArtifact, "test")
	s.NoError(err)
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_FirstTask_CapturesCreatedState() {
	s.mockShard.GetConfig().EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	eventCapture := &replicationEventCapture{}
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		eventCapture,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher
	namespaceID := uuid.NewString()
	s.workflowStateReplicator.transactionMgr = NewMockTransactionManager(s.controller)
	versionHistories := versionhistory.NewVersionHistories(&historyspb.VersionHistory{})
	transitionHistory := []*persistencespb.VersionedTransition{
		{NamespaceFailoverVersion: 2, TransitionCount: 10},
	}
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes{
			SyncWorkflowStateMutationAttributes: &replicationspb.SyncWorkflowStateMutationAttributes{
				StateMutation: &persistencespb.WorkflowMutableStateMutation{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:        s.workflowID,
						NamespaceId:       namespaceID,
						TransitionHistory: transitionHistory,
						VersionHistories:  versionHistories,
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:  s.runID,
						State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
						Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					},
				},
				ExclusiveStartVersionedTransition: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 2, TransitionCount: 0,
				},
			},
		},
		IsFirstSync: true,
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.runID,
		},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).
		Return(namespace.Name("test-namespace"), nil)
	mockTaskRefresher.EXPECT().Refresh(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)

	mockTransactionManager.EXPECT().CreateWorkflow(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		gomock.AssignableToTypeOf(&WorkflowImpl{}),
	).DoAndReturn(func(_ context.Context, _ chasm.ArchetypeID, wf Workflow) error {
		localMutableState := wf.GetMutableState()
		s.Equal(localMutableState.GetExecutionInfo().TransitionHistory, transitionHistory)
		localMutableState.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
		return nil
	}).Times(1)
	err := workflowStateReplicator.ReplicateVersionedTransition(context.Background(), chasm.WorkflowArchetypeID, versionedTransitionArtifact, "test")
	s.NoError(err)
	s.Require().Len(eventCapture.records, 1)
	fields := make(map[string]attribute.Value)
	eventCapture.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		fields[string(kv.Key)] = kv.Value
		return true
	})
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE.String(), fields["state"].AsString())
}

func (s *workflowReplicatorSuite) Test_ReplicateVersionedTransition_MutationProvidedWithGap_ReturnSyncStateError() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher
	namespaceID := uuid.NewString()
	s.workflowStateReplicator.transactionMgr = NewMockTransactionManager(s.controller)
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes{
			SyncWorkflowStateMutationAttributes: &replicationspb.SyncWorkflowStateMutationAttributes{
				StateMutation: &persistencespb.WorkflowMutableStateMutation{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:       s.workflowID,
						NamespaceId:      namespaceID,
						VersionHistories: versionHistories,
						TransitionHistory: []*persistencespb.VersionedTransition{
							{NamespaceFailoverVersion: 1, TransitionCount: 10},
							{NamespaceFailoverVersion: 2, TransitionCount: 20},
						},
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId: s.runID,
					},
				},
				ExclusiveStartVersionedTransition: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 2, TransitionCount: 15,
				},
			},
		},
	}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(),
		s.mockShard,
		namespace.ID(namespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.runID,
		},
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(mockWeCtx, wcache.NoopReleaseFn, nil)
	mockWeCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(mockMutableState, nil)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: versionHistories,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 13},
		},
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()

	err := workflowStateReplicator.ReplicateVersionedTransition(context.Background(), chasm.WorkflowArchetypeID, versionedTransitionArtifact, "test")
	s.ErrorAs(err, new(*serviceerrors.SyncState))
}

type historyEventMatcher struct {
	expected *historypb.HistoryEvent
}

func (m *historyEventMatcher) Matches(x any) bool {
	evt, ok := x.(*historypb.HistoryEvent)
	return ok && proto.Equal(evt, m.expected)
}

func (m *historyEventMatcher) String() string {
	return fmt.Sprintf("is equal to %v", m.expected)
}

func (s *workflowReplicatorSuite) TestContinueAsNewClosingBatch() {
	for _, tc := range []struct {
		name      string
		successor string
		deferred  bool
	}{
		{name: "matching successor", successor: "successor", deferred: true},
		{name: "different successor", successor: "different-run"},
	} {
		s.Run(tc.name, func() {
			assertions := require.New(s.T())
			namespaceID := namespace.ID("namespace-id")
			localBranchToken := []byte("local-branch")
			info := &persistencespb.WorkflowExecutionInfo{
				VersionHistories: versionhistory.NewVersionHistories(versionhistory.NewVersionHistory(
					localBranchToken, []*historyspb.VersionHistoryItem{versionhistory.NewVersionHistoryItem(7, 1)},
				)),
				ExecutionStats:      &persistencespb.ExecutionStats{HistorySize: 100},
				LastFirstEventTxnId: 42,
			}
			sourceHistories := versionhistory.NewVersionHistories(versionhistory.NewVersionHistory(
				[]byte("source-branch"), []*historyspb.VersionHistoryItem{versionhistory.NewVersionHistoryItem(10, 1)},
			))
			earlierBatch := []*historypb.HistoryEvent{{EventId: 8, Version: 1}}
			closingBatch := []*historypb.HistoryEvent{
				{EventId: 9, Version: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED},
				{
					EventId:   10,
					Version:   1,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{
						WorkflowExecutionContinuedAsNewEventAttributes: &historypb.WorkflowExecutionContinuedAsNewEventAttributes{
							NewExecutionRunId: "successor",
						},
					},
				},
			}
			earlierBlob, err := s.serializer.SerializeEvents(earlierBatch)
			assertions.NoError(err)
			closingBlob, err := s.serializer.SerializeEvents(closingBatch)
			assertions.NoError(err)

			ctrl := gomock.NewController(s.T())
			mockMutableState := historyi.NewMockMutableState(ctrl)
			mockShard := historyi.NewMockShardContext(ctrl)
			mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler())
			cfg := tests.NewDynamicConfig()
			cfg.ExternalPayloadsEnabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
			mockShard.EXPECT().GetConfig().Return(cfg).AnyTimes()
			mockShard.EXPECT().GetEventsCache().Return(s.mockEventCache)
			mockShard.EXPECT().GetOwner().Return("shard-owner")
			s.workflowStateReplicator.shardContext = mockShard
			ns := namespace.NewLocalNamespaceForTest(
				&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "namespace"},
				&persistencespb.NamespaceConfig{},
				"test-cluster",
			)
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).Return(ns, nil)
			mockMutableState.EXPECT().GetNamespaceEntry().Return(ns).AnyTimes()
			mockMutableState.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
			key := definition.NewWorkflowKey(namespaceID.String(), s.workflowID, s.runID)
			mockMutableState.EXPECT().GetWorkflowKey().Return(key).Times(3)
			for _, event := range append(earlierBatch, closingBatch...) {
				mockMutableState.EXPECT().AddReapplyCandidateEvent(&historyEventMatcher{expected: event})
			}
			s.mockEventCache.EXPECT().PutEvent(events.EventKey{
				NamespaceID: namespaceID, WorkflowID: s.workflowID, RunID: s.runID, EventID: 10, Version: 1, ShardUUID: "shard-owner",
			}, &historyEventMatcher{expected: closingBatch[1]})

			expectAppend := func(blob *commonpb.DataBlob, nodeID, prevTxnID, txnID int64) {
				mockShard.EXPECT().GenerateTaskID().Return(txnID, nil)
				mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
					BranchToken:       localBranchToken,
					History:           blob,
					PrevTransactionID: prevTxnID,
					TransactionID:     txnID,
					NodeID:            nodeID,
					Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID.String(), s.workflowID, s.runID),
				}).Return(nil, nil)
			}
			expectAppend(earlierBlob, 8, 42, 43)
			expectedTxnID := int64(43)
			expectedHistorySize := 100 + int64(len(earlierBlob.GetData()))
			var expectedBatches [][]*historypb.HistoryEvent
			if tc.deferred {
				expectedBatches = [][]*historypb.HistoryEvent{closingBatch}
			} else {
				expectAppend(closingBlob, 9, 43, 44)
				expectedTxnID = 44
				expectedHistorySize += int64(len(closingBlob.GetData()))
			}
			mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Do(func(builder *historybuilder.HistoryBuilder) {
				assertions.Equal(int64(11), builder.NextEventID())
				mutation, err := builder.Finish(false)
				assertions.NoError(err)
				protorequire.DeepEqual(s.T(), expectedBatches, mutation.DBEventsBatches)
			})

			branch, err := s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
				s.T().Context(), namespaceID, s.workflowID, s.runID, "source-cluster", nil,
				mockMutableState, sourceHistories, []*commonpb.DataBlob{earlierBlob, closingBlob}, false, tc.successor,
			)
			assertions.NoError(err)
			assertions.Empty(branch)
			assertions.Equal(expectedTxnID, info.GetLastFirstEventTxnId())
			assertions.Equal(expectedHistorySize, info.GetExecutionStats().GetHistorySize())
		})
	}
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_WithGapAndTailEvents() {
	s.bringLocalEventsUpToSourceCurrentBranchWithGapAndTailEvents(context.Background())
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_RateLimited() {
	rateLimiter := quotas.NewMockRequestRateLimiter(s.controller)
	// One wait per appended batch: the gap, the request events and the tail.
	rateLimiter.EXPECT().Wait(gomock.Any(), gomock.Any()).Return(nil).Times(3)
	s.workflowStateReplicator.persistenceRateLimiter = rateLimiter
	s.workflowStateReplicator.persistenceRateLimiterConfig = dynamicconfig.GetTypedPropertyFnFilteredByNamespace(dynamicconfig.HistoryReplicationRateLimiterSettings{
		Enabled: true,
		Scope:   dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication,
	})

	s.bringLocalEventsUpToSourceCurrentBranchWithGapAndTailEvents(withReplicationTaskInfo(context.Background(), replicationTaskInfo{
		isForceReplication: true,
		workflowStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}))
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_NotRateLimited() {
	s.workflowStateReplicator.persistenceRateLimiter = quotas.NewMockRequestRateLimiter(s.controller)
	s.workflowStateReplicator.persistenceRateLimiterConfig = dynamicconfig.GetTypedPropertyFnFilteredByNamespace(dynamicconfig.HistoryReplicationRateLimiterSettings{
		Enabled: true,
		Scope:   dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication,
	})

	s.bringLocalEventsUpToSourceCurrentBranchWithGapAndTailEvents(context.Background())
}

func (s *workflowReplicatorSuite) Test_shouldRateLimitHistoryAppend() {
	live := replicationTaskInfo{workflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
	forceReplicationRunning := replicationTaskInfo{isForceReplication: true, workflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
	forceReplicationPaused := replicationTaskInfo{isForceReplication: true, workflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED}
	forceReplicationClosed := replicationTaskInfo{isForceReplication: true, workflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}
	testCases := []struct {
		name     string
		settings dynamicconfig.HistoryReplicationRateLimiterSettings
		info     replicationTaskInfo
		expected bool
	}{
		{"disabled", dynamicconfig.HistoryReplicationRateLimiterSettings{Scope: dynamicconfig.HistoryReplicationRateLimiterScopeAll}, forceReplicationRunning, false},
		{"enabled, no scope", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true}, forceReplicationRunning, false},
		{"all, live", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true, Scope: dynamicconfig.HistoryReplicationRateLimiterScopeAll}, live, true},
		{"open force replication, running", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true, Scope: dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication}, forceReplicationRunning, true},
		{"open force replication, paused", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true, Scope: dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication}, forceReplicationPaused, true},
		{"open force replication, closed", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true, Scope: dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication}, forceReplicationClosed, false},
		{"open force replication, live", dynamicconfig.HistoryReplicationRateLimiterSettings{Enabled: true, Scope: dynamicconfig.HistoryReplicationRateLimiterScopeOpenForceReplication}, live, false},
	}
	for _, tt := range testCases {
		s.Run(tt.name, func() {
			s.workflowStateReplicator.persistenceRateLimiterConfig = dynamicconfig.GetTypedPropertyFnFilteredByNamespace(tt.settings)
			s.Equal(tt.expected, s.workflowStateReplicator.shouldRateLimitHistoryAppend(withReplicationTaskInfo(context.Background(), tt.info), "ns"))
		})
	}
}

func (s *workflowReplicatorSuite) bringLocalEventsUpToSourceCurrentBranchWithGapAndTailEvents(ctx context.Context) {
	namespaceID := uuid.NewString()
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	localVersionHistoryies := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken1"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(20),
						Version: int64(2),
					},
				},
			},
			{
				BranchToken: []byte("branchToken2"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(20),
						Version: int64(1),
					},
				},
			},
		},
	}
	gapEvents := []*historypb.HistoryEvent{
		{EventId: 21, Version: 2}, {EventId: 22, Version: 2},
		{EventId: 23, Version: 2}, {EventId: 24, Version: 2},
	}
	requestedEvents := []*historypb.HistoryEvent{
		{EventId: 25, Version: 2}, {EventId: 26, Version: 2},
	}
	tailEvents := []*historypb.HistoryEvent{
		{EventId: 27, Version: 2}, {EventId: 28, Version: 2},
		{EventId: 29, Version: 2}, {EventId: 30, Version: 2},
	}
	blobs, err := s.serializer.SerializeEvents(requestedEvents)
	s.NoError(err)
	gapBlobs, err := s.serializer.SerializeEvents(gapEvents)
	s.NoError(err)
	tailBlobs, err := s.serializer.SerializeEvents(tailEvents)
	s.NoError(err)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: localVersionHistoryies,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 13},
		},
		ExecutionStats: &persistencespb.ExecutionStats{
			HistorySize: 100,
		},
		LastFirstEventTxnId: 0,
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)

	allEvents := append(gapEvents, requestedEvents...)
	allEvents = append(allEvents, tailEvents...)
	for _, event := range allEvents {
		mockMutableState.EXPECT().AddReapplyCandidateEvent(&historyEventMatcher{expected: event}).
			Times(1)
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	sourceClusterName := "test-cluster"
	mockShard := historyi.NewMockShardContext(s.controller)
	taskId1 := int64(46)
	taskId2 := int64(47)
	taskId3 := int64(48)
	mockShard.EXPECT().GenerateTaskID().Return(taskId1, nil).Times(1)
	mockShard.EXPECT().GenerateTaskID().Return(taskId2, nil).Times(1)
	mockShard.EXPECT().GenerateTaskID().Return(taskId3, nil).Times(1)
	mockShard.EXPECT().GetRemoteAdminClient(sourceClusterName).Return(s.mockRemoteAdminClient, nil).AnyTimes()
	mockShard.EXPECT().GetShardID().Return(int32(0)).AnyTimes()
	mockShard.EXPECT().GetOwner().Return("test-shard-owner").AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler()).AnyTimes()
	mockShard.EXPECT().GetConfig().Return(s.mockShard.GetConfig()).AnyTimes()
	s.workflowStateReplicator.shardContext = mockShard
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	nsName := namespace.Name("test-namespace")
	mockMutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: nsName.String()},
		&persistencespb.NamespaceConfig{},
		"test-cluster",
	)).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadSize(gomock.Any()).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadCount(gomock.Any()).AnyTimes()
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      20,
		StartEventVersion: 2,
		EndEventId:        25,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{gapBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{21},
	}, nil)
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      26,
		StartEventVersion: 2,
		EndEventId:        31,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{tailBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{27},
	}, nil)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistoryies.Histories[0].BranchToken,
		History:           gapBlobs,
		PrevTransactionID: 0,
		TransactionID:     taskId1,
		NodeID:            21,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistoryies.Histories[0].BranchToken,
		History:           blobs,
		PrevTransactionID: taskId1,
		TransactionID:     taskId2,
		NodeID:            25,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistoryies.Histories[0].BranchToken,
		History:           tailBlobs,
		PrevTransactionID: taskId2,
		TransactionID:     taskId3,
		NodeID:            27,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	_, err = s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		sourceClusterName,
		mockWeCtx,
		mockMutableState,
		versionHistories,
		[]*commonpb.DataBlob{blobs},
		false, "")
	s.NoError(err)
	s.Equal(versionHistories.Histories[0].Items, mockMutableState.GetExecutionInfo().VersionHistories.Histories[0].Items)
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_WithGapAndTailEvents_NewMutableState() {
	namespaceID := uuid.NewString()
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(3),
						Version: int64(1),
					},
					{
						EventId: int64(6),
						Version: int64(2),
					},
				},
			},
		},
	}
	localVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken1"),
			},
		},
	}
	gapEvents := []*historypb.HistoryEvent{
		{EventId: 1, Version: 1}, {EventId: 2, Version: 1}, {EventId: 3, Version: 1},
	}
	requestedEvents := []*historypb.HistoryEvent{
		{EventId: 4, Version: 2},
	}
	tailEvents := []*historypb.HistoryEvent{
		{EventId: 5, Version: 2}, {EventId: 6, Version: 2},
	}
	blobs, err := s.serializer.SerializeEvents(requestedEvents)
	s.NoError(err)
	gapBlobs, err := s.serializer.SerializeEvents(gapEvents)
	s.NoError(err)
	tailBlobs, err := s.serializer.SerializeEvents(tailEvents)
	s.NoError(err)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories:    localVersionHistories,
		ExecutionStats:      &persistencespb.ExecutionStats{HistorySize: 0},
		LastFirstEventTxnId: 0,
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)

	allEvents := append(gapEvents, requestedEvents...)
	allEvents = append(allEvents, tailEvents...)
	for _, event := range allEvents {
		mockMutableState.EXPECT().AddReapplyCandidateEvent(&historyEventMatcher{expected: event}).
			Times(1)
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	sourceClusterName := "test-cluster"
	mockShard := historyi.NewMockShardContext(s.controller)
	taskId1 := int64(46)
	taskId2 := int64(47)
	taskId3 := int64(48)
	mockShard.EXPECT().GenerateTaskID().Return(taskId1, nil).Times(1)
	mockShard.EXPECT().GenerateTaskID().Return(taskId2, nil).Times(1)
	mockShard.EXPECT().GenerateTaskID().Return(taskId3, nil).Times(1)
	mockShard.EXPECT().GetRemoteAdminClient(sourceClusterName).Return(s.mockRemoteAdminClient, nil).AnyTimes()
	mockShard.EXPECT().GetShardID().Return(int32(0)).AnyTimes()
	mockShard.EXPECT().GetOwner().Return("test-shard-owner").AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler()).AnyTimes()
	mockShard.EXPECT().GetConfig().Return(s.mockShard.GetConfig()).AnyTimes()
	s.workflowStateReplicator.shardContext = mockShard
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	nsName := namespace.Name("test-namespace")
	mockMutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: nsName.String()},
		&persistencespb.NamespaceConfig{},
		"test-cluster",
	)).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadSize(gomock.Any()).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadCount(gomock.Any()).AnyTimes()
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      0,
		StartEventVersion: 0,
		EndEventId:        4,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{gapBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{1},
	}, nil)
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      4,
		StartEventVersion: 2,
		EndEventId:        7,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{tailBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{5},
	}, nil)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       true,
		BranchToken:       localVersionHistories.Histories[0].BranchToken,
		History:           gapBlobs,
		PrevTransactionID: 0,
		TransactionID:     taskId1,
		NodeID:            1,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistories.Histories[0].BranchToken,
		History:           blobs,
		PrevTransactionID: taskId1,
		TransactionID:     taskId2,
		NodeID:            4,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistories.Histories[0].BranchToken,
		History:           tailBlobs,
		PrevTransactionID: taskId2,
		TransactionID:     taskId3,
		NodeID:            5,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	_, err = s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		context.Background(),
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		sourceClusterName,
		mockWeCtx,
		mockMutableState,
		versionHistories,
		[]*commonpb.DataBlob{blobs},
		true, "")
	s.NoError(err)
	s.Equal(versionHistories.Histories[0].Items, mockMutableState.GetExecutionInfo().VersionHistories.Histories[0].Items)
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_WithGapAndTailEvents_NotConsecutive() {
	namespaceID := uuid.NewString()
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(30),
						Version: int64(2),
					},
				},
			},
		},
	}
	localVersionHistoryies := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken1"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(19),
						Version: int64(1),
					},
					{
						EventId: int64(20),
						Version: int64(2),
					},
				},
			},
			{
				BranchToken: []byte("branchToken2"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(20),
						Version: int64(1),
					},
				},
			},
		},
	}
	gapEvents := []*historypb.HistoryEvent{
		{EventId: 21, Version: 2}, {EventId: 22, Version: 2},
		{EventId: 23, Version: 2}, {EventId: 24, Version: 2},
	}
	requestedEvents := []*historypb.HistoryEvent{
		{EventId: 25, Version: 2}, {EventId: 26, Version: 2},
	}
	tailEvents := []*historypb.HistoryEvent{
		{EventId: 28, Version: 2},
		{EventId: 29, Version: 2}, {EventId: 30, Version: 2},
	}
	blobs, err := s.serializer.SerializeEvents(requestedEvents)
	s.NoError(err)
	gapBlobs, err := s.serializer.SerializeEvents(gapEvents)
	s.NoError(err)
	tailBlobs, err := s.serializer.SerializeEvents(tailEvents)
	s.NoError(err)
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories: localVersionHistoryies,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 13},
		},
		ExecutionStats: &persistencespb.ExecutionStats{
			HistorySize: 100,
		},
		LastFirstEventTxnId: 0,
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()

	allEvents := append(gapEvents, requestedEvents...)
	for _, event := range allEvents {
		mockMutableState.EXPECT().AddReapplyCandidateEvent(&historyEventMatcher{expected: event}).
			Times(1)
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	sourceClusterName := "test-cluster"
	mockShard := historyi.NewMockShardContext(s.controller)
	taskId1 := int64(46)
	taskId2 := int64(47)
	mockShard.EXPECT().GenerateTaskID().Return(taskId1, nil).Times(1)
	mockShard.EXPECT().GenerateTaskID().Return(taskId2, nil).Times(1)
	mockShard.EXPECT().GetRemoteAdminClient(sourceClusterName).Return(s.mockRemoteAdminClient, nil).AnyTimes()
	mockShard.EXPECT().GetShardID().Return(int32(0)).AnyTimes()
	mockShard.EXPECT().GetOwner().Return("test-shard-owner").AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler()).AnyTimes()
	mockShard.EXPECT().GetConfig().Return(s.mockShard.GetConfig()).AnyTimes()
	s.workflowStateReplicator.shardContext = mockShard
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	nsName := namespace.Name("test-namespace")
	mockMutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: nsName.String()},
		&persistencespb.NamespaceConfig{},
		"test-cluster",
	)).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadSize(gomock.Any()).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadCount(gomock.Any()).AnyTimes()
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      20,
		StartEventVersion: 2,
		EndEventId:        25,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{gapBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{21},
	}, nil)
	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId:       namespaceID,
		Execution:         &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID},
		StartEventId:      26,
		StartEventVersion: 2,
		EndEventId:        31,
		EndEventVersion:   2,
		MaximumPageSize:   1000,
		NextPageToken:     nil,
	}).Return(&adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{tailBlobs},
		VersionHistory: versionHistories.Histories[0],
		HistoryNodeIds: []int64{27},
	}, nil)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistoryies.Histories[0].BranchToken,
		History:           gapBlobs,
		PrevTransactionID: 0,
		TransactionID:     taskId1,
		NodeID:            21,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		IsNewBranch:       false,
		BranchToken:       localVersionHistoryies.Histories[0].BranchToken,
		History:           blobs,
		PrevTransactionID: taskId1,
		TransactionID:     taskId2,
		NodeID:            25,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)
	_, err = s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		context.Background(),
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		sourceClusterName,
		mockWeCtx,
		mockMutableState,
		versionHistories,
		[]*commonpb.DataBlob{blobs},
		false, "")
	s.ErrorIs(err, ErrEventSlicesNotConsecutive)
}

func (s *workflowReplicatorSuite) Test_handleFirstReplicationTask_WithSnapshot_Success() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		serialization.NewSerializer(),
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher

	namespaceID := uuid.NewString()
	versionHistories := versionhistory.NewVersionHistories(&historyspb.VersionHistory{})
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
			SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
				State: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:               s.workflowID,
						NamespaceId:              namespaceID,
						VersionHistories:         versionHistories,
						WorkflowExecutionTimeout: timestamp.DurationPtr(time.Hour),
						WorkflowRunTimeout:       timestamp.DurationPtr(time.Hour),
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:     s.runID,
						State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
						StartTime: timestamp.TimePtr(s.now),
					},
				},
			},
		},
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)

	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()

	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetWorkflowExecutionRawHistoryV2Response{},
		nil,
	).AnyTimes()

	mockTaskRefresher.EXPECT().Refresh(gomock.Any(), gomock.Any(), false).Return(nil)

	mockTransactionManager.EXPECT().CreateWorkflow(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		gomock.AssignableToTypeOf(&WorkflowImpl{}),
	).DoAndReturn(func(ctx context.Context, _ chasm.ArchetypeID, wf Workflow) error {
		localMutableState := wf.GetMutableState()
		s.Equal(s.workflowID, localMutableState.GetExecutionInfo().WorkflowId)
		s.Equal(s.runID, localMutableState.GetExecutionState().RunId)
		return nil
	})

	continueProcess, err := workflowStateReplicator.handleFirstReplicationTask(
		context.Background(),
		chasm.WorkflowArchetypeID,
		mockWeCtx,
		versionedTransitionArtifact,
		"test-cluster",
		nil,
	)
	s.NoError(err)
	s.False(continueProcess)
}

func (s *workflowReplicatorSuite) Test_handleFirstReplicationTask_WithMutation_Success() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		serialization.NewSerializer(),
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher

	namespaceID := uuid.NewString()
	versionHistories := versionhistory.NewVersionHistories(&historyspb.VersionHistory{})
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes{
			SyncWorkflowStateMutationAttributes: &replicationspb.SyncWorkflowStateMutationAttributes{
				StateMutation: &persistencespb.WorkflowMutableStateMutation{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:               s.workflowID,
						NamespaceId:              namespaceID,
						VersionHistories:         versionHistories,
						WorkflowExecutionTimeout: timestamp.DurationPtr(time.Hour),
						WorkflowRunTimeout:       timestamp.DurationPtr(time.Hour),
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:     s.runID,
						State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
						StartTime: timestamp.TimePtr(s.now),
					},
				},
			},
		},
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)

	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()

	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetWorkflowExecutionRawHistoryV2Response{},
		nil,
	).AnyTimes()

	mockTaskRefresher.EXPECT().Refresh(gomock.Any(), gomock.Any(), false).Return(nil)

	mockTransactionManager.EXPECT().CreateWorkflow(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		gomock.AssignableToTypeOf(&WorkflowImpl{}),
	).Return(nil)

	continueProcess, err := workflowStateReplicator.handleFirstReplicationTask(
		context.Background(),
		chasm.WorkflowArchetypeID,
		mockWeCtx,
		versionedTransitionArtifact,
		"test-cluster",
		nil,
	)
	s.NoError(err)
	s.False(continueProcess)
}

func (s *workflowReplicatorSuite) Test_handleFirstReplicationTask_InvalidArtifactType_Error() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		serialization.NewSerializer(),
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)

	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{}
	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)

	continueProcess, err := workflowStateReplicator.handleFirstReplicationTask(
		context.Background(),
		chasm.WorkflowArchetypeID,
		mockWeCtx,
		versionedTransitionArtifact,
		"test-cluster",
		nil,
	)
	s.Error(err)
	s.Contains(err.Error(), "unknown artifact type")
	s.False(continueProcess)
}

func (s *workflowReplicatorSuite) Test_handleFirstReplicationTask_CreateWorkflowFails_BranchCleanup() {
	workflowStateReplicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		nil,
		serialization.NewSerializer(),
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		testhooks.NewTestHooks(),
	)
	mockTransactionManager := NewMockTransactionManager(s.controller)
	mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
	workflowStateReplicator.transactionMgr = mockTransactionManager
	workflowStateReplicator.taskRefresher = mockTaskRefresher

	namespaceID := uuid.NewString()
	versionHistories := versionhistory.NewVersionHistories(&historyspb.VersionHistory{})
	versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
		StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
			SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
				State: &persistencespb.WorkflowMutableState{
					ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
						WorkflowId:               s.workflowID,
						NamespaceId:              namespaceID,
						VersionHistories:         versionHistories,
						WorkflowExecutionTimeout: timestamp.DurationPtr(time.Hour),
						WorkflowRunTimeout:       timestamp.DurationPtr(time.Hour),
					},
					ExecutionState: &persistencespb.WorkflowExecutionState{
						RunId:     s.runID,
						State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
						StartTime: timestamp.TimePtr(s.now),
					},
				},
			},
		},
	}

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)

	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()

	s.mockRemoteAdminClient.EXPECT().GetWorkflowExecutionRawHistoryV2(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetWorkflowExecutionRawHistoryV2Response{},
		nil,
	).AnyTimes()

	mockTaskRefresher.EXPECT().Refresh(gomock.Any(), gomock.Any(), false).Return(nil)

	expectedErr := serviceerror.NewInternal("create workflow failed")
	mockTransactionManager.EXPECT().CreateWorkflow(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		gomock.AssignableToTypeOf(&WorkflowImpl{}),
	).Return(expectedErr)

	continueProcess, err := workflowStateReplicator.handleFirstReplicationTask(
		context.Background(),
		chasm.WorkflowArchetypeID,
		mockWeCtx,
		versionedTransitionArtifact,
		"test-cluster",
		nil,
	)
	s.Error(err)
	s.Equal(expectedErr, err)
	s.False(continueProcess)
}

func (s *workflowReplicatorSuite) TestHandleFirstReplicationTaskDuplicateDeletesNewBranch() {
	testCases := []struct {
		name      string
		deleteErr error
	}{
		{name: "delete succeeds"},
		{name: "delete fails", deleteErr: serviceerror.NewUnavailable("delete failed")},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mockShard.GetConfig().EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
			eventCapture := &replicationEventCapture{}
			workflowStateReplicator := NewWorkflowStateReplicator(
				s.mockShard,
				s.mockWorkflowCache,
				nil,
				s.serializer,
				quotas.NoopRequestRateLimiter,
				s.logger,
				eventCapture,
				testhooks.NewTestHooks(),
			)
			mockTransactionManager := NewMockTransactionManager(s.controller)
			mockTaskRefresher := workflow.NewMockTaskRefresher(s.controller)
			workflowStateReplicator.transactionMgr = mockTransactionManager
			workflowStateReplicator.taskRefresher = mockTaskRefresher

			namespaceID := uuid.NewString()
			s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()
			firstBatch, err := s.serializer.SerializeEvents([]*historypb.HistoryEvent{{EventId: 1, Version: 2}})
			s.NoError(err)
			versionedTransitionArtifact := &replicationspb.VersionedTransitionArtifact{
				StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
					SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
						State: &persistencespb.WorkflowMutableState{
							ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
								WorkflowId:  s.workflowID,
								NamespaceId: namespaceID,
								VersionHistories: versionhistory.NewVersionHistories(versionhistory.NewVersionHistory(nil, []*historyspb.VersionHistoryItem{
									{EventId: 1, Version: 2},
								})),
								WorkflowExecutionTimeout: timestamp.DurationPtr(time.Hour),
								WorkflowRunTimeout:       timestamp.DurationPtr(time.Hour),
							},
							ExecutionState: &persistencespb.WorkflowExecutionState{
								RunId:     s.runID,
								State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
								Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
								StartTime: timestamp.TimePtr(s.now),
							},
						},
					},
				},
				EventBatches: []*commonpb.DataBlob{firstBatch},
				IsFirstSync:  true,
			}

			s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
				&persistencespb.NamespaceInfo{Name: "test-namespace"},
				nil,
				false,
				nil,
				int64(100),
			), nil).AnyTimes()
			var appendedBranchToken []byte
			s.mockExecutionManager.EXPECT().AppendRawHistoryNodes(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *persistence.AppendRawHistoryNodesRequest) (*persistence.AppendHistoryNodesResponse, error) {
					appendedBranchToken = req.BranchToken
					return &persistence.AppendHistoryNodesResponse{}, nil
				},
			)
			mockTaskRefresher.EXPECT().Refresh(gomock.Any(), gomock.Any(), false).Return(nil)
			mockTransactionManager.EXPECT().CreateWorkflow(
				gomock.Any(),
				chasm.WorkflowArchetypeID,
				gomock.AssignableToTypeOf(&WorkflowImpl{}),
			).Return(consts.ErrDuplicate)
			s.mockExecutionManager.EXPECT().DeleteHistoryBranch(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *persistence.DeleteHistoryBranchRequest) error {
					s.Equal(&persistence.DeleteHistoryBranchRequest{
						ShardID:     s.mockShard.GetShardID(),
						BranchToken: appendedBranchToken,
					}, req)
					return tc.deleteErr
				},
			)

			continueProcess, err := workflowStateReplicator.handleFirstReplicationTask(
				s.T().Context(),
				chasm.WorkflowArchetypeID,
				historyi.NewMockWorkflowContext(s.controller),
				versionedTransitionArtifact,
				"test-cluster",
				nil,
			)
			s.NoError(err)
			s.True(continueProcess)
			s.NotEmpty(appendedBranchToken)
			if tc.deleteErr == nil {
				s.Empty(eventCapture.records)
				return
			}
			s.Require().Len(eventCapture.records, 1)
			fields := make(map[string]attribute.Value)
			eventCapture.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
				fields[string(kv.Key)] = kv.Value
				return true
			})
			s.Equal(string(wideevents.ReplicationError), fields["phase"].AsString())
			var details map[string]any
			s.Require().NoError(json.Unmarshal([]byte(fields["details"].AsString()), &details))
			s.Equal(wideevents.ReplOperationHistoryBranchCleanup, details["operation"])
			s.Equal(tc.deleteErr.Error(), details["error"])
			s.Equal(base64.StdEncoding.EncodeToString(appendedBranchToken), details["branch_token"])
		})
	}
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_CreateNewBranch() {
	namespaceID := uuid.NewString()
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(30),
						Version: int64(1),
					},
				},
			},
		},
	}
	localVersionHistoryies := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken1"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(40),
						Version: int64(1),
					},
				},
			},
			{
				BranchToken: []byte("branchToken2"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(20),
						Version: int64(1),
					},
				},
			},
		},
	}

	// Tip of local-branchToken1, above the fork point.
	executionInfo := &persistencespb.WorkflowExecutionInfo{
		NamespaceId:      namespaceID,
		WorkflowId:       s.workflowID,
		VersionHistories: localVersionHistoryies,
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1, TransitionCount: 10},
			{NamespaceFailoverVersion: 2, TransitionCount: 13},
		},
		ExecutionStats: &persistencespb.ExecutionStats{
			HistorySize: 100,
		},
		LastFirstEventTxnId: 45,
	}
	mockMutableState := historyi.NewMockMutableState(s.controller)
	expectArchetype(s.controller, mockMutableState, chasm.WorkflowArchetypeID)
	mockMutableState.EXPECT().GetExecutionInfo().Return(executionInfo).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetNamespaceEntry().Return(nil).AnyTimes()
	// Initiated on the local branch after the fork point, so the source branch orphans it.
	mockMutableState.EXPECT().GetPendingChildExecutionInfos().Return(map[int64]*persistencespb.ChildExecutionInfo{
		35: {Version: 1},
	}).AnyTimes()
	sourceClusterName := "test-cluster"

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()
	forkedBranchToken := []byte("forked-branchToken")
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		ShardID:     s.mockShard.GetShardID(),
		BranchToken: forkedBranchToken,
		MinEventID:  1,
		MaxEventID:  31,
		PageSize:    defaultPageSize,
	}).Return(&persistence.ReadHistoryBranchByBatchResponse{
		TransactionIDs: []int64{12, 17},
	}, nil)
	s.mockExecutionManager.EXPECT().ForkHistoryBranch(gomock.Any(), &persistence.ForkHistoryBranchRequest{
		ForkBranchToken: localVersionHistoryies.Histories[0].BranchToken,
		ForkNodeID:      31,
		NamespaceID:     namespaceID,
		Info:            persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
		ShardID:         s.mockShard.GetShardID(),
		NewRunID:        s.runID,
	}).Return(&persistence.ForkHistoryBranchResponse{
		NewBranchToken: forkedBranchToken,
	}, nil)
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	ctx, collected := withTestConflictEvents(context.Background(), s.workflowStateReplicator.shardContext)
	newRunBranch, err := s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		sourceClusterName,
		mockWeCtx,
		mockMutableState,
		versionHistories,
		nil,
		false, "")
	s.NoError(err)

	s.Equal(forkedBranchToken, localVersionHistoryies.Histories[2].BranchToken)
	s.Equal(int32(2), localVersionHistoryies.CurrentVersionHistoryIndex)
	s.NotNil(newRunBranch)
	s.Equal(int64(17), executionInfo.LastFirstEventTxnId)

	s.Require().Len(collected.payloads, 2)
	requireConflictEvent(s.T(), collected.payloads[0], wideevents.ConflictResolutionPhaseBranchCreated, s.runID, map[string]any{
		"fork_event_id":                int64(30),
		"fork_version":                 int64(1),
		"branch_index":                 int32(2),
		"current_branch_last_event_id": int64(40),
	})
	requireConflictEvent(s.T(), collected.payloads[1], wideevents.ConflictResolutionPhaseBranchSwitched, s.runID, map[string]any{
		"from_branch_index":         int32(0),
		"to_branch_index":           int32(2),
		"new_branch":                true,
		"orphaned_children":         true,
		"fork_event_id":             int64(30),
		"from_branch_last_event_id": int64(40),
		"to_branch_last_event_id":   int64(30),
	})
}

// A lagging cluster backfills the source's events onto a branch extending its current one, then
// moves onto it. No local events are dropped, so no conflict event is recorded.
func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_SwitchToBackfilledBranch_NoEvent() {
	namespaceID := uuid.NewString()
	sourceVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{BranchToken: []byte("source-branchToken"), Items: []*historyspb.VersionHistoryItem{{EventId: 40, Version: 1}}},
		},
	}
	backfilledBranchToken := []byte("backfilled-branchToken")
	localVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{BranchToken: []byte("local-branchToken"), Items: []*historyspb.VersionHistoryItem{{EventId: 30, Version: 1}}},
			{BranchToken: backfilledBranchToken, Items: []*historyspb.VersionHistoryItem{{EventId: 40, Version: 1}}},
		},
	}
	executionInfo := &persistencespb.WorkflowExecutionInfo{
		NamespaceId:      namespaceID,
		WorkflowId:       s.workflowID,
		VersionHistories: localVersionHistories,
		ExecutionStats:   &persistencespb.ExecutionStats{HistorySize: 100},
	}
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetExecutionInfo().Return(executionInfo).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: s.runID}).AnyTimes()
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchByBatchResponse{
		TransactionIDs: []int64{12, 17},
	}, nil).AnyTimes()

	ctx, collected := withTestConflictEvents(context.Background(), s.workflowStateReplicator.shardContext)
	_, err := s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		"test-cluster",
		historyi.NewMockWorkflowContext(s.controller),
		mockMutableState,
		sourceVersionHistories,
		nil,
		false, "")
	s.NoError(err)
	s.Equal(int32(1), localVersionHistories.CurrentVersionHistoryIndex)
	s.Empty(collected.payloads)
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_CreateNewBranch_LinksToForkPoint() {
	// Local diverged after event 30, so 31-32 go on a new branch that should chain onto event 30's node.
	localVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken"),
				Items:       []*historyspb.VersionHistoryItem{{EventId: 40, Version: 1}},
			},
		},
	}
	sourceVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("source-branchToken"),
				Items:       []*historyspb.VersionHistoryItem{{EventId: 30, Version: 1}, {EventId: 32, Version: 2}},
			},
		},
	}
	forkedBranchToken := []byte("forked-branchToken")
	collected := s.testAppendAfterBranchChange(
		localVersionHistories,
		sourceVersionHistories,
		func(namespaceID string) {
			s.mockExecutionManager.EXPECT().ForkHistoryBranch(gomock.Any(), &persistence.ForkHistoryBranchRequest{
				ForkBranchToken: localVersionHistories.Histories[0].BranchToken,
				ForkNodeID:      31,
				NamespaceID:     namespaceID,
				Info:            persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
				ShardID:         0,
				NewRunID:        s.runID,
			}).Return(&persistence.ForkHistoryBranchResponse{NewBranchToken: forkedBranchToken}, nil)
		},
		forkedBranchToken,
		true,
		30,
	)
	s.Equal(int32(1), localVersionHistories.CurrentVersionHistoryIndex)

	// The switch describes the branch as committed: up to the source's tip, not the fork point.
	s.Require().Len(collected.payloads, 2)
	requireConflictEvent(s.T(), collected.payloads[1], wideevents.ConflictResolutionPhaseBranchSwitched, s.runID, map[string]any{
		"new_branch":                true,
		"fork_event_id":             int64(30),
		"fork_version":              int64(1),
		"from_branch_last_event_id": int64(40),
		"to_branch_last_event_id":   int64(32),
		"to_branch_last_version":    int64(2),
	})
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_SwitchToExistingBranch_LinksToItsTip() {
	// Replication switches to the second branch and appends 32, which should chain onto that branch's tip.
	localVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken1"),
				Items:       []*historyspb.VersionHistoryItem{{EventId: 40, Version: 1}},
			},
			{
				BranchToken: []byte("local-branchToken2"),
				Items:       []*historyspb.VersionHistoryItem{{EventId: 30, Version: 1}, {EventId: 31, Version: 2}},
			},
		},
	}
	sourceVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("source-branchToken"),
				Items:       []*historyspb.VersionHistoryItem{{EventId: 30, Version: 1}, {EventId: 32, Version: 2}},
			},
		},
	}
	collected := s.testAppendAfterBranchChange(
		localVersionHistories,
		sourceVersionHistories,
		func(string) {},
		localVersionHistories.Histories[1].BranchToken,
		false,
		31,
	)
	s.Equal(int32(1), localVersionHistories.CurrentVersionHistoryIndex)

	s.Require().Len(collected.payloads, 1)
	requireConflictEvent(s.T(), collected.payloads[0], wideevents.ConflictResolutionPhaseBranchSwitched, s.runID, map[string]any{
		"new_branch":              false,
		"fork_event_id":           int64(30),
		"to_branch_index":         int32(1),
		"to_branch_last_event_id": int64(32),
	})
}

// testAppendAfterBranchChange replicates events appendAfterEventID+1..32 onto a non-current branch and
// checks the appended node chains onto that branch.
func (s *workflowReplicatorSuite) testAppendAfterBranchChange(
	localVersionHistories *historyspb.VersionHistories,
	sourceVersionHistories *historyspb.VersionHistories,
	expectFork func(namespaceID string),
	appendBranchToken []byte,
	isNewBranch bool,
	appendAfterEventID int64,
) *conflictEvents {
	namespaceID := uuid.NewString()
	var appendEvents []*historypb.HistoryEvent
	for id := appendAfterEventID + 1; id <= 32; id++ {
		appendEvents = append(appendEvents, &historypb.HistoryEvent{EventId: id, Version: 2})
	}
	blob, err := s.serializer.SerializeEvents(appendEvents)
	s.NoError(err)

	// Tip of the current branch, which the append must not chain onto.
	executionInfo := &persistencespb.WorkflowExecutionInfo{
		NamespaceId:         namespaceID,
		WorkflowId:          s.workflowID,
		VersionHistories:    localVersionHistories,
		ExecutionStats:      &persistencespb.ExecutionStats{HistorySize: 100},
		LastFirstEventTxnId: 45,
	}
	mockMutableState := historyi.NewMockMutableState(s.controller)
	expectArchetype(s.controller, mockMutableState, chasm.WorkflowArchetypeID)
	mockMutableState.EXPECT().GetExecutionInfo().Return(executionInfo).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: s.runID}).AnyTimes()
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()
	mockMutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: "test-namespace"},
		&persistencespb.NamespaceConfig{},
		"test-cluster",
	)).AnyTimes()
	mockMutableState.EXPECT().GetPendingChildExecutionInfos().Return(nil).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadSize(gomock.Any()).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadCount(gomock.Any()).AnyTimes()
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	for _, event := range appendEvents {
		mockMutableState.EXPECT().AddReapplyCandidateEvent(&historyEventMatcher{expected: event}).Times(1)
	}

	mockShard := historyi.NewMockShardContext(s.controller)
	appendTxnID := int64(50)
	mockShard.EXPECT().GenerateTaskID().Return(appendTxnID, nil).Times(1)
	mockShard.EXPECT().GetShardID().Return(int32(0)).AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler()).AnyTimes()
	mockShard.EXPECT().GetConfig().Return(s.mockShard.GetConfig()).AnyTimes()
	mockShard.EXPECT().GetNamespaceRegistry().Return(s.mockNamespaceCache).AnyTimes()
	mockShard.EXPECT().GetClusterMetadata().Return(s.mockShard.GetClusterMetadata()).AnyTimes()
	mockShard.EXPECT().GetExecutionManager().Return(s.mockExecutionManager).AnyTimes()
	mockShard.EXPECT().ChasmRegistry().Return(s.mockShard.ChasmRegistry()).AnyTimes()
	s.workflowStateReplicator.shardContext = mockShard
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(namespace.Name("test-namespace"), nil).AnyTimes()

	expectFork(namespaceID)
	forkPointTxnID := int64(17)
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		ShardID:     0,
		BranchToken: appendBranchToken,
		MinEventID:  1,
		MaxEventID:  appendAfterEventID + 1,
		PageSize:    defaultPageSize,
	}).Return(&persistence.ReadHistoryBranchByBatchResponse{
		TransactionIDs: []int64{12, forkPointTxnID},
	}, nil)
	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), &persistence.AppendRawHistoryNodesRequest{
		ShardID:           0,
		IsNewBranch:       isNewBranch,
		BranchToken:       appendBranchToken,
		History:           blob,
		PrevTransactionID: forkPointTxnID,
		TransactionID:     appendTxnID,
		NodeID:            appendAfterEventID + 1,
		Info:              persistence.BuildHistoryGarbageCleanupInfo(namespaceID, s.workflowID, s.runID),
	}).Return(nil, nil).Times(1)

	ctx, collected := withTestConflictEvents(context.Background(), s.workflowStateReplicator.shardContext)
	_, err = s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		ctx,
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		"test-cluster",
		historyi.NewMockWorkflowContext(s.controller),
		mockMutableState,
		sourceVersionHistories,
		[]*commonpb.DataBlob{blob},
		false, "")
	s.NoError(err)
	s.Equal(appendTxnID, executionInfo.LastFirstEventTxnId)
	return collected
}

func (s *workflowReplicatorSuite) Test_bringLocalEventsUpToSourceCurrentBranch_ExternalPayloadStats() {
	// Test that the external payload stats are correctly updated when bringLocalEventsUpToSourceCurrentBranch is invoked
	namespaceID := uuid.NewString()
	versionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("branchToken"),
				Items: []*historyspb.VersionHistoryItem{
					{
						EventId: int64(2),
						Version: int64(1),
					},
				},
			},
		},
	}
	localVersionHistories := &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte("local-branchToken"),
			},
		},
	}

	historyEvents := []*historypb.HistoryEvent{
		{
			EventId:   1,
			Version:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					Input: &commonpb.Payloads{
						Payloads: []*commonpb.Payload{
							{
								Data: []byte("test"),
								ExternalPayloads: []*commonpb.Payload_ExternalPayloadDetails{
									{SizeBytes: 1024},
									{SizeBytes: 2048},
								},
							},
						},
					},
				},
			},
		},
		{
			EventId:   2,
			Version:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
				WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
			},
		},
	}

	serializer := serialization.NewSerializer()
	eventBlobs, err := serializer.SerializeEvents(historyEvents)
	s.NoError(err)

	executionStats := &persistencespb.ExecutionStats{
		HistorySize:          0,
		ExternalPayloadSize:  0,
		ExternalPayloadCount: 0,
	}
	mockMutableState := historyi.NewMockMutableState(s.controller)
	mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		VersionHistories:    localVersionHistories,
		ExecutionStats:      executionStats,
		LastFirstEventTxnId: 0,
	}).AnyTimes()
	mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: s.runID,
	}).AnyTimes()
	mockMutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(namespaceID, s.workflowID, s.runID)).AnyTimes()
	mockMutableState.EXPECT().SetHistoryBuilder(gomock.Any()).Times(1)
	mockMutableState.EXPECT().AddReapplyCandidateEvent(gomock.Any()).AnyTimes()

	mockWeCtx := historyi.NewMockWorkflowContext(s.controller)
	sourceClusterName := "test-cluster"

	nsName := namespace.Name("test-namespace")
	s.mockNamespaceCache.EXPECT().GetNamespaceName(namespace.ID(namespaceID)).Return(nsName, nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespace.ID(namespaceID)).Return(namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: nsName.String()},
		nil,
		false,
		nil,
		int64(100),
	), nil).AnyTimes()
	mockMutableState.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID, Name: nsName.String()},
		&persistencespb.NamespaceConfig{},
		"test-cluster",
	)).AnyTimes()
	mockMutableState.EXPECT().AddExternalPayloadSize(int64(1024 + 2048)).Times(1)
	mockMutableState.EXPECT().AddExternalPayloadCount(int64(2)).Times(1)

	mockShard := historyi.NewMockShardContext(s.controller)
	taskID := int64(100)
	mockShard.EXPECT().GenerateTaskID().Return(taskID, nil).Times(1)
	mockShard.EXPECT().GetRemoteAdminClient(sourceClusterName).Return(s.mockRemoteAdminClient, nil).AnyTimes()
	mockShard.EXPECT().GetShardID().Return(int32(0)).AnyTimes()
	mockShard.EXPECT().GetOwner().Return("test-shard-owner").AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(s.mockShard.GetMetricsHandler()).AnyTimes()
	mockShard.EXPECT().GetConfig().Return(s.mockShard.GetConfig()).AnyTimes()
	mockEventsCache := events.NewMockCache(s.controller)
	// Assert the key is shard-scoped; an unscoped key would be rejected by the cache.
	mockEventsCache.EXPECT().PutEvent(gomock.Cond(func(k events.EventKey) bool {
		return k.ShardUUID == "test-shard-owner"
	}), gomock.Any()).AnyTimes()
	mockShard.EXPECT().GetEventsCache().Return(mockEventsCache).AnyTimes()
	s.workflowStateReplicator.shardContext = mockShard

	mockShard.EXPECT().AppendRawHistoryEvents(gomock.Any(), gomock.Any()).Return(nil, nil).Times(1)

	_, err = s.workflowStateReplicator.bringLocalEventsUpToSourceCurrentBranch(
		context.Background(),
		namespace.ID(namespaceID),
		s.workflowID,
		s.runID,
		sourceClusterName,
		mockWeCtx,
		mockMutableState,
		versionHistories,
		[]*commonpb.DataBlob{eventBlobs},
		true, "")
	s.NoError(err)
}

func (s *workflowReplicatorSuite) TestApplySnapshotHistorySwitchKeepsParentVerification() {
	localInfo := &persistencespb.WorkflowExecutionInfo{
		VersionHistories: &historyspb.VersionHistories{
			Histories: []*historyspb.VersionHistory{
				versionhistory.NewVersionHistory([]byte("local"), []*historyspb.VersionHistoryItem{{EventId: 2, Version: 1}, {EventId: 5, Version: 2}}),
				versionhistory.NewVersionHistory([]byte("source"), []*historyspb.VersionHistoryItem{{EventId: 2, Version: 1}, {EventId: 5, Version: 3}}),
			},
		},
		TransitionHistory: []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 2, TransitionCount: 3}},
	}
	snapshot := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			VersionHistories:  versionhistory.NewVersionHistories(localInfo.VersionHistories.Histories[1]),
			TransitionHistory: []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 3, TransitionCount: 4}},
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{State: enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED},
	}
	mutableState := historyi.NewMockMutableState(s.controller)
	mutableState.EXPECT().GetExecutionInfo().Return(localInfo).AnyTimes()
	mutableState.EXPECT().GetExecutionState().Return(snapshot.ExecutionState)
	mutableState.EXPECT().IsWorkflow().Return(true)
	mutableState.EXPECT().SetHistoryBuilder(gomock.Any())
	mutableState.EXPECT().GetPendingChildIds().Return(nil)
	s.mockExecutionManager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).Return(
		&persistence.ReadHistoryBranchByBatchResponse{TransactionIDs: []int64{1}}, nil,
	)
	mutableState.EXPECT().ApplySnapshot(snapshot).DoAndReturn(func(*persistencespb.WorkflowMutableState) error {
		localHistory, err := versionhistory.GetCurrentVersionHistory(localInfo.VersionHistories)
		s.Require().NoError(err)
		s.True(versionhistory.IsEqualVersionHistoryItems(localHistory.Items, snapshot.ExecutionInfo.VersionHistories.Histories[0].Items))
		return nil
	})
	refresher := workflow.NewMockTaskRefresher(s.controller)
	refresher.EXPECT().Refresh(gomock.Any(), mutableState, false).Return(nil)
	transactionManager := NewMockTransactionManager(s.controller)
	transactionManager.EXPECT().UpdateWorkflow(gomock.Any(), true, chasm.WorkflowArchetypeID, gomock.Any(), nil).Return(nil)
	s.workflowStateReplicator.taskRefresher = refresher
	s.workflowStateReplicator.transactionMgr = transactionManager
	workflowContext := historyi.NewMockWorkflowContext(s.controller)
	s.Require().NoError(s.workflowStateReplicator.applySnapshotWhenWorkflowExist(
		s.T().Context(), tests.NamespaceID, s.workflowID, s.runID, chasm.WorkflowArchetypeID,
		workflowContext, wcache.NoopReleaseFn, mutableState, snapshot, nil, nil, "source",
	))
}
