package history

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	otellog "go.opentelemetry.io/otel/log"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/startworkflow"
	"go.temporal.io/server/service/history/api/workflowresend"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/callbacks"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/ndc"
	"go.temporal.io/server/service/history/notification"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/server/service/worker/workerdeployment"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	replacementEventCheckingShard struct {
		historyi.ShardContext
		checkLocksReleased func()
	}

	engine2Suite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions

		controller                  *gomock.Controller
		mockShard                   *shard.ContextTest
		mockTxProcessor             *queues.MockQueue
		mockTimerProcessor          *queues.MockQueue
		mockVisibilityProcessor     *queues.MockQueue
		mockArchivalProcessor       *queues.MockQueue
		mockMemoryScheduledQueue    *queues.MockQueue
		mockEventsCache             *events.MockCache
		mockNamespaceCache          *namespace.MockRegistry
		mockClusterMetadata         *cluster.MockMetadata
		mockVisibilityManager       *manager.MockVisibilityManager
		mockWorkflowStateReplicator *ndc.MockWorkflowStateReplicator
		parentChildEventCapture     *parentChildEventCapture

		workflowCache    wcache.Cache
		historyEngine    *historyEngineImpl
		mockExecutionMgr *persistence.MockExecutionManager
		resendScheduler  *workflowresend.BoundedWorkflowScheduler

		config        *configs.Config
		logger        *log.MockLogger
		errorMessages []string
		tv            *testvars.TestVars
	}
)

func (s *replacementEventCheckingShard) GetEventLogger() otellog.Logger {
	s.checkLocksReleased()
	return s.ShardContext.GetEventLogger()
}

// noopWorkerDeploymentClient is a minimal stub for workerdeployment.Client used in tests.
// Only SignalVersionReactivation is implemented since it's the only method referenced
// by the history engine as a function value.
type noopWorkerDeploymentClient struct{ workerdeployment.Client }

func (noopWorkerDeploymentClient) SignalVersionReactivation(context.Context, *namespace.Namespace, string, string, int64) error {
	return nil
}

func TestEngine2Suite(t *testing.T) {
	s := new(engine2Suite)
	suite.Run(t, s)
}

func (s *engine2Suite) SetupSuite() {}

func (s *engine2Suite) TearDownSuite() {}

func (s *engine2Suite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())

	s.controller = gomock.NewController(s.T())

	s.mockTxProcessor = queues.NewMockQueue(s.controller)
	s.mockTimerProcessor = queues.NewMockQueue(s.controller)
	s.mockVisibilityProcessor = queues.NewMockQueue(s.controller)
	s.mockArchivalProcessor = queues.NewMockQueue(s.controller)
	s.mockMemoryScheduledQueue = queues.NewMockQueue(s.controller)
	s.mockTxProcessor.EXPECT().Category().Return(tasks.CategoryTransfer).AnyTimes()
	s.mockTimerProcessor.EXPECT().Category().Return(tasks.CategoryTimer).AnyTimes()
	s.mockVisibilityProcessor.EXPECT().Category().Return(tasks.CategoryVisibility).AnyTimes()
	s.mockArchivalProcessor.EXPECT().Category().Return(tasks.CategoryArchival).AnyTimes()
	s.mockMemoryScheduledQueue.EXPECT().Category().Return(tasks.CategoryMemoryTimer).AnyTimes()
	s.mockTxProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockTimerProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockVisibilityProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockArchivalProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockMemoryScheduledQueue.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()

	s.config = tests.NewDynamicConfig()
	s.parentChildEventCapture = &parentChildEventCapture{}
	resendScheduler := workflowresend.NewBoundedWorkflowScheduler(
		func() int { return s.config.WorkflowResendHostMaxInFlight() },
		log.NewNoopLogger(),
		metrics.NoopMetricsHandler,
	)
	s.T().Cleanup(func() {
		resendScheduler.InitiateShutdown()
		resendScheduler.WaitShutdown()
	})
	s.resendScheduler = resendScheduler
	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		s.config,
		s.parentChildEventCapture,
	)
	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	mockShard.SetStateMachineRegistry(reg)

	s.mockShard = mockShard
	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockExecutionMgr = s.mockShard.Resource.ExecutionMgr
	s.mockClusterMetadata = s.mockShard.Resource.ClusterMetadata
	s.mockVisibilityManager = s.mockShard.Resource.VisibilityManager

	s.mockEventsCache = s.mockShard.MockEventsCache
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tests.ParentNamespaceID).Return(tests.GlobalParentNamespaceEntry, nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespace(tests.ChildNamespace).Return(tests.GlobalChildNamespaceEntry, nil).AnyTimes()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsVersionFromSameCluster(tests.Version, tests.Version).Return(true).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockVisibilityManager.EXPECT().GetIndexName().Return("").AnyTimes()
	s.mockVisibilityManager.EXPECT().
		ValidateCustomSearchAttributes(gomock.Any()).
		DoAndReturn(
			func(searchAttributes map[string]any) (map[string]any, error) {
				return searchAttributes, nil
			},
		).
		AnyTimes()
	s.workflowCache = wcache.NewHostLevelCache(s.mockShard.GetConfig(), s.mockShard.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{})
	s.logger = log.NewMockLogger(s.controller)
	s.logger.EXPECT().Debug(gomock.Any(), gomock.Any()).AnyTimes()
	s.logger.EXPECT().Info(gomock.Any(), gomock.Any()).AnyTimes()
	s.logger.EXPECT().Warn(gomock.Any(), gomock.Any()).AnyTimes()
	s.errorMessages = make([]string, 0)
	s.logger.EXPECT().Error(gomock.Any(), gomock.Any()).AnyTimes().Do(func(msg string, tags ...tag.Tag) {
		s.errorMessages = append(s.errorMessages, msg)
	})

	s.mockWorkflowStateReplicator = ndc.NewMockWorkflowStateReplicator(s.controller)

	h := &historyEngineImpl{
		currentClusterName:  s.mockShard.GetClusterMetadata().GetCurrentClusterName(),
		shardContext:        s.mockShard,
		clusterMetadata:     s.mockClusterMetadata,
		executionManager:    s.mockExecutionMgr,
		logger:              s.logger,
		throttledLogger:     s.logger,
		metricsHandler:      metrics.NoopMetricsHandler,
		tokenSerializer:     tasktoken.NewSerializer(),
		config:              s.config,
		timeSource:          s.mockShard.GetTimeSource(),
		eventNotifier:       events.NewNotifier(clock.NewRealTimeSource(), metrics.NoopMetricsHandler, func(namespace.ID, string) int32 { return 1 }),
		fastForwardNotifier: notification.NoopTimeSkippingFastForwardNotifier,
		queueProcessors: map[tasks.Category]queues.Queue{
			s.mockArchivalProcessor.Category():    s.mockArchivalProcessor,
			s.mockTxProcessor.Category():          s.mockTxProcessor,
			s.mockTimerProcessor.Category():       s.mockTimerProcessor,
			s.mockVisibilityProcessor.Category():  s.mockVisibilityProcessor,
			s.mockMemoryScheduledQueue.Category(): s.mockMemoryScheduledQueue,
		},
		searchAttributesValidator: searchattribute.NewValidator(
			searchattribute.NewTestProvider(),
			s.mockShard.Resource.SearchAttributesMapperProvider,
			s.config.SearchAttributesNumberOfKeysLimit,
			s.config.SearchAttributesSizeOfValueLimit,
			s.config.SearchAttributesTotalSizeLimit,
			s.mockVisibilityManager,
			dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			metrics.NoopMetricsHandler,
			log.NewNoopLogger(),
		),
		workflowConsistencyChecker: api.NewWorkflowConsistencyChecker(mockShard, s.workflowCache),
		workflowResendScheduler:    s.resendScheduler,
		persistenceVisibilityMgr:   s.mockVisibilityManager,
		nDCWorkflowStateReplicator: s.mockWorkflowStateReplicator,
		workerDeploymentClient:     noopWorkerDeploymentClient{},
	}
	s.mockShard.SetEngineForTesting(h)

	s.historyEngine = h

	s.tv = testvars.New(s.T()).WithNamespaceID(tests.NamespaceID)
	s.tv = s.tv.WithRunID(s.tv.Any().RunID())
}

func (s *engine2Suite) SetupSubTest() {
	s.SetupTest()
}

func (s *engine2Suite) TearDownTest() {
	s.resendScheduler.InitiateShutdown()
	s.resendScheduler.WaitShutdown()
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *engine2Suite) TearDownSubTest() {
	s.TearDownTest()
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedSuccessStickyEnabled() {
	fakeHistory := []*historypb.HistoryEvent{
		{
			EventId:   int64(1),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		},
		{
			EventId:   int64(2),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					SearchAttributes: &commonpb.SearchAttributes{
						IndexedFields: map[string]*commonpb.Payload{
							"Keyword01":             sadefs.MustEncodeValue("random-keyword", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							"TemporalChangeVersion": sadefs.MustEncodeValue("random-data", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
					},
				},
			},
		},
		{
			EventId:   int64(3),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		},
	}

	s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchResponse{
		HistoryEvents: fakeHistory,
		NextPageToken: []byte{},
		Size:          1,
	}, nil)
	s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).Return(searchattribute.TestNameTypeMap(), nil)
	s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().GetMapper(tests.Namespace).
		Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil).AnyTimes()

	namespaceID := tests.NamespaceID
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	stickyTl := "stickyTaskQueue"
	identity := "testIdentity"

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		we.GetWorkflowId(), we.GetRunId(), log.NewTestLogger())
	executionInfo := ms.GetExecutionInfo()
	executionInfo.LastUpdateTime = timestamp.TimeNowPtrUtc()
	executionInfo.StickyTaskQueue = stickyTl

	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wt := addWorkflowTaskScheduledEvent(ms)

	wfMs := workflow.TestCloneToProto(context.Background(), ms)

	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	request := historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: we,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: stickyTl,
			},
			Identity: identity,
		},
	}

	expectedResponse := historyservice.RecordWorkflowTaskStartedResponseWithRawHistory{}
	expectedResponse.WorkflowType = ms.GetWorkflowType()
	executionInfo = ms.GetExecutionInfo()
	if executionInfo.LastCompletedWorkflowTaskStartedEventId != common.EmptyEventID {
		expectedResponse.PreviousStartedEventId = executionInfo.LastCompletedWorkflowTaskStartedEventId
	}
	expectedResponse.Version = tests.GlobalNamespaceEntry.FailoverVersion(we.WorkflowId)
	expectedResponse.ScheduledEventId = wt.ScheduledEventID
	expectedResponse.ScheduledTime = timestamppb.New(wt.ScheduledTime)
	expectedResponse.StartedEventId = wt.ScheduledEventID + 1
	expectedResponse.StickyExecutionEnabled = true
	expectedResponse.NextEventId = ms.GetNextEventID() + 1
	expectedResponse.Attempt = wt.Attempt
	expectedResponse.WorkflowExecutionTaskQueue = &taskqueuepb.TaskQueue{
		Name: executionInfo.TaskQueue,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	currentBranchTokken, err := ms.GetCurrentBranchToken()
	s.NoError(err)
	expectedResponse.BranchToken = currentBranchTokken
	expectedResponse.History = &historypb.History{Events: fakeHistory}
	expectedResponse.NextPageToken = nil

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &request)
	s.Nil(err)
	s.NotNil(response)
	s.True(response.StartedTime.AsTime().After(expectedResponse.ScheduledTime.AsTime()))
	expectedResponse.StartedTime = response.StartedTime
	s.NotNil(response.Clock)
	expectedResponse.Clock = response.Clock
	s.Equal(&expectedResponse, response)
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedSuccessStickyEnabled_WithInternalRawHistory() {
	s.config.SendRawHistoryBetweenInternalServices = func() bool { return true }
	serializer := serialization.NewSerializer()
	fakeHistory := []*historypb.HistoryEvent{
		{
			EventId:   int64(1),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		},
		{
			EventId:   int64(2),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					SearchAttributes: &commonpb.SearchAttributes{
						IndexedFields: map[string]*commonpb.Payload{
							"Keyword01":             sadefs.MustEncodeValue("random-keyword", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							"TemporalChangeVersion": sadefs.MustEncodeValue("random-data", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
					},
				},
			},
		},
		{
			EventId:   int64(3),
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		},
	}
	historyBlob, err := serializer.SerializeEvents(fakeHistory)
	s.NoError(err)

	s.mockExecutionMgr.EXPECT().ReadRawHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadRawHistoryBranchResponse{
		HistoryEventBlobs: []*commonpb.DataBlob{
			{
				EncodingType: enumspb.ENCODING_TYPE_PROTO3,
				Data:         historyBlob.Data,
			},
		},
		NextPageToken: []byte{},
		Size:          1,
	}, nil)

	namespaceID := tests.NamespaceID
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	stickyTl := "stickyTaskQueue"
	identity := "testIdentity"

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		we.GetWorkflowId(), we.GetRunId(), log.NewTestLogger())
	executionInfo := ms.GetExecutionInfo()
	executionInfo.LastUpdateTime = timestamp.TimeNowPtrUtc()
	executionInfo.StickyTaskQueue = stickyTl

	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wt := addWorkflowTaskScheduledEvent(ms)

	wfMs := workflow.TestCloneToProto(context.Background(), ms)

	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	request := historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: we,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: stickyTl,
			},
			Identity: identity,
		},
	}

	expectedResponse := historyservice.RecordWorkflowTaskStartedResponseWithRawHistory{}
	expectedResponse.WorkflowType = ms.GetWorkflowType()
	executionInfo = ms.GetExecutionInfo()
	if executionInfo.LastCompletedWorkflowTaskStartedEventId != common.EmptyEventID {
		expectedResponse.PreviousStartedEventId = executionInfo.LastCompletedWorkflowTaskStartedEventId
	}
	expectedResponse.Version = tests.GlobalNamespaceEntry.FailoverVersion(we.WorkflowId)
	expectedResponse.ScheduledEventId = wt.ScheduledEventID
	expectedResponse.ScheduledTime = timestamppb.New(wt.ScheduledTime)
	expectedResponse.StartedEventId = wt.ScheduledEventID + 1
	expectedResponse.StickyExecutionEnabled = true
	expectedResponse.NextEventId = ms.GetNextEventID() + 1
	expectedResponse.Attempt = wt.Attempt
	expectedResponse.WorkflowExecutionTaskQueue = &taskqueuepb.TaskQueue{
		Name: executionInfo.TaskQueue,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	currentBranchTokken, err := ms.GetCurrentBranchToken()
	s.NoError(err)
	expectedResponse.BranchToken = currentBranchTokken
	expectedResponse.RawHistory = [][]byte{historyBlob.Data}
	expectedResponse.NextPageToken = nil

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &request)
	s.Nil(err)
	s.NotNil(response)
	s.True(response.StartedTime.AsTime().After(expectedResponse.ScheduledTime.AsTime()))
	expectedResponse.StartedTime = response.StartedTime
	s.NotNil(response.Clock)
	expectedResponse.Clock = response.Clock
	s.Equal(&expectedResponse, response)
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedIfNoExecution() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})
	s.Nil(response)
	s.NotNil(err)
	s.IsType(&serviceerror.NotFound{}, err)
}

func (s *engine2Suite) TestRecordWorkflowTaskStarted_NoMessages() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	tl := "testTaskQueue"
	identity := "testIdentity"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, false, false)
	// Use UpdateCurrentVersion explicitly here,
	// because there is no call to CloseTransactionAsSnapshot,
	// because it converts speculative WT to normal, but WT needs to be speculative for this test.
	err := ms.UpdateCurrentVersion(tests.GlobalNamespaceEntry.FailoverVersion(workflowExecution.GetWorkflowId()), true)
	s.NoError(err)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			wfMs := ms.CloneToProto()
			gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
			return gwmsResponse, nil
		},
	)

	wt, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	s.NotNil(wt)

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  wt.ScheduledEventID,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})

	s.Nil(response)
	s.Error(err)
	s.IsType(&serviceerror.NotFound{}, err, err.Error())
	s.EqualError(err, "No messages for speculative workflow task.")
}

func (s *engine2Suite) TestRecordWorkflowTaskStarted_DirtySpeculativeWorkflowTask() {
	for _, tc := range []struct {
		name          string
		singleSession bool
	}{
		{name: "initial build ID"},
		{name: "initial session binding", singleSession: true},
	} {
		s.Run(tc.name, func() {
			const (
				taskQueue = "testTaskQueue"
				identity  = "testIdentity"
				updateID  = "update-id"
				buildID   = "1.0.0"
			)
			workflowExecution := &commonpb.WorkflowExecution{
				WorkflowId: "wId",
				RunId:      tests.RunID,
			}

			s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, tests.Version).
				Return(cluster.TestCurrentClusterName).AnyTimes()
			ms := s.createExecutionStartedState(workflowExecution, taskQueue, identity, false, false)
			// Failover must not independently force persistence of the speculative task.
			err := ms.UpdateCurrentVersion(tests.GlobalNamespaceEntry.FailoverVersion(workflowExecution.GetWorkflowId()), true)
			s.NoError(err)

			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)},
				nil,
			)
			// Capture the write made by RecordWorkflowTaskStarted. If the handler incorrectly returns Noop,
			// this expected persistence call is never made and the test fails.
			var persistedExecutionInfo *persistencespb.WorkflowExecutionInfo
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					persistedExecutionInfo = request.UpdateWorkflowMutation.ExecutionInfo
					return tests.UpdateWorkflowExecutionResponse, nil
				},
			)
			s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(
				&persistence.ReadHistoryBranchResponse{},
				nil,
			)
			s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).
				Return(searchattribute.TestNameTypeMap(), nil)
			s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().GetMapper(tests.Namespace).
				Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil).AnyTimes()

			// Admit an Update and schedule the speculative Workflow Task that will carry it to the worker.
			wfCtx, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
				metrics.AddMetricsContext(context.Background()),
				s.mockShard,
				tests.NamespaceID,
				workflowExecution,
				locks.PriorityHigh,
			)
			s.NoError(err)
			loadedMS, err := wfCtx.LoadMutableState(context.Background(), s.mockShard)
			s.NoError(err)
			upd, _, err := wfCtx.UpdateRegistry(context.Background()).FindOrCreate(context.Background(), updateID)
			s.NoError(err)
			s.NoError(upd.Admit(
				&updatepb.Request{
					Meta:  &updatepb.Meta{UpdateId: updateID},
					Input: &updatepb.Input{Name: "update"},
				},
				workflow.WithEffects(effect.Immediate(context.Background()), loadedMS),
			))
			wft, err := loadedMS.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
			s.NoError(err)
			s.False(loadedMS.IsDirty())
			release(nil)

			pollRequest := &workflowservice.PollWorkflowTaskQueueRequest{
				TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue}, Identity: identity,
			}
			if tc.singleSession {
				pollRequest.SessionOptions = &sessionpb.WorkerSessionOptions{
					Admission: &sessionpb.WorkerSessionOptions_SingleSession{
						SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "S"},
					},
				}
				pollRequest.WorkerInstanceKey = "worker-s-instance"
			} else {
				//nolint:staticcheck // SA1019: required to exercise old Build ID-based versioning.
				pollRequest.WorkerVersionCapabilities = &commonpb.WorkerVersionCapabilities{UseVersioning: true, BuildId: buildID}
			}
			response, err := s.historyEngine.RecordWorkflowTaskStarted(
				metrics.AddMetricsContext(context.Background()),
				&historyservice.RecordWorkflowTaskStartedRequest{
					NamespaceId:       tests.NamespaceID.String(),
					WorkflowExecution: workflowExecution,
					ScheduledEventId:  wft.ScheduledEventID,
					RequestId:         "request-id",
					PollRequest:       pollRequest,
				},
			)
			s.NoError(err)
			s.NotNil(response)
			// Transaction close must use the existing conversion path and persist the task as normal.
			s.Require().NotNil(persistedExecutionInfo)
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, persistedExecutionInfo.GetWorkflowTaskType())
			s.Equal(taskQueue, persistedExecutionInfo.GetTaskQueue())
			s.Equal(response.GetStartedEventId(), persistedExecutionInfo.GetWorkflowTaskStartedEventId())
			if tc.singleSession {
				s.True(persistedExecutionInfo.GetSessionState().GetExclusiveWorker())
				s.Equal("S", persistedExecutionInfo.GetStickyTaskQueue())
				s.Empty(persistedExecutionInfo.GetAssignedBuildId())
			} else {
				s.Equal(buildID, persistedExecutionInfo.GetAssignedBuildId())
			}
		})
	}
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedIfGetExecutionFailed() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, errors.New("FAILED"))

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})
	s.Nil(response)
	s.NotNil(err)
	s.EqualError(err, "FAILED")
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedIfTaskAlreadyStarted() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, true)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})
	s.Nil(response)
	s.NotNil(err)
	s.IsType(&serviceerrors.TaskAlreadyStarted{}, err)
	s.logger.Error("RecordWorkflowTaskStarted failed with", tag.Error(err))
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedIfTaskAlreadyCompleted() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, true)
	addWorkflowTaskCompletedEvent(&s.Suite, ms, int64(2), int64(3), identity)

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})
	s.Nil(response)
	s.NotNil(err)
	s.IsType(&serviceerror.NotFound{}, err)
	s.logger.Error("RecordWorkflowTaskStarted failed with", tag.Error(err))
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedConflictOnUpdate() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	tl := "testTaskQueue"
	identity := "testIdentity"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, false)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &persistence.ConditionFailedError{})

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})

	s.NotNil(err)
	s.Nil(response)
	s.Equal(&persistence.ConditionFailedError{}, err)
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedSuccess() {
	for _, name := range []string{"ordinary", "acquire", "replacement"} {
		exclusiveWorker := name != "ordinary"
		s.Run(name, func() {
			fakeHistory := []*historypb.HistoryEvent{
				{
					EventId:   int64(1),
					EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
				},
				{
					EventId:   int64(2),
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
						WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
							SearchAttributes: &commonpb.SearchAttributes{
								IndexedFields: map[string]*commonpb.Payload{
									"Keyword01":             sadefs.MustEncodeValue("random-keyword", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
									"TemporalChangeVersion": sadefs.MustEncodeValue("random-data", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
								},
							},
						},
					},
				},
				{
					EventId:   int64(3),
					EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
				},
			}

			historyReads := 1
			if exclusiveWorker {
				historyReads++
			}
			s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchResponse{
				HistoryEvents: fakeHistory,
				NextPageToken: []byte{},
				Size:          1,
			}, nil).Times(historyReads)
			s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).Return(searchattribute.TestNameTypeMap(), nil).Times(historyReads)
			s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().GetMapper(tests.Namespace).
				Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil).AnyTimes()

			namespaceID := tests.NamespaceID
			workflowExecution := &commonpb.WorkflowExecution{
				WorkflowId: "wId",
				RunId:      tests.RunID,
			}

			tl := "testTaskQueue"
			identity := "testIdentity"

			ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, false)
			if name == "replacement" {
				s.Require().NoError(ms.BindExclusiveWorker("S"))
			}
			wfMs := workflow.TestCloneToProto(context.Background(), ms)
			gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
				info := request.UpdateWorkflowMutation.ExecutionInfo
				s.Equal(exclusiveWorker, info.GetSessionState().GetExclusiveWorker())
				s.Equal(tl, info.GetTaskQueue())
				s.Equal(int64(3), info.GetWorkflowTaskStartedEventId())
				if exclusiveWorker {
					s.Equal("S", info.GetStickyTaskQueue())
				}
				return tests.UpdateWorkflowExecutionResponse, nil
			})

			// load mutable state such that it already exists in memory when respond workflow task is called
			// this enables us to set query registry on it
			ctx, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
				metrics.AddMetricsContext(context.Background()),
				s.mockShard,
				tests.NamespaceID,
				workflowExecution,
				locks.PriorityHigh,
			)
			s.NoError(err)
			loadedMS, err := ctx.LoadMutableState(context.Background(), s.mockShard)
			s.NoError(err)
			qr := workflow.NewQueryRegistry()
			id1, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
			id2, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
			id3, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
			loadedMS.(*workflow.MutableStateImpl).QueryRegistry = qr
			release(nil)

			var sessionOptions *sessionpb.WorkerSessionOptions
			if exclusiveWorker {
				sessionOptions = &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "S"}}}
			}
			request := &historyservice.RecordWorkflowTaskStartedRequest{
				NamespaceId:       namespaceID.String(),
				WorkflowExecution: workflowExecution,
				ScheduledEventId:  2,
				RequestId:         "reqId",
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue: &taskqueuepb.TaskQueue{
						Name: tl,
					},
					Identity:       identity,
					SessionOptions: sessionOptions,
				},
			}
			if name == "replacement" {
				request.PollRequest.TaskQueue = &taskqueuepb.TaskQueue{Name: "S", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
				request.PollRequest.Identity = "replacement-process"
			}
			response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), request)

			s.NoError(err)
			s.NotNil(response)
			s.Equal("wType", response.GetWorkflowType().GetName())
			s.Zero(response.GetPreviousStartedEventId())
			s.Equal(int64(3), response.GetStartedEventId())
			expectedQueryMap := map[string]*querypb.WorkflowQuery{
				id1: {},
				id2: {},
				id3: {},
			}
			s.Equal(expectedQueryMap, response.GetQueries())
			if exclusiveWorker {
				s.True(response.GetStickyExecutionEnabled())
				s.True(loadedMS.GetExecutionInfo().GetSessionState().GetExclusiveWorker())
				s.Equal("S", loadedMS.CurrentTaskQueue().GetName())
				retry := common.CloneProto(request)
				retry.PollRequest.Identity = "retry-process"
				retryResponse, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), retry)
				s.Require().NoError(err)
				s.Equal(response.GetStartedEventId(), retryResponse.GetStartedEventId())
				s.True(retryResponse.GetStickyExecutionEnabled())
			}
		})
	}
}

func (s *engine2Suite) TestRecordWorkflowTaskStartedSuccessWithInternalRawHistory() {
	s.config.SendRawHistoryBetweenInternalServices = func() bool { return true }
	fakeHistory := historypb.History{
		Events: []*historypb.HistoryEvent{
			{
				EventId:   int64(1),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			},
			{
				EventId:   int64(2),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
						SearchAttributes: &commonpb.SearchAttributes{
							IndexedFields: map[string]*commonpb.Payload{
								"Keyword01":             sadefs.MustEncodeValue("random-keyword", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
								"TemporalChangeVersion": sadefs.MustEncodeValue("random-data", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							},
						},
					},
				},
			},
			{
				EventId:   int64(3),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
			},
		},
	}
	historyBlob, err := fakeHistory.Marshal()
	s.NoError(err)

	s.mockExecutionMgr.EXPECT().ReadRawHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadRawHistoryBranchResponse{
		HistoryEventBlobs: []*commonpb.DataBlob{
			{
				EncodingType: enumspb.ENCODING_TYPE_PROTO3,
				Data:         historyBlob,
			},
		},
		NextPageToken: []byte{},
		Size:          1,
	}, nil)

	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	tl := "testTaskQueue"
	identity := "testIdentity"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, false)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	// load mutable state such that it already exists in memory when respond workflow task is called
	// this enables us to set query registry on it
	ctx, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tests.NamespaceID,
		workflowExecution,
		locks.PriorityHigh,
	)
	s.NoError(err)
	loadedMS, err := ctx.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	qr := workflow.NewQueryRegistry()
	id1, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
	id2, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
	id3, _ := qr.BufferQuery(&querypb.WorkflowQuery{})
	loadedMS.(*workflow.MutableStateImpl).QueryRegistry = qr
	release(nil)

	response, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  2,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})

	s.Nil(err)
	s.NotNil(response)
	s.Equal("wType", response.WorkflowType.Name)
	s.True(response.PreviousStartedEventId == 0)
	s.Equal(int64(3), response.StartedEventId)
	expectedQueryMap := map[string]*querypb.WorkflowQuery{
		id1: {},
		id2: {},
		id3: {},
	}
	s.Equal(expectedQueryMap, response.Queries)
}

func (s *engine2Suite) TestRecordActivityTaskStartedIfNoExecution() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))

	response, err := s.historyEngine.RecordActivityTaskStarted(
		metrics.AddMetricsContext(context.Background()),
		&historyservice.RecordActivityTaskStartedRequest{
			NamespaceId:       namespaceID.String(),
			WorkflowExecution: workflowExecution,
			ScheduledEventId:  5,
			RequestId:         "reqId",
			PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: tl,
				},
				Identity: identity,
			},
		},
	)
	if err != nil {
		s.logger.Error("Unexpected Error", tag.Error(err))
	}
	s.Nil(response)
	s.NotNil(err)
	s.IsType(&serviceerror.NotFound{}, err)
}

func (s *engine2Suite) TestRecordActivityTaskStartedSuccess() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	activityID := "activity1_id"
	activityType := "activity_type1"
	activityInput := payloads.EncodeString("input1")

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, true)
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, int64(2), int64(3), identity)
	scheduledEvent, _ := addActivityTaskScheduledEvent(ms, workflowTaskCompletedEvent.EventId, activityID, activityType, tl, activityInput, 100*time.Second, 10*time.Second, 1*time.Second, 5*time.Second)

	ms1 := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)
	var updatedWorkflowMutation persistence.WorkflowMutation
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			updatedWorkflowMutation = request.UpdateWorkflowMutation
			return tests.UpdateWorkflowExecutionResponse, nil
		},
	)

	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		events.EventKey{
			NamespaceID: namespaceID,
			WorkflowID:  workflowExecution.GetWorkflowId(),
			RunID:       workflowExecution.GetRunId(),
			EventID:     scheduledEvent.GetEventId(),
			Version:     0,
			ShardUUID:   s.mockShard.GetOwner(),
		},
		workflowTaskCompletedEvent.GetEventId(),
		gomock.Any(),
	).Return(scheduledEvent, nil)
	limiters := []*taskqueuespb.LimiterRef{{LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY, Key: "limiter-1"}}
	response, err := s.historyEngine.RecordActivityTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordActivityTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  5,
		RequestId:         "reqId",
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
		Limiters: limiters,
	})
	s.Nil(err)
	s.NotNil(response)
	s.Equal(scheduledEvent, response.ScheduledEvent)
	s.NotNil(response.Clock, "Clock must be set for shard staleness check")
	s.ProtoElementsMatch(limiters, updatedWorkflowMutation.UpsertActivityInfos[scheduledEvent.GetEventId()].Limiters)
}

/*
TestRecordActivityTaskStartedKeepsSessionBinding tests that an activity start never changes a workflow's binding:
 1. The workflow is bound to worker X and has a pending workflow task and a second pending session activity.
 2. A worker starts the first activity from some queue.
 3. A session activity starts only from X's sticky queue; started anywhere else it is rejected as obsolete, so
    Matching drops that copy. Either way the binding stays on X and nothing is rescheduled.
*/
func (s *engine2Suite) TestRecordActivityTaskStartedKeepsSessionBinding() {
	multiSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
		MultiSession: &sessionpb.MultiSessionOptions{},
	}}
	for _, tc := range []struct {
		name            string
		sessionActivity bool
		pollQueue       string
		options         *sessionpb.WorkerSessionOptions
		instanceKey     string
		wantRejected    bool
	}{
		{name: "bound worker starts it from its sticky queue", sessionActivity: true, pollQueue: "worker-x-sticky",
			options: multiSession, instanceKey: "worker-x-sticky"},
		// Backstop: only an older server version puts a session activity on the normal queue.
		{name: "copy on the normal queue is rejected for a multi-session worker", sessionActivity: true, pollQueue: "testTaskQueue",
			options: multiSession, instanceKey: "worker-y-sticky", wantRejected: true},
		{name: "copy on the normal queue is rejected for a worker without session options", sessionActivity: true, pollQueue: "testTaskQueue",
			wantRejected: true},
		{name: "non-session activity starts anywhere", pollQueue: "testTaskQueue", options: multiSession,
			instanceKey: "worker-y-sticky"},
	} {
		s.Run(tc.name, func() {
			we := &commonpb.WorkflowExecution{WorkflowId: "wId-" + tc.name, RunId: tests.RunID}
			tl := "testTaskQueue"
			ms := s.createExecutionStartedState(we, tl, "identity", true, true)
			completedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, int64(2), int64(3), "identity")
			scheduledEvent, started := addActivityTaskScheduledEvent(ms, completedEvent.EventId, "started-activity", "activity_type", tl, payloads.EncodeString("input"), 100*time.Second, 10*time.Second, 1*time.Second, 5*time.Second)
			_, pending := addActivityTaskScheduledEvent(ms, completedEvent.EventId, "pending-activity", "activity_type", tl, payloads.EncodeString("input"), 100*time.Second, 10*time.Second, 1*time.Second, 5*time.Second)
			inSession := &persistencespb.ActivitySessionState{Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
			if tc.sessionActivity {
				started.SessionState = inSession
			}
			pending.SessionState = inSession
			ms.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
			ms.GetExecutionInfo().StickyTaskQueue = "worker-x-sticky"
			addWorkflowTaskScheduledEvent(ms)

			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil)
			s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(scheduledEvent, nil).AnyTimes()
			var mutation *persistence.WorkflowMutation
			if !tc.wantRejected {
				s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
						mutation = &request.UpdateWorkflowMutation
						return tests.UpdateWorkflowExecutionResponse, nil
					})
			}

			_, err := s.historyEngine.RecordActivityTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordActivityTaskStartedRequest{
				NamespaceId:       tests.NamespaceID.String(),
				WorkflowExecution: we,
				ScheduledEventId:  scheduledEvent.GetEventId(),
				RequestId:         "reqId",
				PollRequest: &workflowservice.PollActivityTaskQueueRequest{
					TaskQueue: &taskqueuepb.TaskQueue{Name: tc.pollQueue}, Identity: "worker", SessionOptions: tc.options, WorkerInstanceKey: tc.instanceKey,
				},
			})

			if tc.wantRejected {
				s.Require().ErrorAs(err, new(*serviceerrors.ObsoleteMatchingTask))
				return
			}
			s.Require().NoError(err)
			s.Require().NotNil(mutation)
			s.Equal("worker-x-sticky", mutation.ExecutionInfo.GetStickyTaskQueue())
			s.NotNil(mutation.ExecutionInfo.GetSessionState())
			for _, task := range mutation.Tasks[tasks.CategoryTransfer] {
				switch task.(type) {
				case *tasks.WorkflowTask, *tasks.ActivityTask:
					s.Failf("unexpected reschedule", "%T", task)
				default:
				}
			}
		})
	}
}

func (s *engine2Suite) TestRecordActivityTaskStartedDuplicateRequest() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	activityID := "activity1_id"
	activityType := "activity_type1"
	activityInput := payloads.EncodeString("input1")

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, true)
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, int64(2), int64(3), identity)
	scheduledEvent, _ := addActivityTaskScheduledEvent(ms, workflowTaskCompletedEvent.EventId, activityID, activityType, tl, activityInput, 100*time.Second, 10*time.Second, 1*time.Second, 5*time.Second)

	// Start the activity so it has StartedEventId set.
	addActivityTaskStartedEvent(ms, scheduledEvent.GetEventId(), identity)

	ms1 := workflow.TestCloneToProto(context.Background(), ms)

	// Simulate what the API layer does on first start: store StartedClock in ActivityInfo.
	// Set it on the proto directly (after cloning) to avoid dirtying mutable state,
	// since the duplicate request path should not write back to persistence.
	for _, ai := range ms1.ActivityInfos {
		ai.StartedClock = &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 42}
	}

	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		events.EventKey{
			NamespaceID: namespaceID,
			WorkflowID:  workflowExecution.GetWorkflowId(),
			RunID:       workflowExecution.GetRunId(),
			EventID:     scheduledEvent.GetEventId(),
			Version:     0,
			ShardUUID:   s.mockShard.GetOwner(),
		},
		workflowTaskCompletedEvent.GetEventId(),
		gomock.Any(),
	).Return(scheduledEvent, nil)

	// Send the same RequestId that addActivityTaskStartedEvent used (tests.RunID).
	response, err := s.historyEngine.RecordActivityTaskStarted(metrics.AddMetricsContext(context.Background()), &historyservice.RecordActivityTaskStartedRequest{
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: workflowExecution,
		ScheduledEventId:  5,
		RequestId:         tests.RunID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tl,
			},
			Identity: identity,
		},
	})
	s.NoError(err)
	s.NotNil(response)
	s.NotNil(response.Clock, "Clock must be set for shard staleness check on duplicate request")
	s.Equal(int64(42), response.Clock.Clock, "Should return the stored StartedClock")
}

func (s *engine2Suite) TestRequestCancelWorkflowExecution_Running() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, false)
	ms1 := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	_, err := s.historyEngine.RequestCancelWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: workflowExecution.WorkflowId,
				RunId:      workflowExecution.RunId,
			},
			Identity: "identity",
		},
	})
	s.Nil(err)

	ms2 := s.getMutableState(namespaceID, workflowExecution)
	s.Equal(int64(4), ms2.GetNextEventID())
}

func (s *engine2Suite) TestRequestCancelWorkflowExecution_Finished() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedState(workflowExecution, tl, identity, true, false)
	ms.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	ms1 := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)

	_, err := s.historyEngine.RequestCancelWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: workflowExecution.WorkflowId,
				RunId:      workflowExecution.RunId,
			},
			Identity: "identity",
		},
	})
	s.Nil(err)
}

func (s *engine2Suite) TestRequestCancelWorkflowExecution_NotFound() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))

	_, err := s.historyEngine.RequestCancelWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: workflowExecution.WorkflowId,
				RunId:      workflowExecution.RunId,
			},
			Identity: "identity",
		},
	})
	s.NotNil(err)
	s.IsType(&serviceerror.NotFound{}, err)
}

func (s *engine2Suite) TestRequestCancelWorkflowExecution_ParentMismatch() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	parentInfo := &workflowspb.ParentExecutionInfo{
		NamespaceId: tests.ParentNamespaceID.String(),
		Namespace:   tests.ParentNamespace.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: "parent wId",
			RunId:      "parent rId",
		},
		InitiatedId:      123,
		InitiatedVersion: 456,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedStateWithParent(workflowExecution, tl, parentInfo, identity, true, false)
	ms1 := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)

	_, err := s.historyEngine.RequestCancelWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: workflowExecution.WorkflowId,
				RunId:      workflowExecution.RunId,
			},
			Identity: "identity",
		},
		ExternalWorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "unknown wId",
			RunId:      "unknown rId",
		},
		ChildWorkflowOnly: true,
	})
	s.Equal(consts.ErrWorkflowParent, err)
}

func (s *engine2Suite) TestTerminateWorkflowExecution_ParentMismatch() {
	namespaceID := tests.NamespaceID
	workflowExecution := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	parentInfo := &workflowspb.ParentExecutionInfo{
		NamespaceId: tests.ParentNamespaceID.String(),
		Namespace:   tests.ParentNamespace.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: "parent wId",
			RunId:      "parent rId",
		},
		InitiatedId:      123,
		InitiatedVersion: 456,
	}

	identity := "testIdentity"
	tl := "testTaskQueue"

	ms := s.createExecutionStartedStateWithParent(workflowExecution, tl, parentInfo, identity, true, false)
	ms1 := workflow.TestCloneToProto(context.Background(), ms)
	currentExecutionResp := &persistence.GetCurrentExecutionResponse{
		RunID: tests.RunID,
	}
	gwmsResponse1 := &persistence.GetWorkflowExecutionResponse{State: ms1}

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(currentExecutionResp, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse1, nil)

	_, err := s.historyEngine.TerminateWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.TerminateWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: workflowExecution.WorkflowId,
			},
			Identity:            "identity",
			FirstExecutionRunId: workflowExecution.RunId,
		},
		ExternalWorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "unknown wId",
			RunId:      "unknown rId",
		},
		ChildWorkflowOnly: true,
	})
	s.Equal(consts.ErrWorkflowParent, err)
}

func (s *engine2Suite) createExecutionStartedState(we *commonpb.WorkflowExecution, tl string, identity string, scheduleWorkflowTask bool, startWorkflowTask bool) historyi.MutableState {
	return s.createExecutionStartedStateWithParent(we, tl, nil, identity, scheduleWorkflowTask, startWorkflowTask)
}

func (s *engine2Suite) createExecutionStartedStateWithParent(we *commonpb.WorkflowExecution, tl string, parentInfo *workflowspb.ParentExecutionInfo, identity string, scheduleWorkflowTask bool, startWorkflowTask bool) historyi.MutableState {
	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		we.GetWorkflowId(), we.GetRunId(), s.logger)
	addWorkflowExecutionStartedEventWithParent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, parentInfo, identity)
	var wt *historyi.WorkflowTaskInfo
	if scheduleWorkflowTask {
		wt = addWorkflowTaskScheduledEvent(ms)
	}
	if wt != nil && startWorkflowTask {
		addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, tl, identity)
	}
	_ = ms.SetHistoryTree(nil, nil, we.GetRunId())
	versionHistory, _ := versionhistory.GetCurrentVersionHistory(
		ms.GetExecutionInfo().VersionHistories,
	)
	_ = versionhistory.AddOrUpdateVersionHistoryItem(
		versionHistory,
		versionhistory.NewVersionHistoryItem(0, 0),
	)

	return ms
}

func (s *engine2Suite) TestRespondWorkflowTaskCompletedRecordMarkerCommand() {
	namespaceID := tests.NamespaceID
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      namespaceID.String(),
		WorkflowId:       "wId",
		RunId:            we.GetRunId(),
		ScheduledEventId: 2,
	}
	serializedTaskToken, _ := taskToken.Marshal()
	identity := "testIdentity"
	markerDetails := payloads.EncodeString("marker details")
	markerName := "marker name"

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		we.GetWorkflowId(), we.GetRunId(), log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wt := addWorkflowTaskScheduledEvent(ms)
	addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, tl, identity)

	commands := []*commandpb.Command{{
		CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER,
		Attributes: &commandpb.Command_RecordMarkerCommandAttributes{RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{
			MarkerName: markerName,
			Details: map[string]*commonpb.Payloads{
				"data": markerDetails,
			},
		}},
	}}

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	_, err := s.historyEngine.RespondWorkflowTaskCompleted(metrics.AddMetricsContext(context.Background()), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: namespaceID.String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken: serializedTaskToken,
			Commands:  commands,
			Identity:  identity,
		},
	})
	s.Nil(err)
	ms2 := s.getMutableState(namespaceID, we)
	s.Equal(int64(6), ms2.GetNextEventID())
	s.Equal(int64(3), ms2.GetExecutionInfo().LastCompletedWorkflowTaskStartedEventId)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, ms2.GetExecutionState().State)
	s.False(ms2.HasPendingWorkflowTask())
}

func (s *engine2Suite) TestRespondWorkflowTaskCompleted_StartChildWithSearchAttributes() {
	namespaceID := tests.NamespaceID
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      namespaceID.String(),
		WorkflowId:       "wId",
		RunId:            we.GetRunId(),
		ScheduledEventId: 2,
	}
	serializedTaskToken, _ := taskToken.Marshal()
	identity := "testIdentity"

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		we.GetWorkflowId(), we.GetRunId(), log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, nil, 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wt := addWorkflowTaskScheduledEvent(ms)
	addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, tl, identity)

	commands := []*commandpb.Command{{
		CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
			StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
				Namespace:    tests.Namespace.String(),
				WorkflowId:   tests.WorkflowID,
				WorkflowType: &commonpb.WorkflowType{Name: "wType"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: tl},
				SearchAttributes: &commonpb.SearchAttributes{
					IndexedFields: map[string]*commonpb.Payload{
						"AliasForText01": sadefs.MustEncodeValue("search attribute value", enumspb.INDEXED_VALUE_TYPE_TEXT),
					},
				},
			},
		},
	}}

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockNamespaceCache.EXPECT().GetNamespace(tests.Namespace).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
		eventsToSave := request.UpdateWorkflowEvents[0].Events
		s.Len(eventsToSave, 2)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, eventsToSave[0].GetEventType())
		s.Equal(enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED, eventsToSave[1].GetEventType())
		startChildEventAttributes := eventsToSave[1].GetStartChildWorkflowExecutionInitiatedEventAttributes()
		// Search attribute name was mapped and saved under field name.
		s.ProtoEqual(
			sadefs.MustEncodeValue("search attribute value", enumspb.INDEXED_VALUE_TYPE_TEXT),
			startChildEventAttributes.GetSearchAttributes().GetIndexedFields()["Text01"])
		return tests.UpdateWorkflowExecutionResponse, nil
	})

	s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().
		GetMapper(tests.Namespace).
		Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil)

	_, err := s.historyEngine.RespondWorkflowTaskCompleted(metrics.AddMetricsContext(context.Background()), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tests.NamespaceID.String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken: serializedTaskToken,
			Commands:  commands,
			Identity:  identity,
		},
	})
	s.Nil(err)
}

func (s *engine2Suite) TestRespondWorkflowTaskCompleted_StartChildWorkflow_ExceedsLimit() {
	namespaceID := tests.NamespaceID
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	workflowType := "testWorkflowType"

	we := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}
	ms := workflow.TestLocalMutableState(
		s.historyEngine.shardContext,
		s.mockEventsCache,
		tests.LocalNamespaceEntry,
		we.GetWorkflowId(),
		we.GetRunId(),
		log.NewTestLogger(),
	)

	addWorkflowExecutionStartedEvent(
		ms,
		we,
		workflowType,
		taskQueue,
		nil,
		time.Minute,
		time.Minute,
		time.Minute,
		identity,
	)

	s.mockShard.SetLoggers(s.logger)
	s.mockNamespaceCache.EXPECT().GetNamespace(tests.Namespace).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	var commands []*commandpb.Command
	for range 6 {
		commands = append(
			commands,
			&commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						Namespace:    tests.Namespace.String(),
						WorkflowId:   tests.WorkflowID,
						WorkflowType: &commonpb.WorkflowType{Name: workflowType},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
					}},
			},
		)
	}

	wt := addWorkflowTaskScheduledEvent(ms)
	addWorkflowTaskStartedEvent(
		ms,
		wt.ScheduledEventID,
		taskQueue,
		identity,
	)
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      namespaceID.String(),
		WorkflowId:       tests.WorkflowID,
		RunId:            we.GetRunId(),
		ScheduledEventId: 2,
	}
	taskTokenBytes, _ := taskToken.Marshal()
	response := &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(response, nil).AnyTimes()
	s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().
		GetMapper(tests.Namespace).
		Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil).
		AnyTimes()
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	s.historyEngine.shardContext.GetConfig().NumPendingChildExecutionsLimit = func(namespace string) int {
		return 5
	}
	_, err := s.historyEngine.RespondWorkflowTaskCompleted(metrics.AddMetricsContext(context.Background()), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tests.NamespaceID.String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken: taskTokenBytes,
			Commands:  commands,
			Identity:  identity,
		},
	})

	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
	s.Len(s.errorMessages, 1)
	s.Equal("the number of pending child workflow executions, 5, has reached the per-workflow limit of 5", s.errorMessages[0])
}

func (s *engine2Suite) TestStartWorkflowExecution_BrandNew() {
	namespaceID := tests.NamespaceID
	workflowID := "workflowID"
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"

	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.CreateWorkflowExecutionResponse, nil)

	requestID := uuid.NewString()
	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			WorkflowExecutionTimeout: durationpb.New(20 * time.Second),
			WorkflowRunTimeout:       durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			RequestId:                requestID,
		},
	})
	s.Nil(err)
	s.NotNil(resp.RunId)
	s.True(resp.Started)
	s.Nil(resp.EagerWorkflowTask)
}

func (s *engine2Suite) TestStartWorkflowExecution_BrandNew_SearchAttributes() {
	namespaceID := tests.NamespaceID
	workflowID := "workflowID"
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"

	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.CreateWorkflowExecutionRequest) (*persistence.CreateWorkflowExecutionResponse, error) {
		eventsToSave := request.NewWorkflowEvents[0].Events
		s.Len(eventsToSave, 2)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, eventsToSave[0].GetEventType())
		startEventAttributes := eventsToSave[0].GetWorkflowExecutionStartedEventAttributes()
		// Search attribute name was mapped and saved under field name.
		s.ProtoEqual(
			sadefs.MustEncodeValue("test", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			startEventAttributes.GetSearchAttributes().GetIndexedFields()["Keyword01"])
		return tests.CreateWorkflowExecutionResponse, nil
	})

	requestID := uuid.NewString()
	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			WorkflowExecutionTimeout: durationpb.New(20 * time.Second),
			WorkflowRunTimeout:       durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			RequestId:                requestID,
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"Keyword01": sadefs.MustEncodeValue("test", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			}}},
	})
	s.Nil(err)
	s.NotNil(resp.RunId)
	s.True(resp.Started)
	s.Nil(resp.EagerWorkflowTask)
}

func makeMockStartRequest(
	tv *testvars.TestVars,
	wfReusePolicy enumspb.WorkflowIdReusePolicy,
	wfConflictPolicy enumspb.WorkflowIdConflictPolicy,
) *historyservice.StartWorkflowExecutionRequest {
	return &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: tv.NamespaceID().String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			Namespace:                tv.NamespaceID().String(),
			WorkflowId:               tv.WorkflowID(),
			WorkflowType:             tv.WorkflowType(),
			TaskQueue:                tv.TaskQueue(),
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			WorkflowIdReusePolicy:    wfReusePolicy,
			WorkflowIdConflictPolicy: wfConflictPolicy,
			Identity:                 tv.WorkerIdentity(),
			RequestId:                tv.Any().String(),
		},
	}
}

func makeMockSignalWithStartRequest(
	tv *testvars.TestVars,
	wfReusePolicy enumspb.WorkflowIdReusePolicy,
) *historyservice.SignalWithStartWorkflowExecutionRequest {
	return &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: tv.NamespaceID().String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                tv.NamespaceID().String(),
			WorkflowId:               tv.WorkflowID(),
			WorkflowType:             tv.WorkflowType(),
			TaskQueue:                tv.TaskQueue(),
			WorkflowExecutionTimeout: durationpb.New(time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 tv.WorkerIdentity(),
			RequestId:                tv.RequestID(),
			WorkflowIdReusePolicy:    wfReusePolicy,
			SignalName:               tv.SignalName(),
		},
	}
}

func makeOrphanedCurrentExecutionConflict(
	tv *testvars.TestVars,
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
) *persistence.CurrentWorkflowConditionFailedError {
	return &persistence.CurrentWorkflowConditionFailedError{
		Msg:              "random message",
		RunID:            tv.RunID(),
		State:            state,
		Status:           status,
		LastWriteVersion: common.EmptyVersion,
	}
}

func makeCurrentWorkflowConditionFailedError(
	tv *testvars.TestVars,
	startTime *timestamppb.Timestamp,
) *persistence.CurrentWorkflowConditionFailedError {
	lastWriteVersion := common.EmptyVersion
	tv1 := tv.WithRequestID("AttachedRequestID1")
	tv2 := tv.WithRequestID("AttachedRequestID2")
	return &persistence.CurrentWorkflowConditionFailedError{
		Msg: "random message",
		RequestIDs: map[string]*persistencespb.RequestIDInfo{
			tv.RequestID(): {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				EventId:   common.FirstEventID,
			},
			tv1.RequestID(): {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				EventId:   3,
			},
			tv2.RequestID(): {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				EventId:   common.BufferedEventID,
			},
		},
		RunID:               tv.RunID(),
		FirstExecutionRunID: tv.RunID(),
		State:               enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:              enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		LastWriteVersion:    lastWriteVersion,
		StartTime:           timestamp.TimeValuePtr(startTime),
	}
}

func (s *engine2Suite) setupStartWorkflowExecutionDedup(
	startTime *timestamppb.Timestamp,
	currentState ...enumsspb.WorkflowExecutionState,
) *workflow.MutableStateImpl {
	brandNewExecutionRequest := mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})
	currentWorkflowConditionFailedError := makeCurrentWorkflowConditionFailedError(s.tv, startTime)
	if len(currentState) != 0 {
		currentWorkflowConditionFailedError.State = currentState[0]
	}
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
		Return(nil, currentWorkflowConditionFailedError).AnyTimes()

	ms := workflow.TestGlobalMutableState(
		s.historyEngine.shardContext,
		s.mockEventsCache,
		log.NewTestLogger(),
		tests.Version,
		s.tv.WorkflowID(),
		s.tv.RunID(),
	)
	ms.GetExecutionInfo().VersionHistories.Histories[0].Items = []*historyspb.VersionHistoryItem{{Version: 0, EventId: 0}}
	ms.GetExecutionState().StartTime = startTime
	return ms
}

func (s *engine2Suite) setupStartWorkflowExecutionForRunning() {
	now := s.historyEngine.shardContext.GetTimeSource().Now()
	startTime := timestamppb.New(now.Add(-100 * time.Millisecond))
	s.setupStartWorkflowExecutionDedup(startTime)
}

func (s *engine2Suite) setupStartWorkflowExecutionForTerminate() {
	now := s.historyEngine.shardContext.GetTimeSource().Now()
	startTime := timestamppb.New(now.Add(-2 * time.Second))
	ms := s.setupStartWorkflowExecutionDedup(startTime)

	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(
		gomock.Any(),
		mock.MatchedBy(func(req *persistence.UpdateWorkflowExecutionRequest) bool {
			return req.UpdateWorkflowMutation.ExecutionState.Status == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}),
	).Return(&persistence.UpdateWorkflowExecutionResponse{
		UpdateMutableStateStats: persistence.MutableStateStatistics{
			HistoryStatistics: &persistence.HistoryStatistics{SizeDiff: 1},
		},
	}, nil).AnyTimes()

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil)
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup_Running_CalledTooSoon() {
	// error when id reuse policy is WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING but called too soon
	s.setupStartWorkflowExecutionForRunning()

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	var expectedErr *serviceerror.ResourceExhausted
	s.ErrorAs(err, &expectedErr)
	s.Nil(resp)
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup_Running_SameRequestID() {
	// no error when request ID is the same
	s.setupStartWorkflowExecutionForRunning()
	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)
	startRequest.StartRequest.RequestId = s.tv.RequestID()

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	s.NoError(err)
	s.True(resp.Started)
	s.Equal(s.tv.RunID(), resp.GetRunId())
}

// When the conflict error has no FirstExecutionRunID, a deduped Start reads it from the current run's persisted
// mutable state without waiting on the run's workflow lock. A Describe with no run ID can hold that lock while it
// waits on the current-execution lock that Start already holds.
func (s *engine2Suite) TestStartWorkflowExecution_Dedup_FirstExecutionRunIDMissing_RunLocked() {
	const (
		stateFirstRunID = "first-run-id-from-state"
		infoFirstRunID  = "first-run-id-from-info"
	)
	cases := []struct {
		name            string
		stateFirstRunID string
		infoFirstRunID  string
		want            string
	}{
		{name: "state and info set", stateFirstRunID: stateFirstRunID, infoFirstRunID: infoFirstRunID, want: stateFirstRunID},
		{name: "only info set", infoFirstRunID: infoFirstRunID, want: infoFirstRunID},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			conflictErr := makeCurrentWorkflowConditionFailedError(s.tv, nil)
			conflictErr.FirstExecutionRunID = ""
			conflictErr.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
			conflictErr.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
			s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, conflictErr)

			ms := workflow.TestGlobalMutableState(
				s.historyEngine.shardContext,
				s.mockEventsCache,
				log.NewTestLogger(),
				tests.Version,
				s.tv.WorkflowID(),
				s.tv.RunID(),
			)
			ms.GetExecutionState().FirstExecutionRunId = tc.stateFirstRunID
			ms.GetExecutionInfo().FirstExecutionRunId = tc.infoFirstRunID
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(s.T().Context(), ms)}, nil)

			_, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
				metrics.AddMetricsContext(s.T().Context()),
				s.mockShard,
				tests.NamespaceID,
				s.tv.WorkflowExecution(),
				locks.PriorityHigh,
			)
			s.NoError(err)
			defer release(nil)

			startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
			startRequest.StartRequest.RequestId = s.tv.RequestID()
			ctx, cancel := context.WithTimeout(metrics.AddMetricsContext(s.T().Context()), 5*time.Second)
			defer cancel()

			resp, err := s.historyEngine.StartWorkflowExecution(ctx, startRequest)

			s.NoError(err)
			s.Equal(s.tv.RunID(), resp.GetRunId())
			s.Equal(tc.want, resp.GetFirstExecutionRunId())
		})
	}
}

func (s *engine2Suite) TestStartWorkflowExecution_ReplaceOrphanedChild_RequestDedup() {
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.setupStartWorkflowExecutionForRunning()
	startRequest := makeMockStartRequest(
		s.tv,
		enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	)
	startRequest.StartRequest.RequestId = s.tv.RequestID()
	startRequest.OrphanedChildReplacementInfo = &historyservice.OrphanedChildReplacementInfo{}

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	s.NoError(err)
	s.True(resp.Started)
	s.Equal(s.tv.RunID(), resp.GetRunId())
	s.Empty(parentChildRecords(s.parentChildEventCapture))
}

func (s *engine2Suite) TestStartWorkflowExecution_ReplaceOrphanedChild_PostCommitObservability() {
	for _, tc := range []struct {
		name       string
		emitEvents bool
	}{
		{name: "wide events enabled", emitEvents: true},
		{name: "wide events disabled"},
	} {
		s.Run(tc.name, func() {
			s.testOrphanedChildReplacementPostCommitObservability(tc.emitEvents)
		})
	}
}

func (s *engine2Suite) testOrphanedChildReplacementPostCommitObservability(emitEvents bool) {
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(emitEvents)
	locksChecked := false
	s.historyEngine.shardContext = &replacementEventCheckingShard{
		ShardContext: s.mockShard,
		checkLocksReleased: func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), time.Second)
			defer cancel()
			release, err := s.workflowCache.GetOrCreateCurrentExecution(
				ctx, s.mockShard, s.tv.NamespaceID(), s.tv.WorkflowID(), chasm.WorkflowArchetypeID, locks.PriorityHigh,
			)
			s.NoError(err, "the workflow-ID lock must be released before emitting")
			release(nil)
			_, release, err = s.workflowCache.GetOrCreateWorkflowExecution(
				ctx, s.mockShard, s.tv.NamespaceID(), s.tv.WorkflowExecution(), locks.PriorityHigh,
			)
			s.NoError(err, "the orphan run lock must be released before emitting")
			release(nil)
			locksChecked = true
		},
	}
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	now := s.historyEngine.shardContext.GetTimeSource().Now()
	ms := s.setupStartWorkflowExecutionDedup(
		timestamppb.New(now.Add(-100*time.Millisecond)),
		enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
	)
	parentExecution := &commonpb.WorkflowExecution{
		WorkflowId: "parent-workflow-id",
		RunId:      uuid.NewString(),
	}
	addWorkflowExecutionStartedEventWithParent(
		ms,
		s.tv.WorkflowExecution(),
		s.tv.WorkflowType().GetName(),
		s.tv.TaskQueue().GetName(),
		nil,
		time.Second,
		time.Second,
		time.Second,
		&workflowspb.ParentExecutionInfo{
			NamespaceId:      tests.ParentNamespaceID.String(),
			Execution:        parentExecution,
			InitiatedId:      72,
			InitiatedVersion: 892,
		},
		s.tv.WorkerIdentity(),
	)
	persistedState := workflow.TestCloneToProto(context.Background(), ms)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: common.CloneProto(persistedState)}, nil
		},
	).Times(2)

	replacementUpdate := mock.MatchedBy(func(request *persistence.UpdateWorkflowExecutionRequest) bool {
		return request.UpdateWorkflowMutation.ExecutionState.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED &&
			request.NewWorkflowSnapshot != nil &&
			request.NewWorkflowSnapshot.ExecutionState.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	})
	persistenceErr := &persistence.WorkflowConditionFailedError{Msg: "replace orphaned child persistence failed"}
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), replacementUpdate).Return(nil, persistenceErr)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), replacementUpdate).Return(tests.UpdateWorkflowExecutionResponse, nil)

	startRequest := makeMockStartRequest(
		s.tv,
		enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	)
	startRequest.ParentExecutionInfo = &workflowspb.ParentExecutionInfo{
		NamespaceId:      tests.ParentNamespaceID.String(),
		Execution:        parentExecution,
		InitiatedId:      75,
		InitiatedVersion: 925,
	}
	startRequest.OrphanedChildReplacementInfo = &historyservice.OrphanedChildReplacementInfo{
		ParentCurrentVersionHistoryItems: []*historyspb.VersionHistoryItem{{EventId: 100, Version: 925}},
	}

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.ErrorIs(err, persistenceErr)
	s.Nil(resp)
	s.Empty(capture.Snapshot()[metrics.OrphanedChildWorkflowReplacement.Name()])
	s.Empty(parentChildRecords(s.parentChildEventCapture), "failed persistence must not emit a replacement event")
	s.False(locksChecked)

	resp, err = s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.NoError(err)
	s.True(resp.GetStarted())
	s.NotEqual(s.tv.RunID(), resp.GetRunId())
	recordings := capture.Snapshot()[metrics.OrphanedChildWorkflowReplacement.Name()]
	s.Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal("replaced", recordings[0].Tags["outcome"])
	wideRecords := parentChildRecords(s.parentChildEventCapture)
	s.Equal(emitEvents, locksChecked)
	if !emitEvents {
		s.Empty(wideRecords)
		return
	}
	s.Len(wideRecords, 1)
	attributes := wideEventAttributes(wideRecords[0])
	s.Equal(string(wideevents.ReplicationApplied), attributes["phase"].AsString())
	s.Equal(wideevents.ParentChildOutcomeReplaced, attributes["outcome"].AsString())
	s.Equal(enumsspb.TASK_TYPE_TRANSFER_START_CHILD_EXECUTION.String(), attributes["task_type"].AsString())
	s.Equal(s.tv.NamespaceID().String(), attributes["namespace_id"].AsString())
	s.Equal(s.tv.WorkflowID(), attributes["workflow_id"].AsString())
	s.Equal(s.tv.RunID(), attributes["run_id"].AsString())
	s.Equal(resp.GetRunId(), attributes["new_run_id"].AsString())
	s.Equal(parentExecution.GetWorkflowId(), attributes["parent_workflow_id"].AsString())
	s.Equal(parentExecution.GetRunId(), attributes["parent_run_id"].AsString())
	s.Equal(int64(72), attributes["parent_initiated_id"].AsInt64())
	s.Equal(map[string]any{
		"event_type":                           wideevents.ParentChildLifecycleEventType,
		"phase":                                wideevents.ParentChildPhaseOrphanedChildReplacement,
		"outcome":                              wideevents.ParentChildOutcomeReplaced,
		"child_workflow_state":                 enumsspb.WORKFLOW_EXECUTION_STATE_CREATED.String(),
		"child_workflow_status":                enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING.String(),
		"first_workflow_task_scheduled":        false,
		"parent_initiated_version":             float64(892),
		"replacement_parent_initiated_id":      float64(75),
		"replacement_parent_initiated_version": float64(925),
	}, wideEventDetails(wideRecords[0]))
}

func (s *engine2Suite) TestStartWorkflowExecution_ReplaceOrphanedChild_ClosedAfterSnapshot() {
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	now := s.historyEngine.shardContext.GetTimeSource().Now()
	ms := s.setupStartWorkflowExecutionDedup(
		timestamppb.New(now.Add(-100*time.Millisecond)),
		enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
	)
	parentExecution := &commonpb.WorkflowExecution{
		WorkflowId: "parent-workflow-id",
		RunId:      uuid.NewString(),
	}
	addWorkflowExecutionStartedEventWithParent(
		ms,
		s.tv.WorkflowExecution(),
		s.tv.WorkflowType().GetName(),
		s.tv.TaskQueue().GetName(),
		nil,
		time.Second,
		time.Second,
		time.Second,
		&workflowspb.ParentExecutionInfo{
			NamespaceId:      tests.ParentNamespaceID.String(),
			Execution:        parentExecution,
			InitiatedId:      72,
			InitiatedVersion: 892,
		},
		s.tv.WorkerIdentity(),
	)
	persistedState := workflow.TestCloneToProto(context.Background(), ms)
	persistedState.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	persistedState.ExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetWorkflowExecutionResponse{State: persistedState},
		nil,
	)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Times(0)

	startRequest := makeMockStartRequest(
		s.tv,
		enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	)
	startRequest.ParentExecutionInfo = &workflowspb.ParentExecutionInfo{
		NamespaceId:      tests.ParentNamespaceID.String(),
		Execution:        parentExecution,
		InitiatedId:      75,
		InitiatedVersion: 925,
	}
	startRequest.OrphanedChildReplacementInfo = &historyservice.OrphanedChildReplacementInfo{
		ParentCurrentVersionHistoryItems: []*historyspb.VersionHistoryItem{{EventId: 100, Version: 925}},
	}

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	var unavailable *serviceerror.Unavailable
	s.ErrorAs(err, &unavailable)
	s.Contains(err.Error(), "Termination failed")
	s.Nil(resp)
	recordings := capture.Snapshot()[metrics.OrphanedChildWorkflowReplacement.Name()]
	s.Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal("rejected_race_closed", recordings[0].Tags["outcome"])
	s.Empty(parentChildRecords(s.parentChildEventCapture))
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup_Running_SameAttachedRequestID() {
	// no error when request ID is the same
	s.setupStartWorkflowExecutionForRunning()
	startRequest := makeMockStartRequest(
		s.tv,
		enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
	)

	tv1 := s.tv.WithRequestID("AttachedRequestID1")
	startRequest.StartRequest.RequestId = tv1.RequestID()
	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.NoError(err)
	s.False(resp.Started)
	s.Equal(s.tv.RunID(), resp.GetRunId())

	tv2 := s.tv.WithRequestID("AttachedRequestID2")
	startRequest.StartRequest.RequestId = tv2.RequestID()
	resp, err = s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.NoError(err)
	s.False(resp.Started)
	s.Equal(s.tv.RunID(), resp.GetRunId())
}

// startWithNewerExistingVersion starts a workflow that conflicts with a run written at a version
// newer than this host's namespace cache. owner is the cluster that version belongs to.
func (s *engine2Suite) startWithNewerExistingVersion(owner string) error {
	now := s.historyEngine.shardContext.GetTimeSource().Now()
	conflictErr := makeCurrentWorkflowConditionFailedError(s.tv, timestamppb.New(now))
	conflictErr.LastWriteVersion = tests.Version + 1
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version+1).Return(owner).AnyTimes()
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})).Return(nil, conflictErr)

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.Nil(resp)
	return err
}

func (s *engine2Suite) TestStartWorkflowExecution_NewerExistingVersion_OtherCluster() {
	err := s.startWithNewerExistingVersion(cluster.TestAlternativeClusterName)

	s.Equal(serviceerror.NewNamespaceNotActive(
		tests.GlobalNamespaceEntry.Name().String(),
		cluster.TestCurrentClusterName,
		cluster.TestAlternativeClusterName,
	), err)
}

func (s *engine2Suite) TestStartWorkflowExecution_NewerExistingVersion_StaleNamespaceCache() {
	err := s.startWithNewerExistingVersion(cluster.TestCurrentClusterName)

	s.Equal(serviceerror.NewUnavailablef(
		"namespace %s information on this host is out of date, retry later",
		tests.GlobalNamespaceEntry.Name().String(),
	), err)
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup_Running_PolicyFail() {
	s.setupStartWorkflowExecutionForRunning()

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
	s.ErrorAs(err, &expectedErr)
	s.Nil(resp)
}

func (s *engine2Suite) TestStartWorkflowExecution_ReplaceOrphanedChild_IgnoresCompletedSnapshot() {
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	now := s.historyEngine.shardContext.GetTimeSource().Now()
	s.setupStartWorkflowExecutionDedup(
		timestamppb.New(now.Add(-100*time.Millisecond)),
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
	)
	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
	startRequest.OrphanedChildReplacementInfo = &historyservice.OrphanedChildReplacementInfo{}

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
	s.ErrorAs(err, &expectedErr)
	s.Nil(resp)
	s.Empty(capture.Snapshot()[metrics.OrphanedChildWorkflowReplacement.Name()])
	s.Empty(parentChildRecords(s.parentChildEventCapture))
}

func (s *engine2Suite) TestStartWorkflowExecution_ReplaceOrphanedChild_IgnoresRunningSnapshot() {
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	s.setupStartWorkflowExecutionForRunning()
	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
	startRequest.OrphanedChildReplacementInfo = &historyservice.OrphanedChildReplacementInfo{}

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
	s.ErrorAs(err, &expectedErr)
	s.Nil(resp)
	s.Empty(capture.Snapshot()[metrics.OrphanedChildWorkflowReplacement.Name()])
	s.Empty(parentChildRecords(s.parentChildEventCapture))
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup_Running_UseExisting() {
	// ignore error when id conflict policy is USE_EXISTING
	s.setupStartWorkflowExecutionForRunning()

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING)

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	s.NoError(err)
	s.False(resp.Started)
	s.Equal(s.tv.RunID(), resp.GetRunId())
}

func (s *engine2Suite) TestStartWorkflowExecution_UseExistingNexusContextMetric() {
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	for _, tc := range []struct {
		name            string
		existingContext *nexuspb.PropagatedSerializationContext
		incomingContext *nexuspb.PropagatedSerializationContext
		attachCallback  bool
		invalidCallback bool
		expectedOutcome string
	}{
		{
			name:            "same context",
			existingContext: serializationContext,
			incomingContext: serializationContext,
			attachCallback:  true,
			expectedOutcome: "same_nexus_context",
		},
		{
			name:            "different endpoint",
			existingContext: serializationContext,
			incomingContext: &nexuspb.PropagatedSerializationContext{Endpoint: "other-endpoint", Service: "service", Operation: "operation"},
			attachCallback:  true,
			expectedOutcome: "different_nexus_context",
		},
		{
			name:            "different service",
			existingContext: serializationContext,
			incomingContext: &nexuspb.PropagatedSerializationContext{Endpoint: "endpoint", Service: "other-service", Operation: "operation"},
			attachCallback:  true,
			expectedOutcome: "different_nexus_context",
		},
		{
			name:            "different operation",
			existingContext: serializationContext,
			incomingContext: &nexuspb.PropagatedSerializationContext{Endpoint: "endpoint", Service: "service", Operation: "other-operation"},
			attachCallback:  true,
			expectedOutcome: "different_nexus_context",
		},
		{
			name:            "existing context missing",
			incomingContext: serializationContext,
			attachCallback:  true,
			expectedOutcome: "existing_nexus_context_missing",
		},
		{
			name:            "incoming context missing",
			existingContext: serializationContext,
			attachCallback:  true,
			expectedOutcome: "incoming_nexus_context_missing",
		},
		{
			name:           "both contexts missing",
			attachCallback: true,
		},
		{
			name:            "callback not attached",
			existingContext: serializationContext,
			incomingContext: serializationContext,
		},
		{
			name:            "callback attachment failed",
			existingContext: serializationContext,
			incomingContext: serializationContext,
			attachCallback:  true,
			invalidCallback: true,
		},
	} {
		s.Run(tc.name, func() {
			s.Require().NoError(callbacks.RegisterStateMachine(s.mockShard.StateMachineRegistry()))
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.mockShard.SetMetricsHandler(metricsHandler)

			now := s.historyEngine.shardContext.GetTimeSource().Now()
			ms := s.setupStartWorkflowExecutionDedup(timestamppb.New(now.Add(-100 * time.Millisecond)))
			ms.GetExecutionInfo().PropagatedNexusSerializationContext = tc.existingContext
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(s.T().Context(), ms)}, nil).AnyTimes()
			if tc.attachCallback && !tc.invalidCallback {
				s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
					Return(tests.UpdateWorkflowExecutionResponse, nil)
			}

			startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING)
			startRequest.StartRequest.PropagatedNexusSerializationContext = tc.incomingContext
			if tc.attachCallback {
				startRequest.StartRequest.OnConflictOptions = &workflowpb.OnConflictOptions{AttachCompletionCallbacks: true}
				startRequest.StartRequest.CompletionCallbacks = []*commonpb.Callback{{
					Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://destination/path"}},
				}}
				if tc.invalidCallback {
					startRequest.StartRequest.CompletionCallbacks = []*commonpb.Callback{{}}
				}
			}

			resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(s.T().Context()), startRequest)
			if tc.invalidCallback {
				s.Require().ErrorContains(err, "unknown callback variant")
			} else {
				s.Require().NoError(err)
				s.Require().False(resp.GetStarted())
			}
			recordings := capture.SnapshotMetric(metrics.NexusWorkflowUseExisting.Name())
			if tc.expectedOutcome == "" {
				s.Require().Empty(recordings)
			} else {
				s.Require().Len(recordings, 1)
				s.Require().Equal(tc.expectedOutcome, recordings[0].Tags["context_match"])
			}
			s.Require().Empty(capture.SnapshotMetric(metrics.NexusWorkflowStartWithContext.Name()))
		})
	}
}

func (s *engine2Suite) TestStartWorkflowExecution_StartWithNexusContextMetric() {
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	for _, tc := range []struct {
		name            string
		incomingContext *nexuspb.PropagatedSerializationContext
		dedup           bool
		expectRecorded  bool
	}{
		{
			name:            "new workflow with context",
			incomingContext: serializationContext,
			expectRecorded:  true,
		},
		{
			name: "new workflow without context",
		},
		{
			name:            "deduped retry with context",
			incomingContext: serializationContext,
			dedup:           true,
		},
	} {
		s.Run(tc.name, func() {
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.mockShard.SetMetricsHandler(metricsHandler)

			startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
			startRequest.StartRequest.PropagatedNexusSerializationContext = tc.incomingContext
			if tc.dedup {
				s.setupStartWorkflowExecutionForRunning()
				startRequest.StartRequest.RequestId = s.tv.RequestID()
			} else {
				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.CreateWorkflowExecutionResponse, nil)
			}

			resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(s.T().Context()), startRequest)
			s.Require().NoError(err)
			s.Require().True(resp.GetStarted())
			recordings := capture.SnapshotMetric(metrics.NexusWorkflowStartWithContext.Name())
			if !tc.expectRecorded {
				s.Require().Empty(recordings)
				return
			}
			s.Require().Len(recordings, 1)
			s.Require().Equal(tests.Namespace.String(), recordings[0].Tags[metrics.NamespaceTag("").Key])
		})
	}
}

func (s *engine2Suite) TestStartWorkflowExecution_Terminate_Existing() {
	s.setupStartWorkflowExecutionForTerminate()

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	s.NoError(err)
	s.True(resp.Started)
	s.NotEqual(s.tv.RunID(), resp.GetRunId())
}

func (s *engine2Suite) TestStartWorkflowExecution_CheckRunAlreadyExists_BrandNew() {
	for _, enabled := range []bool{false, true} {
		s.Run(fmt.Sprintf("enabled=%v", enabled), func() {
			s.config.EnableCrossRunRequestIDDedup = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(enabled)
			startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)

			var createRequest *persistence.CreateWorkflowExecutionRequest
			s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *persistence.CreateWorkflowExecutionRequest) (*persistence.CreateWorkflowExecutionResponse, error) {
					createRequest = req
					return tests.CreateWorkflowExecutionResponse, nil
				})

			resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
			s.NoError(err)
			s.Equal(enabled, createRequest.CheckRunAlreadyExists)
			s.Equal(resp.GetRunId(), createRequest.NewWorkflowSnapshot.ExecutionState.GetRunId())
			if enabled {
				s.Equal(s.derivedRunID(startRequest), resp.GetRunId())
			}
		})
	}
}

func (s *engine2Suite) TestStartWorkflowExecution_CheckRunAlreadyExists_TerminateExisting() {
	for _, enabled := range []bool{false, true} {
		s.Run(fmt.Sprintf("enabled=%v", enabled), func() {
			s.config.EnableCrossRunRequestIDDedup = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(enabled)
			now := s.historyEngine.shardContext.GetTimeSource().Now()
			ms := s.setupStartWorkflowExecutionDedup(timestamppb.New(now.Add(-2 * time.Second)))
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil)
			var updateRequest *persistence.UpdateWorkflowExecutionRequest
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					updateRequest = req
					return &persistence.UpdateWorkflowExecutionResponse{
						UpdateMutableStateStats: persistence.MutableStateStatistics{
							HistoryStatistics: &persistence.HistoryStatistics{SizeDiff: 1},
						},
					}, nil
				})

			startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)
			resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
			s.NoError(err)
			s.Equal(enabled, updateRequest.CheckRunAlreadyExists)
			s.Equal(resp.GetRunId(), updateRequest.NewWorkflowSnapshot.ExecutionState.GetRunId())
			if enabled {
				s.Equal(s.derivedRunID(startRequest), resp.GetRunId())
			}
		})
	}
}

func (s *engine2Suite) TestStartWorkflowExecution_DerivedRunID_CurrentRunConflictIsNotDedup() {
	s.config.EnableCrossRunRequestIDDedup = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	now := s.historyEngine.shardContext.GetTimeSource().Now()
	ms := s.setupStartWorkflowExecutionDedup(timestamppb.New(now.Add(-2 * time.Second)))
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil)
	// The terminate-and-replace write fails on the current run's version check, not on the new run.
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, &persistence.WorkflowConditionFailedError{Msg: "version mismatch"})

	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)
	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	var conditionFailedErr *persistence.WorkflowConditionFailedError
	s.ErrorAs(err, &conditionFailedErr)
	s.Nil(resp)
}

func (s *engine2Suite) TestStartWorkflowExecution_DerivedRunID_RunAlreadyExistsIsDedup() {
	s.config.EnableCrossRunRequestIDDedup = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL)
	derivedRunID := s.derivedRunID(startRequest)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, &persistence.WorkflowRunAlreadyExistsError{
			Msg:    "run already exists",
			RunID:  derivedRunID,
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		})

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)
	s.NoError(err)
	s.Equal(derivedRunID, resp.GetRunId())
	s.True(resp.GetStarted())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, resp.GetStatus())
}

func (s *engine2Suite) derivedRunID(request *historyservice.StartWorkflowExecutionRequest) string {
	return startworkflow.DeriveRunID(
		request.GetNamespaceId(),
		request.StartRequest.GetWorkflowId(),
		chasm.WorkflowArchetypeID,
		request.StartRequest.GetRequestId(),
		s.historyEngine.shardContext.GetClusterMetadata().GetClusterID(),
	)
}

func (s *engine2Suite) TestStartWorkflowExecution_Terminate_Running() {
	s.setupStartWorkflowExecutionForTerminate()

	//nolint:staticcheck // SA1019: intentional coverage for deprecated policy migration
	startRequest := makeMockStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING, enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED)

	resp, err := s.historyEngine.StartWorkflowExecution(metrics.AddMetricsContext(context.Background()), startRequest)

	s.NoError(err)
	s.True(resp.Started)
	s.NotEqual(s.tv.RunID(), resp.GetRunId())
}

func (s *engine2Suite) TestStartWorkflowExecution_Dedup() {
	namespaceID := tests.NamespaceID
	workflowID := "workflowID"
	prevRunID := uuid.NewString()
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	requestID := "requestID"
	prevRequestID := "oldRequestID"
	lastWriteVersion := common.EmptyVersion

	brandNewExecutionRequest := mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})

	makeStartRequest := func(
		wfReusePolicy enumspb.WorkflowIdReusePolicy,
		wfConflictPolicy enumspb.WorkflowIdConflictPolicy,
	) *historyservice.StartWorkflowExecutionRequest {
		return &historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				Namespace:                namespaceID.String(),
				WorkflowId:               workflowID,
				WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
				WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
				WorkflowIdReusePolicy:    wfReusePolicy,
				WorkflowIdConflictPolicy: wfConflictPolicy,
				Identity:                 identity,
				RequestId:                requestID,
			},
		}
	}

	now := s.historyEngine.shardContext.GetTimeSource().Now()
	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, workflowID, prevRunID)
	ms.GetExecutionInfo().VersionHistories.Histories[0].Items = []*historyspb.VersionHistoryItem{{Version: 0, EventId: 0}}
	ms.GetExecutionState().StartTime = timestamppb.New(now.Add(-2 * time.Second))

	s.Run("when workflow completed", func() {
		makeCurrentWorkflowConditionFailedError := func(
			requestID string,
		) error {
			return &persistence.CurrentWorkflowConditionFailedError{
				Msg: "random message",
				RequestIDs: map[string]*persistencespb.RequestIDInfo{
					requestID: {
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
						EventId:   common.FirstEventID,
					},
				},
				RunID:               prevRunID,
				FirstExecutionRunID: prevRunID,
				State:               enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				Status:              enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				LastWriteVersion:    lastWriteVersion,
				StartTime:           nil,
			}
		}

		updateExecutionRequest := mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
			return request.Mode == persistence.CreateWorkflowModeUpdateCurrent &&
				request.PreviousRunID == prevRunID &&
				request.PreviousLastWriteVersion == lastWriteVersion
		})

		s.Run("ignore error when request ID is the same", func() {
			s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
				Return(nil, makeCurrentWorkflowConditionFailedError(requestID)) // *same* request ID!

			resp, err := s.historyEngine.StartWorkflowExecution(
				metrics.AddMetricsContext(context.Background()),
				makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

			s.NoError(err)
			s.Equal(prevRunID, resp.GetRunId())
		})

		s.Run("with success", func() {

			s.Run("and id reuse policy is ALLOW_DUPLICATE", func() {
				var currentExecutionLastRunningClock int64
				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
					DoAndReturn(
						func(
							_ context.Context,
							request *persistence.CreateWorkflowExecutionRequest,
						) (*persistence.CreateWorkflowExecutionResponse, error) {
							// Test the case where current execution is closed after new execution's mutable state
							// snapshot is prepared in memory.
							var err error
							currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
							if err != nil {
								return nil, err
							}
							return nil, makeCurrentWorkflowConditionFailedError(prevRequestID)
						},
					)

				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), updateExecutionRequest).
					DoAndReturn(
						func(
							_ context.Context,
							request *persistence.CreateWorkflowExecutionRequest,
						) (*persistence.CreateWorkflowExecutionResponse, error) {
							s.assertWorkflowLastRunningClockUpdated(currentExecutionLastRunningClock, request)
							return tests.CreateWorkflowExecutionResponse, nil
						},
					)

				resp, err := s.historyEngine.StartWorkflowExecution(
					metrics.AddMetricsContext(context.Background()),
					makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL),
				)

				s.NoError(err)
				s.True(resp.Started)
				s.NotEqual(prevRunID, resp.GetRunId())
			})

			s.Run("and id reuse policy is TERMINATE_IF_RUNNING", func() {
				var currentExecutionLastRunningClock int64
				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
					DoAndReturn(
						func(
							_ context.Context,
							request *persistence.CreateWorkflowExecutionRequest,
						) (*persistence.CreateWorkflowExecutionResponse, error) {
							// Test the case where current execution is closed after new execution's mutable state
							// snapshot is prepared in memory.
							var err error
							currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
							if err != nil {
								return nil, err
							}
							return nil, makeCurrentWorkflowConditionFailedError(prevRequestID)
						},
					)

				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), updateExecutionRequest).
					DoAndReturn(
						func(
							_ context.Context,
							request *persistence.CreateWorkflowExecutionRequest,
						) (*persistence.CreateWorkflowExecutionResponse, error) {
							s.assertWorkflowLastRunningClockUpdated(currentExecutionLastRunningClock, request)
							return tests.CreateWorkflowExecutionResponse, nil
						},
					)

				resp, err := s.historyEngine.StartWorkflowExecution(
					metrics.AddMetricsContext(context.Background()),
					//nolint:staticcheck // SA1019: intentional coverage for deprecated policy migration
					makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

				s.NoError(err)
				s.True(resp.Started)
				s.NotEqual(prevRunID, resp.GetRunId())
			})

			s.Run("and id reuse policy ALLOW_DUPLICATE_FAILED_ONLY", func() {
				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
					Return(nil, makeCurrentWorkflowConditionFailedError(prevRequestID))

				resp, err := s.historyEngine.StartWorkflowExecution(
					metrics.AddMetricsContext(context.Background()),
					makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

				var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
				s.ErrorAs(err, &expectedErr)
				s.Nil(resp)
			})

			s.Run("and id reuse policy REJECT_DUPLICATE", func() {
				s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
					Return(nil, makeCurrentWorkflowConditionFailedError(prevRequestID))

				resp, err := s.historyEngine.StartWorkflowExecution(
					metrics.AddMetricsContext(context.Background()),
					makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

				var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
				s.ErrorAs(err, &expectedErr)
				s.Nil(resp)
			})
		})

		s.Run("with failure", func() {
			failureStatuses := []enumspb.WorkflowExecutionStatus{
				enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
				enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
				enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
				enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
			}

			for _, status := range failureStatuses {
				makeCurrentWorkflowConditionFailedError := func(
					requestID string,
				) error {
					return &persistence.CurrentWorkflowConditionFailedError{
						Msg: "random message",
						RequestIDs: map[string]*persistencespb.RequestIDInfo{
							requestID: {
								EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
								EventId:   common.FirstEventID,
							},
						},
						RunID:               prevRunID,
						FirstExecutionRunID: prevRunID,
						State:               enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
						Status:              status,
						LastWriteVersion:    lastWriteVersion,
						StartTime:           nil,
					}
				}

				s.Run(fmt.Sprintf("status %v", status), func() {
					s.Run("and id reuse policy ALLOW_DUPLICATE", func() {
						s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
							Return(nil, makeCurrentWorkflowConditionFailedError(prevRequestID))

						resp, err := s.historyEngine.StartWorkflowExecution(
							metrics.AddMetricsContext(context.Background()),
							makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

						var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
						s.ErrorAs(err, &expectedErr)
						s.Nil(resp)
					})

					s.Run("and id reuse policy ALLOW_DUPLICATE_FAILED_ONLY", func() {
						var currentExecutionLastRunningClock int64
						s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
							DoAndReturn(
								func(
									_ context.Context,
									request *persistence.CreateWorkflowExecutionRequest,
								) (*persistence.CreateWorkflowExecutionResponse, error) {
									// Test the case where current execution is closed after new execution's mutable state
									// snapshot is prepared in memory.
									var err error
									currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
									if err != nil {
										return nil, err
									}
									return nil, makeCurrentWorkflowConditionFailedError(prevRequestID)
								},
							)

						s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), updateExecutionRequest).
							DoAndReturn(
								func(
									_ context.Context,
									request *persistence.CreateWorkflowExecutionRequest,
								) (*persistence.CreateWorkflowExecutionResponse, error) {
									s.assertWorkflowLastRunningClockUpdated(currentExecutionLastRunningClock, request)
									return tests.CreateWorkflowExecutionResponse, nil
								},
							)

						resp, err := s.historyEngine.StartWorkflowExecution(
							metrics.AddMetricsContext(context.Background()),
							makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

						s.NoError(err)
						s.True(resp.Started)
						s.NotEqual(prevRunID, resp.GetRunId())
					})

					s.Run("and id reuse policy REJECT_DUPLICATE", func() {
						s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).
							Return(nil, makeCurrentWorkflowConditionFailedError(prevRequestID))

						resp, err := s.historyEngine.StartWorkflowExecution(
							metrics.AddMetricsContext(context.Background()),
							makeStartRequest(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

						var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
						s.ErrorAs(err, &expectedErr)
						s.Nil(resp)
					})
				})
			}
		})
	})
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_JustSignal() {
	workflowID := "wId"
	workflowType := "workflowType"
	runID := tests.RunID
	sRequest := &historyservice.SignalWithStartWorkflowExecutionRequest{
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			WorkflowId: workflowID,
		},
	}
	_, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.EqualError(err, "Missing namespace UUID.")

	namespaceID := tests.NamespaceID
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	signalName := "my signal name"
	input := payloads.EncodeString("test input")
	requestID := uuid.NewString()
	sRequest = &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:    namespaceID.String(),
			WorkflowId:   workflowID,
			WorkflowType: &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
			Identity:     identity,
			SignalName:   signalName,
			Input:        input,
			RequestId:    requestID,
		},
	}

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		workflowID, runID, log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: workflowID,
		RunId:      runID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, identity)
	_ = addWorkflowTaskScheduledEvent(ms)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	gceResponse := &persistence.GetCurrentExecutionResponse{RunID: runID}

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(gceResponse, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(err)
	s.Equal(runID, resp.GetRunId())
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_WorkflowNotExist() {
	workflowID := "wId"
	sRequest := &historyservice.SignalWithStartWorkflowExecutionRequest{
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			WorkflowId: workflowID,
		},
	}
	_, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.EqualError(err, "Missing namespace UUID.")

	namespaceID := tests.NamespaceID

	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	signalName := "my signal name"
	input := payloads.EncodeString("test input")
	requestID := uuid.NewString()

	sRequest = &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			SignalName:               signalName,
			Input:                    input,
			RequestId:                requestID,
		},
	}

	notExistErr := serviceerror.NewNotFound("Workflow not exist")

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(nil, notExistErr)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.Equal(persistence.CreateWorkflowModeBrandNew, request.Mode)
			return tests.CreateWorkflowExecutionResponse, nil
		},
	)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(err)
	s.NotNil(resp.GetRunId())
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_WorkflowNotRunning() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"

	sRequest := &historyservice.SignalWithStartWorkflowExecutionRequest{
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			WorkflowId: we.GetWorkflowId(),
		},
	}
	_, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.EqualError(err, "Missing namespace UUID.")

	namespaceID := tests.NamespaceID
	workflowID := "wId"
	runID := tests.RunID
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	signalName := "my signal name"
	input := payloads.EncodeString("test input")
	requestID := uuid.NewString()
	sRequest = &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:                    input,
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			RequestId:                requestID,
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			SignalName:               signalName,
			SignalInput:              nil,
			Control:                  "",
			RetryPolicy:              nil,
			CronSchedule:             "",
			Memo:                     nil,
			SearchAttributes:         nil,
			Header:                   nil,
		},
	}

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		workflowID, runID, log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	wfMs.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	gceResponse := &persistence.GetCurrentExecutionResponse{RunID: runID}

	var currentExecutionLastRunningClock int64
	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(gceResponse, nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.GetWorkflowExecutionRequest,
		) (*persistence.GetWorkflowExecutionResponse, error) {
			// Test the case where current execution is closed after new execution's mutable state is created in memory.
			var err error
			currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
			if err != nil {
				return nil, err
			}
			return gwmsResponse, nil
		},
	)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.Equal(persistence.CreateWorkflowModeUpdateCurrent, request.Mode)
			s.assertWorkflowLastRunningClockUpdated(currentExecutionLastRunningClock, request)
			return tests.CreateWorkflowExecutionResponse, nil
		},
	)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(err)
	s.NotNil(resp.GetRunId())
	s.NotEqual(runID, resp.GetRunId())
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_ConcurrentCreate_SurfacesError() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	namespaceID := tests.NamespaceID
	workflowID := "wId"
	runID := tests.RunID
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	signalName := "my signal name"
	input := payloads.EncodeString("test input")
	requestID := "testRequestID"
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	sRequest := &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:                    input,
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			RequestId:                requestID,
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			SignalName:               signalName,
			SignalInput:              nil,
			Control:                  "",
			RetryPolicy:              nil,
			CronSchedule:             "",
			Memo:                     nil,
			SearchAttributes:         nil,
			Header:                   nil,
		},
	}

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		workflowID, runID, log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	wfMs.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	gceResponse := &persistence.GetCurrentExecutionResponse{RunID: runID}
	workflowAlreadyStartedErr := &persistence.CurrentWorkflowConditionFailedError{
		Msg: "random message",
		RequestIDs: map[string]*persistencespb.RequestIDInfo{
			// use same requestID
			requestID: {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				EventId:   common.FirstEventID,
			},
		},
		RunID:            runID,
		State:            enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		LastWriteVersion: common.EmptyVersion,
		StartTime:        nil,
	}

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(gceResponse, nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, workflowAlreadyStartedErr)

	ctx := metrics.AddMetricsContext(context.Background())
	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(ctx, sRequest)
	s.ErrorIs(err, workflowAlreadyStartedErr)
	s.Nil(resp)
}

// signalWithStartRequestWithConflictPolicy builds a SignalWithStart carrying an explicit
// workflow id conflict policy.
func (s *engine2Suite) signalWithStartRequestWithConflictPolicy(
	workflowID string,
	requestID string,
	conflictPolicy enumspb.WorkflowIdConflictPolicy,
) *historyservice.SignalWithStartWorkflowExecutionRequest {
	return &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: tests.NamespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                tests.NamespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: "workflowType"},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: "testTaskQueue"},
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 "testIdentity",
			RequestId:                requestID,
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			WorkflowIdConflictPolicy: conflictPolicy,
			SignalName:               "my signal name",
			SignalInput:              payloads.EncodeString("test input"),
		},
	}
}

// currentRunCarryingRequestID returns mutable state for a current run that already handled a
// SignalWithStart: its id is on the started event and in the signal-requested set.
func (s *engine2Suite) currentRunCarryingRequestID(
	workflowID string,
	runID string,
	requestID string,
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
) *persistencespb.WorkflowMutableState {
	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		workflowID, runID, log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		"wType", "testTaskQueue", payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, "testIdentity")
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	wfMs.ExecutionState.State = state
	wfMs.ExecutionState.Status = status
	wfMs.ExecutionState.FirstExecutionRunId = runID
	wfMs.ExecutionState.CreateRequestId = requestID
	wfMs.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
		requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, EventId: common.FirstEventID},
	}
	wfMs.SignalRequestedIds = []string{requestID}
	return wfMs
}

// A retry with a request ID handled by the closed current run returns that run without writing,
// starting another run, or applying the signal again.
func (s *engine2Suite) TestSignalWithStartWorkflowExecution_DedupedRetry_ReturnsExistingRunWithoutWrite() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	workflowID := "wId"
	runID := tests.RunID
	requestID := uuid.NewString()
	sRequest := s.signalWithStartRequestWithConflictPolicy(workflowID, requestID,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING)

	wfMs := s.currentRunCarryingRequestID(workflowID, runID, requestID,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: runID}, nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: wfMs}, nil).AnyTimes()

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.NoError(err)
	s.Equal(runID, resp.GetRunId())
	s.Equal(runID, resp.GetFirstExecutionRunId())
	s.True(resp.GetStarted(), "started is true: this request id created the run")
}

// Deduplication precedes conflict-policy resolution, so a duplicate request ID does not terminate a
// running workflow, even with TERMINATE_EXISTING. Reusing the ID to request a restart has no effect.
func (s *engine2Suite) TestSignalWithStartWorkflowExecution_DedupedRetry_TerminateExistingDoesNotTerminate() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	workflowID := "wId"
	runID := tests.RunID
	requestID := uuid.NewString()
	sRequest := s.signalWithStartRequestWithConflictPolicy(workflowID, requestID,
		enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING)

	wfMs := s.currentRunCarryingRequestID(workflowID, runID, requestID,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: runID}, nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: wfMs}, nil).AnyTimes()

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.NoError(err)
	s.Equal(runID, resp.GetRunId(), "the running run is returned, not terminated and replaced")
	s.True(resp.GetStarted(), "started is true: this request id created the run")
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_Start_WorkflowAlreadyStarted() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	namespaceID := tests.NamespaceID
	workflowID := "wId"
	runID := tests.RunID
	workflowType := "workflowType"
	taskQueue := "testTaskQueue"
	identity := "testIdentity"
	signalName := "my signal name"
	input := payloads.EncodeString("test input")
	requestID := "testRequestID"
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	sRequest := &historyservice.SignalWithStartWorkflowExecutionRequest{
		NamespaceId: namespaceID.String(),
		SignalWithStartRequest: &workflowservice.SignalWithStartWorkflowExecutionRequest{
			Namespace:                namespaceID.String(),
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:                    input,
			WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
			WorkflowTaskTimeout:      durationpb.New(2 * time.Second),
			Identity:                 identity,
			RequestId:                requestID,
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			SignalName:               signalName,
			SignalInput:              nil,
			Control:                  "",
			RetryPolicy:              nil,
			CronSchedule:             "",
			Memo:                     nil,
			SearchAttributes:         nil,
			Header:                   nil,
		},
	}

	ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
		workflowID, runID, log.NewTestLogger())
	addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, identity)
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	wfMs.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	gceResponse := &persistence.GetCurrentExecutionResponse{RunID: runID}
	workflowAlreadyStartedErr := &persistence.CurrentWorkflowConditionFailedError{
		Msg: "random message",
		RequestIDs: map[string]*persistencespb.RequestIDInfo{
			"new request ID": {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				EventId:   common.FirstEventID,
			},
		},
		RunID:            runID,
		State:            enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		LastWriteVersion: common.EmptyVersion,
		StartTime:        nil,
	}

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(gceResponse, nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, workflowAlreadyStartedErr)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(resp)
	s.NotNil(err)
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_OrphanedCompletedCurrentExecution() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	sRequest := makeMockSignalWithStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
	var currentExecutionLastRunningClock int64
	conditionFailedErr := makeOrphanedCurrentExecutionConflict(
		s.tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	)

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetCurrentExecutionResponse{RunID: s.tv.RunID()}, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewNotFound("mutable state missing"))
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})).DoAndReturn(
		func(_ context.Context, _ *persistence.CreateWorkflowExecutionRequest) (*persistence.CreateWorkflowExecutionResponse, error) {
			var err error
			currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
			if err != nil {
				return nil, err
			}
			return nil, conditionFailedErr
		},
	)
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeUpdateCurrent &&
			request.PreviousRunID == s.tv.RunID() &&
			request.PreviousLastWriteVersion == common.EmptyVersion
	})).DoAndReturn(
		func(_ context.Context, request *persistence.CreateWorkflowExecutionRequest) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.assertWorkflowLastRunningClockUpdated(currentExecutionLastRunningClock, request)
			return tests.CreateWorkflowExecutionResponse, nil
		},
	)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.NoError(err)
	s.NotNil(resp)
	s.True(resp.Started)
	s.NotEmpty(resp.GetRunId())
	s.NotEqual(s.tv.RunID(), resp.GetRunId())
	s.Equal(resp.GetRunId(), resp.GetFirstExecutionRunId())
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_OrphanedCompletedCurrentExecution_RejectDuplicate() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	sRequest := makeMockSignalWithStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
	brandNewExecutionRequest := mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})
	conditionFailedErr := makeOrphanedCurrentExecutionConflict(
		s.tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetCurrentExecutionResponse{RunID: s.tv.RunID()}, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewNotFound("mutable state missing"))
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).Return(
		nil, conditionFailedErr)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(resp)
	var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
	s.ErrorAs(err, &alreadyStarted)
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_OrphanedCompletedCurrentExecution_EmptyRunID() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	sRequest := makeMockSignalWithStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
	conditionFailedErr := makeOrphanedCurrentExecutionConflict(
		s.tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	)
	conditionFailedErr.RunID = ""

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetCurrentExecutionResponse{RunID: s.tv.RunID()}, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewNotFound("mutable state missing"))
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})).Return(nil, conditionFailedErr)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(resp)
	var conditionFailed *persistence.CurrentWorkflowConditionFailedError
	s.ErrorAs(err, &conditionFailed)
	s.Empty(conditionFailed.RunID)
}

func (s *engine2Suite) TestSignalWithStartWorkflowExecution_OrphanedCompletedCurrentExecution_NamespaceNotActive() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	sRequest := makeMockSignalWithStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
	conditionFailedErr := makeOrphanedCurrentExecutionConflict(
		s.tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)
	conditionFailedErr.LastWriteVersion = tests.Version + 1
	s.mockClusterMetadata.EXPECT().
		ClusterNameForFailoverVersion(true, tests.Version+1).
		Return(cluster.TestAlternativeClusterName).
		AnyTimes()

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetCurrentExecutionResponse{RunID: s.tv.RunID()}, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewNotFound("mutable state missing"))
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})).Return(nil, conditionFailedErr)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(resp)
	var namespaceNotActive *serviceerror.NamespaceNotActive
	s.ErrorAs(err, &namespaceNotActive)
}

// Concurrent SignalWithStart also lands here (BrandNew vs a running current row). Don't overwrite it.
func (s *engine2Suite) TestSignalWithStartWorkflowExecution_OrphanedRunningCurrentExecution() {
	s.config.EnableWorkflowIdReuseStartTimeValidation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	sRequest := makeMockSignalWithStartRequest(s.tv, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
	brandNewExecutionRequest := mock.MatchedBy(func(request *persistence.CreateWorkflowExecutionRequest) bool {
		return request.Mode == persistence.CreateWorkflowModeBrandNew
	})
	conditionFailedErr := makeOrphanedCurrentExecutionConflict(
		s.tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	)

	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetCurrentExecutionResponse{RunID: s.tv.RunID()}, nil)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil, serviceerror.NewNotFound("mutable state missing"))
	s.mockExecutionMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), brandNewExecutionRequest).Return(
		nil, conditionFailedErr)

	resp, err := s.historyEngine.SignalWithStartWorkflowExecution(metrics.AddMetricsContext(context.Background()), sRequest)
	s.Nil(resp)
	var conditionFailed *persistence.CurrentWorkflowConditionFailedError
	s.ErrorAs(err, &conditionFailed)
}

func (s *engine2Suite) TestRecordChildExecutionCompleted() {
	childWorkflowID := "some random child workflow ID"
	childRunID := uuid.NewString()
	childWorkflowType := "some random child workflow type"
	childTaskQueueName := "some random child task queue"

	request := &historyservice.RecordChildExecutionCompletedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: childWorkflowID,
			RunId:      childRunID,
		},
		CompletionEvent: &historypb.HistoryEvent{
			EventId:   456,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
				WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{},
			},
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	// reload mutable state due to potential stale mutable state (initiated event not found)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil).Times(2)
	_, err := s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
	s.IsType(&serviceerror.NotFound{}, err)

	// add child init event
	wt := addWorkflowTaskScheduledEvent(ms)
	workflowTasksStartEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "testTaskQueue", uuid.NewString())
	wt.StartedEventID = workflowTasksStartEvent.GetEventId()
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	initiatedEvent, _ := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
		tests.ChildNamespace, tests.ChildNamespaceID, childWorkflowID, childWorkflowType, childTaskQueueName, nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
	request.ParentInitiatedId = initiatedEvent.GetEventId()
	request.ParentInitiatedVersion = initiatedEvent.GetVersion()
	request.ChildFirstExecutionRunId = childRunID

	// add child started event
	addChildWorkflowExecutionStartedEvent(ms, initiatedEvent.GetEventId(), childWorkflowID, childRunID, childWorkflowType, nil)

	wfMs = workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
	_, err = s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
	s.NoError(err)
}

func (s *engine2Suite) TestRecordChildExecutionCompleted_ChildFirstRunId() {
	childWorkflowID := "some random child workflow ID"
	childRunID := uuid.NewString()
	childWorkflowType := "some random child workflow type"
	childTaskQueueName := "some random child task queue"

	testcases := []struct {
		name            string
		childFirstRunID string
		expectedError   error
	}{
		{
			name:            "empty child first run id",
			childFirstRunID: "",
		},
		{
			name:            "child first run id is set",
			childFirstRunID: childRunID,
		},
		{
			name:            "child first run id doesnt match",
			childFirstRunID: "wrong_run_id",
			expectedError:   consts.ErrChildExecutionNotFound,
		},
	}

	for _, tc := range testcases {
		s.Run(tc.name, func() {
			request := &historyservice.RecordChildExecutionCompletedRequest{
				NamespaceId: tests.NamespaceID.String(),
				ParentExecution: &commonpb.WorkflowExecution{
					WorkflowId: tests.WorkflowID,
					RunId:      tests.RunID,
				},
				ChildExecution: &commonpb.WorkflowExecution{
					WorkflowId: childWorkflowID,
					RunId:      childRunID,
				},
				CompletionEvent: &historypb.HistoryEvent{
					EventId:   456,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
						WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{},
					},
				},
				ParentInitiatedId:      123,
				ParentInitiatedVersion: 100,
			}

			ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
			addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
			wfMs := workflow.TestCloneToProto(context.Background(), ms)
			gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

			// reload mutable state due to potential stale mutable state (initiated event not found)
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil).Times(2)
			_, err := s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
			s.IsType(&serviceerror.NotFound{}, err)

			// add child init event
			wt := addWorkflowTaskScheduledEvent(ms)
			workflowTasksStartEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "testTaskQueue", uuid.NewString())
			wt.StartedEventID = workflowTasksStartEvent.GetEventId()
			workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

			initiatedEvent, _ := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
				tests.ChildNamespace, tests.ChildNamespaceID, childWorkflowID, childWorkflowType, childTaskQueueName, nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
			request.ParentInitiatedId = initiatedEvent.GetEventId()
			request.ParentInitiatedVersion = initiatedEvent.GetVersion()
			request.ChildFirstExecutionRunId = tc.childFirstRunID

			// add child started event
			addChildWorkflowExecutionStartedEvent(ms, initiatedEvent.GetEventId(), childWorkflowID, childRunID, childWorkflowType, nil)

			wfMs = workflow.TestCloneToProto(context.Background(), ms)
			gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
			if tc.expectedError == nil {
				s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
			}
			_, err = s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
			if tc.expectedError != nil {
				s.Equal(tc.expectedError, err)
			} else {
				s.NoError(err)
			}
		})
	}
}

func (s *engine2Suite) TestRecordChildExecutionCompleted_MissingChildStartedEvent() {
	childWorkflowID := "some random child workflow ID"
	childRunID := uuid.NewString()
	childWorkflowType := "some random child workflow type"
	childTaskQueueName := "some random child task queue"

	request := &historyservice.RecordChildExecutionCompletedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: childWorkflowID,
			RunId:      childRunID,
		},
		CompletionEvent: &historypb.HistoryEvent{
			EventId:   456,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
				WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{},
			},
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	// add child init event
	wt := addWorkflowTaskScheduledEvent(ms)
	workflowTasksStartEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "testTaskQueue", uuid.NewString())
	wt.StartedEventID = workflowTasksStartEvent.GetEventId()
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	initiatedEvent, _ := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
		tests.ChildNamespace, tests.ChildNamespaceID, childWorkflowID, childWorkflowType, childTaskQueueName, nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
	request.ParentInitiatedId = initiatedEvent.GetEventId()
	request.ParentInitiatedVersion = initiatedEvent.GetVersion()
	request.ChildFirstExecutionRunId = childRunID

	// started event not found, should automatically be added
	wfMs = workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(initiatedEvent, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
	_, err := s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
	s.NoError(err)
}

func (s *engine2Suite) TestRecordChildExecutionCompleted_MissingChildStartedEvent_ChildFirstRunId() {
	childWorkflowID := "some random child workflow ID"
	childRunID := uuid.NewString()
	childWorkflowType := "some random child workflow type"
	childTaskQueueName := "some random child task queue"

	testcases := []struct {
		name            string
		childFirstRunID string
	}{
		{
			name:            "empty child first run id",
			childFirstRunID: "",
		},
		{
			name:            "child first run id is same as current run id",
			childFirstRunID: childRunID,
		},
		{
			name:            "child first run id is different",
			childFirstRunID: "wrong_run_id",
		},
	}

	for _, tc := range testcases {
		s.Run(tc.name, func() {
			request := &historyservice.RecordChildExecutionCompletedRequest{
				NamespaceId: tests.NamespaceID.String(),
				ParentExecution: &commonpb.WorkflowExecution{
					WorkflowId: tests.WorkflowID,
					RunId:      tests.RunID,
				},
				ChildExecution: &commonpb.WorkflowExecution{
					WorkflowId: childWorkflowID,
					RunId:      childRunID,
				},
				CompletionEvent: &historypb.HistoryEvent{
					EventId:   456,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
						WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{},
					},
				},
				ParentInitiatedId:      123,
				ParentInitiatedVersion: 100,
			}

			ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
			addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
			wfMs := workflow.TestCloneToProto(context.Background(), ms)
			gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

			// add child init event
			wt := addWorkflowTaskScheduledEvent(ms)
			workflowTasksStartEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "testTaskQueue", uuid.NewString())
			wt.StartedEventID = workflowTasksStartEvent.GetEventId()
			workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

			initiatedEvent, _ := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
				tests.ChildNamespace, tests.ChildNamespaceID, childWorkflowID, childWorkflowType, childTaskQueueName, nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
			request.ParentInitiatedId = initiatedEvent.GetEventId()
			request.ParentInitiatedVersion = initiatedEvent.GetVersion()
			request.ChildFirstExecutionRunId = tc.childFirstRunID

			// started event not found, should automatically be added
			wfMs = workflow.TestCloneToProto(context.Background(), ms)
			gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
			s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(initiatedEvent, nil)
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
			_, err := s.historyEngine.RecordChildExecutionCompleted(metrics.AddMetricsContext(context.Background()), request)
			s.NoError(err)
		})
	}
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_ResendChildAsync() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	syncRequest := &adminservice.SyncWorkflowStateRequest{
		NamespaceId: request.NamespaceId,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: request.WorkflowExecution.WorkflowId,
			RunId:      request.WorkflowExecution.RunId,
		},
		TargetClusterId: int32(cluster.TestAlternativeClusterInitialFailoverVersion),
		ArchetypeId:     chasm.WorkflowArchetypeID,
	}
	syncResponse := &adminservice.SyncWorkflowStateResponse{
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{
			StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
				SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
					State: &persistencespb.WorkflowMutableState{},
				},
			},
		},
	}
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), syncRequest).Return(syncResponse, nil)
	s.mockWorkflowStateReplicator.EXPECT().ReplicateVersionedTransition(
		gomock.Any(),
		chasm.WorkflowArchetypeID,
		syncResponse.VersionedTransitionArtifact,
		cluster.TestCurrentClusterName,
	).Return(nil)

	ms := workflow.TestGlobalMutableState(
		s.historyEngine.shardContext,
		s.mockEventsCache,
		log.NewTestLogger(),
		tests.Version,
		tests.WorkflowID,
		tests.RunID,
	)
	addWorkflowExecutionStartedEvent(
		ms,
		request.WorkflowExecution,
		"wType",
		"testTaskQueue",
		payloads.EncodeString("input"),
		25*time.Second,
		20*time.Second,
		200*time.Second,
		"identity",
	)
	_, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	resendVerified := make(chan struct{})
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			close(resendVerified)
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(s.T().Context(), ms)}, nil
		},
	)

	err = s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)

	select {
	case <-resendVerified:
	case <-time.After(10 * time.Second):
		s.Fail("background child resend was not re-verified")
	}
	await.RequireTrue(s.T(), func() bool {
		return len(parentChildOutcomes(capture)) >= 3
	}, await.PollFixed(10*time.Millisecond))
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeSucceeded),
	}, parentChildOutcomes(capture))
	records := parentChildRecords(capture)
	details := wideEventDetails(records[1])
	attributes := wideEventAttributes(records[1])
	s.Equal(wideevents.ParentChildPhaseChildResend, details["phase"])
	s.Equal(request.GetNamespaceId(), details["child_namespace_id"])
	s.Equal(request.GetWorkflowExecution().GetWorkflowId(), details["child_workflow_id"])
	s.Equal(request.GetWorkflowExecution().GetRunId(), details["child_run_id"])
	s.Equal(util.ErrorType(&serviceerror.NotFound{}), details["initial_error_type"])
	s.Equal("sync_workflow_state", details["stage"])
	s.Equal(cluster.TestCurrentClusterName, attributes["source_cluster"].AsString())
	s.Equal(string(wideevents.ReplicationApplied), wideEventAttributes(records[2])["phase"].AsString())
	s.Equal(wideevents.ParentChildOutcomeVerified, wideEventAttributes(records[2])["outcome"].AsString())
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_ResendChildSourceNotFound() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("child missing on source"))

	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))
	await.RequireTrue(s.T(), func() bool {
		return len(parentChildOutcomes(capture)) >= 3
	}, await.PollFixed(10*time.Millisecond))
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeSourceNotFound),
	}, parentChildOutcomes(capture))
	record := parentChildRecords(capture)[2]
	s.Equal(string(wideevents.ReplicationApplied), wideEventAttributes(record)["phase"].AsString())
	s.Equal(wideevents.ParentChildOutcomeVerified, wideEventAttributes(record)["outcome"].AsString())
	s.Equal(util.ErrorType(serviceerror.NewNotFound("")), wideEventDetails(record)["error_type"])
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_NilSchedulerResendsSynchronously() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	scheduler := s.historyEngine.workflowResendScheduler
	s.historyEngine.workflowResendScheduler = nil
	s.T().Cleanup(func() {
		s.historyEngine.workflowResendScheduler = scheduler
	})

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewUnavailable("source cluster unavailable"))

	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.Unavailable))
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_ResendsChildWhenWorkflowNotReady() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	scheduler := s.historyEngine.workflowResendScheduler
	s.historyEngine.workflowResendScheduler = nil
	s.T().Cleanup(func() {
		s.historyEngine.workflowResendScheduler = scheduler
	})

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}

	ms := workflow.TestGlobalMutableState(
		s.historyEngine.shardContext,
		s.mockEventsCache,
		log.NewTestLogger(),
		tests.Version,
		tests.WorkflowID,
		tests.RunID,
	)
	addWorkflowExecutionStartedEvent(
		ms,
		request.WorkflowExecution,
		"wType",
		"testTaskQueue",
		payloads.EncodeString("input"),
		25*time.Second,
		20*time.Second,
		200*time.Second,
		"identity",
	)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(s.T().Context(), ms)},
		nil,
	)

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewUnavailable("source cluster unavailable"))

	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.Unavailable))
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_SkipsResendForRemovedNamespace() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	namespaceID := namespace.ID(uuid.NewString())
	initialNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "removed-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	removedNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "removed-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          []string{cluster.TestAlternativeClusterName},
		},
		tests.Version,
	)
	resendChecked := make(chan struct{})
	gomock.InOrder(
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).Return(initialNamespaceEntry, nil),
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).DoAndReturn(
			func(namespace.ID) (*namespace.Namespace, error) {
				close(resendChecked)
				return removedNamespaceEntry, nil
			},
		),
	)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: namespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}
	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
	select {
	case <-resendChecked:
	case <-time.After(10 * time.Second):
		s.Fail("background child resend did not check namespace membership")
	}
	s.resendScheduler.InitiateShutdown()
	s.resendScheduler.WaitShutdown()
	metricSnapshot := capture.Snapshot()
	s.Require().Len(metricSnapshot[metrics.ChildWorkflowResendAttempts.Name()], 1)
	s.Require().Empty(metricSnapshot[metrics.ChildWorkflowResendFailures.Name()])
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_SkipsApplyWhenActiveClusterChanges() {
	s.config.EnableChildWorkflowResend = func() bool { return true }

	namespaceID := namespace.ID(uuid.NewString())
	initialNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "failover-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestCurrentClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	failedOverNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "failover-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	failedOver := make(chan struct{})
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).DoAndReturn(
		func(namespace.ID) (*namespace.Namespace, error) {
			select {
			case <-failedOver:
				return failedOverNamespaceEntry, nil
			default:
				return initialNamespaceEntry, nil
			}
		},
	).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: namespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	syncResponse := &adminservice.SyncWorkflowStateResponse{
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{},
	}
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), protomock.Eq(&adminservice.SyncWorkflowStateRequest{
		NamespaceId: request.NamespaceId,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: request.WorkflowExecution.WorkflowId,
			RunId:      request.WorkflowExecution.RunId,
		},
		TargetClusterId: int32(cluster.TestAlternativeClusterInitialFailoverVersion),
		ArchetypeId:     chasm.WorkflowArchetypeID,
	})).DoAndReturn(
		func(context.Context, *adminservice.SyncWorkflowStateRequest, ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(failedOver)
			return syncResponse, nil
		},
	)

	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
	select {
	case <-failedOver:
	case <-time.After(10 * time.Second):
		s.Fail("background child resend did not reach the source cluster")
	}
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_ResendChildDeduped() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	eventCapture := s.parentChildEventCapture
	metricsHandler := metricstest.NewCaptureHandler()
	metricsCapture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(metricsCapture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{}).AnyTimes()

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	entered := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *adminservice.SyncWorkflowStateRequest, _ ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			close(finished)
			return nil, serviceerror.NewUnavailable("source cluster unavailable")
		}).Times(1)

	ctx := metrics.AddMetricsContext(s.T().Context())
	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(ctx, request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		s.Fail("first child resend did not reach the source cluster")
	}

	err = s.historyEngine.VerifyFirstWorkflowTaskScheduled(ctx, request)
	s.ErrorAs(err, &notFound)
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeDeduplicated),
	}, parentChildOutcomes(eventCapture))

	close(release)
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		s.Fail("background child resend did not finish")
	}
	await.RequireTrue(s.T(), func() bool {
		return len(parentChildOutcomes(eventCapture)) >= 4
	}, await.PollFixed(10*time.Millisecond))
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeDeduplicated),
		string(wideevents.ParentChildOutcomeFailed),
	}, parentChildOutcomes(eventCapture))
	s.resendScheduler.InitiateShutdown()
	s.resendScheduler.WaitShutdown()
	metricSnapshot := metricsCapture.Snapshot()
	s.Require().Len(metricSnapshot[metrics.ChildWorkflowResendAttempts.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ChildWorkflowResendSkipped.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ChildWorkflowResendFailures.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ChildWorkflowResendLatency.Name()], 1)
}

func (s *engine2Suite) TestVerifyFirstWorkflowTaskScheduled_ResendChildLimited() {
	s.config.EnableChildWorkflowResend = func() bool { return true }
	s.config.WorkflowResendHostMaxInFlight = func() int { return 0 }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture

	request := &historyservice.VerifyFirstWorkflowTaskScheduledRequest{
		NamespaceId: tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ResendChild: true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	err := s.historyEngine.VerifyFirstWorkflowTaskScheduled(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))
	s.Require().Equal([]string{string(wideevents.ParentChildOutcomeLimited)}, parentChildOutcomes(capture))
	details := wideEventDetails(parentChildRecords(capture)[0])
	s.Equal(wideevents.ParentChildPhaseChildResend, details["phase"])
	s.Equal(util.ErrorType(&serviceerror.NotFound{}), details["initial_error_type"])
	s.NotContains(details, "max_in_flight")
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_WorkflowNotExist() {

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.IsType(&serviceerror.NotFound{}, err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParent() {
	// Inline resend: the RPC pulls and re-verifies before returning.
	s.config.EnableAsyncParentWorkflowResend = func() bool { return false }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture
	metricsHandler := metricstest.NewCaptureHandler()
	metricsCapture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(metricsCapture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	// Add expectation for SyncWorkflowState
	req := &adminservice.SyncWorkflowStateRequest{
		NamespaceId: request.NamespaceId,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: request.ParentExecution.WorkflowId,
			RunId:      request.ParentExecution.RunId,
		},
		VersionedTransition: nil,
		VersionHistories:    nil,
		TargetClusterId:     int32(cluster.TestAlternativeClusterInitialFailoverVersion),
		ArchetypeId:         chasm.WorkflowArchetypeID,
	}
	resp := &adminservice.SyncWorkflowStateResponse{
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{
			StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
				SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
					State: &persistencespb.WorkflowMutableState{
						Checksum: &persistencespb.Checksum{
							Value: []byte("test-checksum"),
						},
					},
				},
			},
		},
	}
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(
		gomock.Any(),
		req,
	).Return(resp, nil)
	s.mockWorkflowStateReplicator.EXPECT().ReplicateVersionedTransition(gomock.Any(), chasm.WorkflowArchetypeID, resp.VersionedTransitionArtifact, cluster.TestCurrentClusterName).Return(nil)

	// The parent can land as a zombie after conflict resolution; preserve that state in the event.
	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	ms.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
	ms.GetExecutionInfo().VersionHistories = &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte{4, 5, 6},
				Items: []*historyspb.VersionHistoryItem{
					{EventId: 456, Version: 100},
				},
			},
		},
	}

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.Require().NoError(err)

	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeSucceeded),
	}, parentChildOutcomes(capture))
	records := parentChildRecords(capture)
	s.Require().Len(records, 2)
	attributes := wideEventAttributes(records[0])
	details := wideEventDetails(records[0])
	s.Equal(string(wideevents.ReplicationExecuting), attributes["phase"].AsString())
	s.Equal(wideevents.ParentChildPhaseParentResend, details["phase"])
	s.Equal(cluster.TestAlternativeClusterName, details["local_cluster"])
	s.Equal(int64(1), attributes["shard"].AsInt64())
	s.Equal(request.GetParentExecution().GetWorkflowId(), attributes["workflow_id"].AsString())
	s.Equal(request.GetParentExecution().GetWorkflowId(), details["parent_workflow_id"])
	s.Equal(request.GetChildExecution().GetWorkflowId(), details["child_workflow_id"])
	s.InDelta(float64(request.GetParentInitiatedId()), details["parent_initiated_id"], 0)
	s.InDelta(float64(request.GetParentInitiatedVersion()), details["parent_initiated_version"], 0)
	s.Equal(cluster.TestCurrentClusterName, attributes["source_cluster"].AsString())
	s.Equal(util.ErrorType(&serviceerror.NotFound{}), details["initial_error_type"])
	s.Equal("sync_workflow_state", details["stage"])
	s.Equal(string(wideevents.ReplicationApplied), wideEventAttributes(records[1])["phase"].AsString())
	s.Equal(wideevents.ParentChildOutcomeVerified, wideEventAttributes(records[1])["outcome"].AsString())
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE.String(), wideEventDetails(records[1])["parent_workflow_state"])

	// Source NotFound is a terminal, successful outcome: there is no parent state left to pull.
	sourceMissingRequest := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: request.GetNamespaceId(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: "parent missing on source",
			RunId:      uuid.NewString(),
		},
		ChildExecution:         request.GetChildExecution(),
		ParentInitiatedId:      request.GetParentInitiatedId(),
		ParentInitiatedVersion: request.GetParentInitiatedVersion(),
		ResendParent:           true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(
		gomock.Any(),
		&adminservice.SyncWorkflowStateRequest{
			NamespaceId: sourceMissingRequest.NamespaceId,
			Execution:   sourceMissingRequest.ParentExecution,
			ArchetypeId: chasm.WorkflowArchetypeID,
			TargetClusterId: int32(
				cluster.TestAlternativeClusterInitialFailoverVersion,
			),
		},
	).Return(nil, serviceerror.NewNotFound("parent missing on source"))

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), sourceMissingRequest)
	s.Require().NoError(err)
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeSucceeded),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeSourceNotFound),
	}, parentChildOutcomes(capture))
	sourceNotFoundRecord := parentChildRecords(capture)[3]
	s.Equal(string(wideevents.ReplicationApplied), wideEventAttributes(sourceNotFoundRecord)["phase"].AsString())
	s.Equal(wideevents.ParentChildOutcomeVerified, wideEventAttributes(sourceNotFoundRecord)["outcome"].AsString())
	sourceNotFoundDetails := wideEventDetails(sourceNotFoundRecord)
	s.Equal(util.ErrorType(serviceerror.NewNotFound("")), sourceNotFoundDetails["error_type"])
	metricSnapshot := metricsCapture.Snapshot()
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendAttempts.Name()], 2)
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendLatency.Name()], 2)
	s.Require().Empty(metricSnapshot[metrics.ParentWorkflowResendFailures.Name()])
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentInlinePreservesNamespaceNotFound() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return false }

	namespaceID := namespace.ID(uuid.NewString())
	namespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "missing-parent-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	namespaceNotFoundErr := serviceerror.NewNamespaceNotFound(namespaceID.String())
	guardChecked := make(chan struct{})
	gomock.InOrder(
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).Return(namespaceEntry, nil),
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).DoAndReturn(
			func(namespace.ID) (*namespace.Namespace, error) {
				close(guardChecked)
				return nil, namespaceNotFoundErr
			},
		),
	)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).Times(0)
	s.mockWorkflowStateReplicator.EXPECT().ReplicateVersionedTransition(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Times(0)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: namespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(
		metrics.AddMetricsContext(s.T().Context()),
		request,
	)
	s.Require().Same(namespaceNotFoundErr, err)
	select {
	case <-guardChecked:
	default:
		s.Fail("inline parent resend did not reach the namespace guard")
	}
}

// Async resend: the RPC returns the verification error immediately and the pull runs in the
// background.
func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentAsync() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}

	// Parent is absent locally, so verification fails and a resend is eligible.
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{}).AnyTimes()

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	// Signal when the background resend lands, so assertions do not race the goroutine.
	syncCalled := make(chan struct{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *adminservice.SyncWorkflowStateRequest, ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(syncCalled)
			return nil, serviceerror.NewUnavailable("source cluster unavailable")
		}).Times(1)

	// The RPC itself returns the verification error without waiting for the resend.
	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)

	select {
	case <-syncCalled:
	case <-time.After(10 * time.Second):
		s.Fail("background resend did not call SyncWorkflowState")
	}
	await.RequireTrue(s.T(), func() bool {
		return len(parentChildOutcomes(capture)) >= 3
	}, await.PollFixed(10*time.Millisecond))
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeFailed),
	}, parentChildOutcomes(capture))
	records := parentChildRecords(capture)
	attributes := wideEventAttributes(records[2])
	details := wideEventDetails(records[2])
	s.Equal(util.ErrorType(serviceerror.NewUnavailable("source cluster unavailable")), details["error_type"])
	s.Equal(util.ErrorType(&serviceerror.NotFound{}), details["initial_error_type"])
	s.Equal("sync_workflow_state", details["stage"])
	s.Equal(cluster.TestCurrentClusterName, attributes["source_cluster"].AsString())
	_, missing := s.resendScheduler.SourceNotFound(definition.NewWorkflowKey(
		request.NamespaceId,
		request.ParentExecution.WorkflowId,
		request.ParentExecution.RunId,
	))
	s.False(missing)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentAsyncSourceNotFound() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}
	parentKey := definition.NewWorkflowKey(request.NamespaceId, request.ParentExecution.WorkflowId, request.ParentExecution.RunId)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{}).AnyTimes()

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("parent removed on source")).Times(1)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
	await.RequireTrue(s.T(), func() bool {
		missingOn, ok := s.resendScheduler.SourceNotFound(parentKey)
		return ok && missingOn == cluster.TestCurrentClusterName
	}, await.PollFixed(10*time.Millisecond))

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.Require().NoError(err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentAsyncSourceNotFoundOnPreviousSource() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}
	parentKey := definition.NewWorkflowKey(request.NamespaceId, request.ParentExecution.WorkflowId, request.ParentExecution.RunId)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{}).AnyTimes()

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	// The namespace has since moved to a source that may still have the parent.
	s.resendScheduler.MarkSourceNotFound(parentKey, "previous source")
	syncCalled := make(chan struct{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *adminservice.SyncWorkflowStateRequest, ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(syncCalled)
			return nil, serviceerror.NewUnavailable("source cluster unavailable")
		}).Times(1)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
	select {
	case <-syncCalled:
	case <-time.After(10 * time.Second):
		s.Fail("resend did not reach the current source")
	}
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentAsyncSourceNotFoundLocalParent() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	wt := addWorkflowTaskScheduledEvent(ms)
	workflowTaskStartedEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "testTaskQueue", uuid.NewString())
	wt.StartedEventID = workflowTaskStartedEvent.GetEventId()
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")
	initiatedEvent, _ := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
		tests.ChildNamespace, tests.ChildNamespaceID, "child workflowId", "child workflow type", "child task queue", nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil).Times(2)
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("parent removed on source")).Times(1)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      uuid.NewString(),
		},
		ParentInitiatedId:      initiatedEvent.GetEventId(),
		ParentInitiatedVersion: initiatedEvent.GetVersion(),
		ResendParent:           true,
	}
	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	var notReady *serviceerror.WorkflowNotReady
	s.ErrorAs(err, &notReady)
	parentKey := definition.NewWorkflowKey(request.NamespaceId, tests.WorkflowID, tests.RunID)
	await.RequireTrue(s.T(), func() bool {
		missingOn, ok := s.resendScheduler.SourceNotFound(parentKey)
		return ok && missingOn == cluster.TestCurrentClusterName
	}, await.PollFixed(10*time.Millisecond))

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.Require().NoError(err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentLimited() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }
	s.config.WorkflowResendHostMaxInFlight = func() int { return 0 }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	var notFound *serviceerror.NotFound
	s.Require().ErrorAs(err, &notFound)
	s.Require().Equal([]string{string(wideevents.ParentChildOutcomeLimited)}, parentChildOutcomes(capture))
	details := wideEventDetails(parentChildRecords(capture)[0])
	s.Equal(util.ErrorType(&serviceerror.NotFound{}), details["initial_error_type"])
	s.NotContains(details, "max_in_flight")
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_SkipsResendForRemovedNamespace() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	namespaceID := namespace.ID(uuid.NewString())
	initialNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "removed-parent-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	removedNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "removed-parent-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          []string{cluster.TestAlternativeClusterName},
		},
		tests.Version,
	)
	guardChecked := make(chan struct{})
	gomock.InOrder(
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).Return(initialNamespaceEntry, nil),
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).DoAndReturn(
			func(namespace.ID) (*namespace.Namespace, error) {
				close(guardChecked)
				return removedNamespaceEntry, nil
			},
		),
	)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).Times(0)
	s.mockWorkflowStateReplicator.EXPECT().ReplicateVersionedTransition(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Times(0)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: namespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(
		metrics.AddMetricsContext(s.T().Context()),
		request,
	)
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))

	select {
	case <-guardChecked:
	case <-time.After(10 * time.Second):
		s.Fail("background parent resend did not check namespace membership")
	}
	s.resendScheduler.InitiateShutdown()
	s.resendScheduler.WaitShutdown()
	metricSnapshot := capture.Snapshot()
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendAttempts.Name()], 1)
	s.Require().Empty(metricSnapshot[metrics.ParentWorkflowResendFailures.Name()])
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentAsyncSkipsApplyAfterFailover() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }

	namespaceID := namespace.ID(uuid.NewString())
	initialNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "parent-resend-failover-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestCurrentClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	failedOverNamespaceEntry := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: namespaceID.String(), Name: "parent-resend-failover-namespace"},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          cluster.TestAllClusterNames,
		},
		tests.Version,
	)
	failedOver := make(chan struct{})
	secondGuardLookup := make(chan struct{}, 1)
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(namespaceID).DoAndReturn(
		func(namespace.ID) (*namespace.Namespace, error) {
			select {
			case <-failedOver:
				select {
				case secondGuardLookup <- struct{}{}:
				default:
				}
				return failedOverNamespaceEntry, nil
			default:
				return initialNamespaceEntry, nil
			}
		},
	).AnyTimes()

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: namespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo)
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	syncResponse := &adminservice.SyncWorkflowStateResponse{
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{},
	}
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), protomock.Eq(&adminservice.SyncWorkflowStateRequest{
		NamespaceId: request.NamespaceId,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: request.ParentExecution.WorkflowId,
			RunId:      request.ParentExecution.RunId,
		},
		TargetClusterId: int32(cluster.TestAlternativeClusterInitialFailoverVersion),
		ArchetypeId:     chasm.WorkflowArchetypeID,
	})).DoAndReturn(
		func(context.Context, *adminservice.SyncWorkflowStateRequest, ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(failedOver)
			return syncResponse, nil
		},
	)
	s.mockWorkflowStateReplicator.EXPECT().ReplicateVersionedTransition(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Times(0)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))

	select {
	case <-secondGuardLookup:
	case <-time.After(10 * time.Second):
		s.Fail("background parent resend did not recheck namespace state after SyncWorkflowState")
	}
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_HostAtCapacity() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }
	s.config.WorkflowResendHostMaxInFlight = func() int { return 0 }
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ResendParent: true,
	}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{})

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(s.T().Context()), request)
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))
	s.Require().Len(capture.Snapshot()[metrics.ParentWorkflowResendLimited.Name()], 1)
}

// TestVerifyChildExecutionCompletionRecorded_ResendParentDeduped asserts that a second attempt for
// the same parent does not start a concurrent resend while the first is still running.
func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_ResendParentDeduped() {
	s.config.EnableAsyncParentWorkflowResend = func() bool { return true }
	s.config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	capture := s.parentChildEventCapture
	metricsHandler := metricstest.NewCaptureHandler()
	metricsCapture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(metricsCapture)
	s.mockShard.SetMetricsHandler(metricsHandler)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
		ResendParent:           true,
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, &serviceerror.NotFound{}).AnyTimes()

	mockClusterMetadata := cluster.NewMockMetadata(s.controller)
	mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestAlternativeClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.SetClusterMetadata(mockClusterMetadata)

	// Times(1): only one resend may reach the source. It blocks so the second attempt overlaps.
	entered := make(chan struct{})
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	s.mockShard.Resource.RemoteAdminClient.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *adminservice.SyncWorkflowStateRequest, _ ...grpc.CallOption) (*adminservice.SyncWorkflowStateResponse, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, serviceerror.NewUnavailable("source cluster unavailable")
		}).Times(1)

	ctx := metrics.AddMetricsContext(context.Background())
	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(ctx, request)
	s.Error(err)

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		s.Fail("first resend did not reach the source cluster")
	}

	// Second attempt while the first is in flight: must not start another resend.
	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(ctx, request)
	s.Error(err)
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeDeduplicated),
	}, parentChildOutcomes(capture))
	deduplicatedRecord := parentChildRecords(capture)[2]
	s.Equal(string(wideevents.ReplicationExecuting), wideEventAttributes(deduplicatedRecord)["phase"].AsString())

	close(release)
	released = true
	await.RequireTrue(s.T(), func() bool {
		return len(parentChildOutcomes(capture)) >= 4
	}, await.PollFixed(10*time.Millisecond))
	s.Require().Equal([]string{
		string(wideevents.ParentChildOutcomeScheduled),
		string(wideevents.ParentChildOutcomeStarted),
		string(wideevents.ParentChildOutcomeDeduplicated),
		string(wideevents.ParentChildOutcomeFailed),
	}, parentChildOutcomes(capture))
	s.resendScheduler.InitiateShutdown()
	s.resendScheduler.WaitShutdown()
	metricSnapshot := metricsCapture.Snapshot()
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendAttempts.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendSkipped.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendFailures.Name()], 1)
	s.Require().Len(metricSnapshot[metrics.ParentWorkflowResendLatency.Name()], 1)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_WorkflowClosed() {

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.ParentNamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	_, err := ms.AddTimeoutWorkflowEvent(
		enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
		uuid.NewString(),
	)
	s.NoError(err)

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.NoError(err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_InitiatedEventNotFound() {

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: 100,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.IsType(&serviceerror.WorkflowNotReady{}, err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_InitiatedEventFoundOnNonCurrentBranch() {

	inititatedVersion := tests.Version - 100
	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: "child workflowId",
			RunId:      "child runId",
		},
		ParentInitiatedId:      123,
		ParentInitiatedVersion: inititatedVersion,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	ms.GetExecutionInfo().VersionHistories = &historyspb.VersionHistories{
		CurrentVersionHistoryIndex: 0,
		Histories: []*historyspb.VersionHistory{
			{
				BranchToken: []byte{1, 2, 3},
				Items: []*historyspb.VersionHistoryItem{
					{EventId: 100, Version: inititatedVersion},
					{EventId: 456, Version: tests.Version},
				},
			},
			{
				BranchToken: []byte{4, 5, 6},
				Items: []*historyspb.VersionHistoryItem{
					{EventId: 456, Version: inititatedVersion},
				},
			},
		},
	}

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.Require().NoError(err)
}

func (s *engine2Suite) TestVerifyChildExecutionCompletionRecorded_InitiatedEventFoundOnCurrentBranch() {

	taskQueueName := "testTaskQueue"

	childWorkflowID := "some random child workflow ID"
	childRunID := uuid.NewString()
	childWorkflowType := "some random child workflow type"
	childTaskQueueName := "some random child task queue"

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	addWorkflowExecutionStartedEvent(ms, &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}, "wType", taskQueueName, payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	wt := addWorkflowTaskScheduledEvent(ms)
	workflowTasksStartEvent := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = workflowTasksStartEvent.GetEventId()
	workflowTaskCompletedEvent := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, wt.StartedEventID, "some random identity")
	initiatedEvent, ci := addStartChildWorkflowExecutionInitiatedEvent(ms, workflowTaskCompletedEvent.GetEventId(),
		tests.ChildNamespace, tests.ChildNamespaceID, childWorkflowID, childWorkflowType, childTaskQueueName, nil, 1*time.Second, 1*time.Second, 1*time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)

	request := &historyservice.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: tests.NamespaceID.String(),
		ParentExecution: &commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		ChildExecution: &commonpb.WorkflowExecution{
			WorkflowId: childWorkflowID,
			RunId:      childRunID,
		},
		ParentInitiatedId:      initiatedEvent.GetEventId(),
		ParentInitiatedVersion: initiatedEvent.GetVersion(),
	}

	// child workflow not started in mutable state
	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err := s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.IsType(&serviceerror.WorkflowNotReady{}, err)

	// child workflow started but not completed
	addChildWorkflowExecutionStartedEvent(ms, initiatedEvent.GetEventId(), childWorkflowID, childRunID, childWorkflowType, nil)

	wfMs = workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.IsType(&serviceerror.WorkflowNotReady{}, err)

	// child completion recorded
	addChildWorkflowExecutionCompletedEvent(
		ms,
		ci.InitiatedEventId,
		&commonpb.WorkflowExecution{
			WorkflowId: childWorkflowID,
			RunId:      childRunID,
		},
		&historypb.WorkflowExecutionCompletedEventAttributes{
			Result:                       payloads.EncodeString("some random child workflow execution result"),
			WorkflowTaskCompletedEventId: workflowTaskCompletedEvent.GetEventId(),
		},
	)

	wfMs = workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse = &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)

	_, err = s.historyEngine.VerifyChildExecutionCompletionRecorded(metrics.AddMetricsContext(context.Background()), request)
	s.NoError(err)
}

func (s *engine2Suite) TestRefreshWorkflowTasks() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	ms := workflow.TestGlobalMutableState(s.historyEngine.shardContext, s.mockEventsCache, log.NewTestLogger(), tests.Version, tests.WorkflowID, tests.RunID)
	startEvent := addWorkflowExecutionStartedEvent(ms, execution, "wType", "testTaskQueue", payloads.EncodeString("input"), 25*time.Second, 20*time.Second, 200*time.Second, "identity")
	startVersion := startEvent.GetVersion()
	timeoutEvent, err := ms.AddTimeoutWorkflowEvent(
		enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
		uuid.NewString(),
	)
	s.NoError(err)

	wfMs := workflow.TestCloneToProto(context.Background(), ms)
	gwmsResponse := &persistence.GetWorkflowExecutionResponse{State: wfMs}
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(gwmsResponse, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		events.EventKey{
			NamespaceID: tests.NamespaceID,
			WorkflowID:  execution.GetWorkflowId(),
			RunID:       execution.GetRunId(),
			EventID:     common.FirstEventID,
			Version:     startVersion,
			ShardUUID:   s.mockShard.GetOwner(),
		},
		common.FirstEventID,
		gomock.Any(),
	).Return(startEvent, nil).AnyTimes()
	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		events.EventKey{
			NamespaceID: tests.NamespaceID,
			WorkflowID:  execution.GetWorkflowId(),
			RunID:       execution.GetRunId(),
			EventID:     timeoutEvent.GetEventId(),
			Version:     startVersion,
			ShardUUID:   s.mockShard.GetOwner(),
		},
		timeoutEvent.GetEventId(),
		gomock.Any(),
	).Return(startEvent, nil).AnyTimes()

	err = s.historyEngine.RefreshWorkflowTasks(metrics.AddMetricsContext(context.Background()), tests.NamespaceID, execution, chasm.WorkflowArchetypeID)
	s.NoError(err)
}

func (s *engine2Suite) getMutableState(namespaceID namespace.ID, we *commonpb.WorkflowExecution) historyi.MutableState {
	weContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		namespaceID,
		we,
		locks.PriorityHigh,
	)
	if err != nil {
		return nil
	}
	defer release(nil)

	return weContext.(*workflow.ContextImpl).MutableState
}

func (s *engine2Suite) assertWorkflowLastRunningClockUpdated(
	currentExecutionLastRunningClock int64,
	request *persistence.CreateWorkflowExecutionRequest,
) {
	updatedLastRunningClock := request.NewWorkflowSnapshot.ExecutionInfo.LastRunningClock
	s.Less(currentExecutionLastRunningClock, updatedLastRunningClock)
	s.NotEmpty(request.NewWorkflowEvents)

	lastBatch := request.NewWorkflowEvents[len(request.NewWorkflowEvents)-1]
	s.NotEmpty(lastBatch.Events)
	lastEvent := lastBatch.Events[len(lastBatch.Events)-1]
	s.Equal(updatedLastRunningClock, lastEvent.GetTaskId())
}

type createWorkflowExecutionRequestMatcher struct {
	f func(request *persistence.CreateWorkflowExecutionRequest) bool
}

func (m *createWorkflowExecutionRequestMatcher) Matches(x any) bool {
	request, ok := x.(*persistence.CreateWorkflowExecutionRequest)
	if !ok {
		return false
	}
	return m.f(request)
}

func (m *createWorkflowExecutionRequestMatcher) String() string {
	return "CreateWorkflowExecutionRequest match condition"
}

/*
TestRecordWorkflowTaskStartedBindsMultiSessionWorker tests a workflow task start by a session worker, after one
completed workflow task. Every case runs for a multi-session worker; the single-session cases repeat them for a
single-session worker whose stable identity is the same queue name:
 1. Start from the normal queue for an unbound workflow, or for one bound to worker X; or start from the worker's own
    sticky queue for a workflow bound to it.
 2. An unbound workflow: the worker gets full history, since a worker coming from the normal queue has nothing cached,
    and the persisted state binds the workflow to it, with no sticky schedule-to-start timeout. The same holds when
    Matching retries that start.
 3. A workflow bound to the polling worker, polled on its sticky queue: the worker gets only the events after its last
    completed workflow task, and the binding is unchanged, also when an older client leaves the poll's kind unset or
    Matching retries the start.
 4. A workflow bound to X: the start is rejected as obsolete and nothing is persisted, since X takes the original.
*/
func (s *engine2Suite) TestRecordWorkflowTaskStartedBindsMultiSessionWorker() {
	const workerQueue = "worker-y-sticky"
	for _, tc := range []struct {
		name         string
		boundTo      string
		pollSticky   bool
		unsetKind    bool
		retry        bool
		single       bool
		wantPartial  bool
		wantRejected bool
	}{
		{name: "first bind from the normal queue"},
		{name: "retried first bind from the normal queue", retry: true},
		{name: "single-session acquisition", single: true},
		{name: "retried single-session acquisition", single: true, retry: true},
		{name: "bound worker on its sticky queue", boundTo: workerQueue, pollSticky: true, wantPartial: true},
		{name: "retried start of the bound worker on its sticky queue", boundTo: workerQueue, pollSticky: true, retry: true, wantPartial: true},
		{name: "single-session worker on its sticky queue", single: true, boundTo: workerQueue, pollSticky: true, wantPartial: true},
		{name: "older client polling its sticky queue without a kind", boundTo: workerQueue, pollSticky: true, unsetKind: true, wantPartial: true},
		{name: "bound to another worker is rejected", boundTo: "worker-x-sticky", wantRejected: true},
	} {
		s.Run(tc.name, func() {
			var readFrom int64
			s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.ReadHistoryBranchRequest) (*persistence.ReadHistoryBranchResponse, error) {
					readFrom = request.MinEventID
					var events []*historypb.HistoryEvent
					for id := request.MinEventID; id < request.MaxEventID; id++ {
						events = append(events, &historypb.HistoryEvent{EventId: id, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED})
					}
					return &persistence.ReadHistoryBranchResponse{HistoryEvents: events, NextPageToken: []byte{}, Size: len(events)}, nil
				}).AnyTimes()
			s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
			s.mockShard.Resource.SearchAttributesMapperProvider.EXPECT().GetMapper(tests.Namespace).
				Return(&searchattribute.TestMapper{Namespace: tests.Namespace.String()}, nil).AnyTimes()

			we := &commonpb.WorkflowExecution{WorkflowId: "wId-" + tc.name, RunId: tests.RunID}
			tl := "testTaskQueue"
			ms := workflow.TestLocalMutableState(s.historyEngine.shardContext, s.mockEventsCache, tests.LocalNamespaceEntry,
				we.GetWorkflowId(), we.GetRunId(), log.NewTestLogger())
			addWorkflowExecutionStartedEvent(ms, we, "wType", tl, payloads.EncodeString("input"), 100*time.Second, 50*time.Second, 200*time.Second, "identity")
			first := addWorkflowTaskScheduledEvent(ms)
			started := addWorkflowTaskStartedEvent(ms, first.ScheduledEventID, tl, "identity")
			addWorkflowTaskCompletedEvent(&s.Suite, ms, first.ScheduledEventID, started.GetEventId(), "identity")
			if tc.boundTo != "" {
				ms.GetExecutionInfo().SessionState = &persistencespb.SessionState{ExclusiveWorker: tc.single}
				ms.GetExecutionInfo().StickyTaskQueue = tc.boundTo
			}
			wt := addWorkflowTaskScheduledEvent(ms)
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil)
			var persisted *persistencespb.WorkflowExecutionInfo
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).MaxTimes(1).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					persisted = request.UpdateWorkflowMutation.ExecutionInfo
					return tests.UpdateWorkflowExecutionResponse, nil
				})
			sessionOptions := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
				MultiSession: &sessionpb.MultiSessionOptions{},
			}}
			if tc.single {
				sessionOptions = &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: workerQueue},
				}}
			}
			pollQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
			if tc.pollSticky {
				pollQueue = &taskqueuepb.TaskQueue{Name: workerQueue, Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: tl}
				if tc.unsetKind {
					pollQueue.Kind = enumspb.TASK_QUEUE_KIND_UNSPECIFIED
				}
			}

			request := &historyservice.RecordWorkflowTaskStartedRequest{
				NamespaceId:       tests.NamespaceID.String(),
				WorkflowExecution: we,
				ScheduledEventId:  wt.ScheduledEventID,
				RequestId:         "reqId",
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue:         pollQueue,
					Identity:          "worker-y",
					SessionOptions:    sessionOptions,
					WorkerInstanceKey: workerQueue,
				},
			}
			_, err := s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), request)
			if tc.retry {
				// Matching retries the same start after it was recorded: the worker still has nothing cached.
				s.Require().NoError(err)
				readFrom = 0
				_, err = s.historyEngine.RecordWorkflowTaskStarted(metrics.AddMetricsContext(context.Background()), request)
			}

			if tc.wantRejected {
				var obsolete *serviceerrors.ObsoleteMatchingTask
				s.Require().ErrorAs(err, &obsolete)
				s.Nil(persisted)
				return
			}
			s.Require().NoError(err)
			if tc.wantPartial {
				s.Equal(started.GetEventId()+1, readFrom, "a worker on its sticky queue gets only the new events")
			} else {
				s.Equal(common.FirstEventID, readFrom, "a worker coming from the normal queue needs full history")
			}
			s.Require().NotNil(persisted)
			s.Equal(workerQueue, persisted.GetStickyTaskQueue())
			s.Require().NotNil(persisted.GetSessionState())
			s.Equal(tc.single, persisted.GetSessionState().GetExclusiveWorker())
			s.Nil(persisted.GetStickyScheduleToStartTimeout())
		})
	}
}
