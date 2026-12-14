package history

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/primitives/timestamp"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/telemetry"
	pm "go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/deletemanager"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/dummy"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/notification"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/vclock"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	timerQueueActiveTaskExecutorSuite struct {
		suite.Suite
		*require.Assertions

		controller              *gomock.Controller
		mockShard               *shard.ContextTest
		mockTxProcessor         *queues.MockQueue
		mockTimerProcessor      *queues.MockQueue
		mockVisibilityProcessor *queues.MockQueue
		mockArchivalProcessor   *queues.MockQueue
		mockNamespaceCache      *namespace.MockRegistry
		mockMatchingClient      *matchingservicemock.MockMatchingServiceClient
		mockClusterMetadata     *cluster.MockMetadata
		mockChasmEngine         *chasm.MockEngine

		mockHistoryEngine *historyEngineImpl
		mockDeleteManager *deletemanager.MockDeleteManager
		mockExecutionMgr  *persistence.MockExecutionManager

		config                       *configs.Config
		workflowCache                wcache.Cache
		logger                       log.Logger
		namespaceID                  namespace.ID
		namespaceEntry               *namespace.Namespace
		version                      int64
		now                          time.Time
		timeSource                   *clock.EventTimeSource
		timerQueueActiveTaskExecutor *timerQueueActiveTaskExecutor
	}
)

func TestTimerQueueActiveTaskExecutorSuite(t *testing.T) {
	s := new(timerQueueActiveTaskExecutorSuite)
	suite.Run(t, s)
}

func (s *timerQueueActiveTaskExecutorSuite) SetupSuite() {
}

func (s *timerQueueActiveTaskExecutorSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.namespaceID = tests.NamespaceID
	s.namespaceEntry = tests.GlobalNamespaceEntry
	s.version = s.namespaceEntry.FailoverVersion(namespace.EmptyBusinessID)
	s.now = time.Now().UTC()
	s.timeSource = clock.NewEventTimeSource().Update(s.now)

	s.controller = gomock.NewController(s.T())
	s.mockTxProcessor = queues.NewMockQueue(s.controller)
	s.mockTimerProcessor = queues.NewMockQueue(s.controller)
	s.mockVisibilityProcessor = queues.NewMockQueue(s.controller)
	s.mockArchivalProcessor = queues.NewMockQueue(s.controller)
	s.mockChasmEngine = chasm.NewMockEngine(s.controller)
	s.mockTxProcessor.EXPECT().Category().Return(tasks.CategoryTransfer).AnyTimes()
	s.mockTimerProcessor.EXPECT().Category().Return(tasks.CategoryTimer).AnyTimes()
	s.mockVisibilityProcessor.EXPECT().Category().Return(tasks.CategoryVisibility).AnyTimes()
	s.mockArchivalProcessor.EXPECT().Category().Return(tasks.CategoryArchival).AnyTimes()
	s.mockTxProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockTimerProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockVisibilityProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockArchivalProcessor.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()

	s.config = tests.NewDynamicConfig()
	s.mockShard = shard.NewTestContextWithTimeSource(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		s.config,
		s.timeSource,
	)

	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)

	s.mockShard.SetEventsCacheForTesting(events.NewHostLevelEventsCache(
		s.mockShard.GetExecutionManager(),
		s.mockShard.GetConfig(),
		s.mockShard.GetMetricsHandler(),
		s.mockShard.GetLogger(),
		false,
	))

	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockMatchingClient = s.mockShard.Resource.MatchingClient
	s.mockExecutionMgr = s.mockShard.Resource.ExecutionMgr
	s.mockClusterMetadata = s.mockShard.Resource.ClusterMetadata
	// ack manager will use the namespace information
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetClusterID().Return(tests.Version).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsVersionFromSameCluster(tests.Version, tests.Version).Return(true).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(s.namespaceEntry.IsGlobalNamespace(), s.version).Return(s.mockClusterMetadata.GetCurrentClusterName()).AnyTimes()
	s.workflowCache = wcache.NewHostLevelCache(s.mockShard.GetConfig(), s.mockShard.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{})
	s.logger = s.mockShard.GetLogger()

	s.mockDeleteManager = deletemanager.NewMockDeleteManager(s.controller)
	h := &historyEngineImpl{
		currentClusterName:  s.mockShard.Resource.GetClusterMetadata().GetCurrentClusterName(),
		shardContext:        s.mockShard,
		clusterMetadata:     s.mockClusterMetadata,
		executionManager:    s.mockExecutionMgr,
		logger:              s.logger,
		tokenSerializer:     tasktoken.NewSerializer(),
		metricsHandler:      s.mockShard.GetMetricsHandler(),
		eventNotifier:       events.NewNotifier(clock.NewRealTimeSource(), metrics.NoopMetricsHandler, func(namespace.ID, string) int32 { return 1 }),
		fastForwardNotifier: notification.NoopTimeSkippingFastForwardNotifier,
		queueProcessors: map[tasks.Category]queues.Queue{
			s.mockTxProcessor.Category():         s.mockTxProcessor,
			s.mockTimerProcessor.Category():      s.mockTimerProcessor,
			s.mockVisibilityProcessor.Category(): s.mockVisibilityProcessor,
			s.mockArchivalProcessor.Category():   s.mockArchivalProcessor,
		},
	}
	s.mockShard.SetEngineForTesting(h)
	s.mockHistoryEngine = h

	s.timerQueueActiveTaskExecutor = newTimerQueueActiveTaskExecutor(
		s.mockShard,
		s.workflowCache,
		s.mockDeleteManager,
		s.logger,
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)
}

func (s *timerQueueActiveTaskExecutorSuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessUserTimerTimeout_Fire() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(
		s.mockShard,
		s.mockShard.GetEventsCache(),
		s.logger,
		s.version,
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerID := "timer"
	timerTimeout := 2 * time.Second
	event, _ = addTimerStartedEvent(mutableState, event.GetEventId(), timerID, timerTimeout)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextUserTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.UserTimerTask{
		WorkflowKey:         workflowKey,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: task.(*tasks.UserTimerTask).VisibilityTimestamp,
		EventID:             event.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())

	for _, currentTime := range []time.Time{
		s.now.Add(-timerTimeout),
		s.now.Add(2 * timerTimeout),
	} {
		getWorkflowExecutionResponse := &persistence.GetWorkflowExecutionResponse{State: common.CloneProto(persistenceMutableState)}
		s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(getWorkflowExecutionResponse, nil)
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		s.timeSource.Update(currentTime)
		resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
		s.NoError(resp.ExecutionErr)

		_, ok := s.getMutableStateFromCache(workflowKey).GetUserTimerInfo(timerID)
		s.False(ok)

		s.clearMutableStateFromCache(workflowKey)
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessUserTimerTimeout_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(
		s.mockShard,
		s.mockShard.GetEventsCache(),
		s.logger,
		s.version,
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerID := "timer"
	timerTimeout := 2 * time.Second
	event, _ = addTimerStartedEvent(mutableState, event.GetEventId(), timerID, timerTimeout)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextUserTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.UserTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: task.(*tasks.UserTimerTask).VisibilityTimestamp,
		EventID:             event.EventId,
	}

	event = addTimerFiredEvent(mutableState, timerID)
	// Flush buffered events so real IDs get assigned
	mutableState.FlushBufferedEvents()

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, errNoTimerFired)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessUserTimerTimeout_WfClosed() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(
		s.mockShard,
		s.mockShard.GetEventsCache(),
		s.logger,
		s.version,
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerID := "timer"
	timerTimeout := 2 * time.Second
	event, _ = addTimerStartedEvent(mutableState, event.GetEventId(), timerID, timerTimeout)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextUserTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.UserTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: task.(*tasks.UserTimerTask).VisibilityTimestamp,
		EventID:             event.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	persistenceMutableState.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrWorkflowCompleted)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessUserTimerTimeout_NoTimerAndWfClosed() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(
		s.mockShard,
		s.mockShard.GetEventsCache(),
		s.logger,
		s.version,
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.UserTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: time.Now(),
		EventID:             event.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	persistenceMutableState.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, errNoTimerFired)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_NoRetryPolicy_Fire() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowExecutionTimeout: durationpb.New(200 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEvent(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
	)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey:         workflowKey,
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             scheduledEvent.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())

	for _, currentTime := range []time.Time{
		s.now.Add(-timerTimeout),
		s.now.Add(2 * timerTimeout),
	} {
		getWorkflowExecutionResponse := &persistence.GetWorkflowExecutionResponse{State: common.CloneProto(persistenceMutableState)}
		s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(getWorkflowExecutionResponse, nil)
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		s.timeSource.Update(currentTime)
		resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
		s.NoError(resp.ExecutionErr)

		_, ok := s.getMutableStateFromCache(workflowKey).GetActivityInfo(scheduledEvent.GetEventId())
		s.False(ok)

		s.clearMutableStateFromCache(workflowKey)
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_NoRetryPolicy_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:                &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowExecutionTimeout: durationpb.New(200 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEvent(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             wt.ScheduledEventID,
	}

	completeEvent := addActivityTaskCompletedEvent(mutableState, scheduledEvent.GetEventId(), startedEvent.GetEventId(), nil, identity)
	// Flush buffered events so real IDs get assigned
	mutableState.FlushBufferedEvents()

	persistenceMutableState := s.createPersistenceMutableState(mutableState, completeEvent.GetEventId(), completeEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.Equal(errNoTimerFired, resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_RetryPolicy_Retry() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		999*time.Second,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)
	s.Nil(startedEvent)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey:         workflowKey,
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             scheduledEvent.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	activityInfo, ok := s.getMutableStateFromCache(workflowKey).GetActivityInfo(scheduledEvent.GetEventId())
	s.True(ok)
	s.Equal(scheduledEvent.GetEventId(), activityInfo.ScheduledEventId)
	s.Equal(common.EmptyEventID, activityInfo.StartedEventId)
	// only a schedule to start timer will be created, apart from the retry timer
	s.Equal(int32(workflow.TimerTaskStatusCreatedScheduleToStart), activityInfo.TimerTaskStatus)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_RetryPolicy_RetryTimeout() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)
	s.Nil(startedEvent)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             scheduledEvent.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			ctx context.Context,
			request *persistence.UpdateWorkflowExecutionRequest,
		) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Len(request.UpdateWorkflowEvents, 1)
			// activityStarted (since activity has retry policy), activityTimedOut, workflowTaskScheduled
			s.Len(request.UpdateWorkflowEvents[0].Events, 3)

			timeoutEvent := request.UpdateWorkflowEvents[0].Events[1]
			s.Equal(enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, timeoutEvent.GetEventType())
			timeoutAttributes := timeoutEvent.GetActivityTaskTimedOutEventAttributes()
			s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutAttributes.Failure.GetTimeoutFailureInfo().GetTimeoutType())
			s.Contains(timeoutAttributes.Failure.Message, "Not enough time to schedule next retry before activity ScheduleToClose timeout")
			s.Equal(enumspb.RETRY_STATE_TIMEOUT, timeoutAttributes.RetryState)
			return tests.UpdateWorkflowExecutionResponse, nil
		})

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_RetryPolicy_Fire() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey:         workflowKey,
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             scheduledEvent.EventId,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	_, ok := s.getMutableStateFromCache(workflowKey).GetActivityInfo(scheduledEvent.GetEventId())
	s.False(ok)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_RetryPolicy_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)
	s.Nil(startedEvent)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		VisibilityTimestamp: task.(*tasks.ActivityTimeoutTask).VisibilityTimestamp,
		EventID:             wt.ScheduledEventID,
	}

	completeEvent := addActivityTaskCompletedEvent(mutableState, scheduledEvent.GetEventId(), common.TransientEventID, nil, identity)
	// Flush buffered events so real IDs get assigned
	mutableState.FlushBufferedEvents()

	persistenceMutableState := s.createPersistenceMutableState(mutableState, completeEvent.GetEventId(), completeEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	s.timeSource.Update(s.now.Add(2 * timerTimeout))
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.Equal(errNoTimerFired, resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_Heartbeat_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	heartbeatTimerTimeout := time.Second
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		heartbeatTimerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)
	s.Nil(startedEvent)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	task := mutableState.InsertTasks[tasks.CategoryTimer][0]
	s.Equal(enumspb.TIMEOUT_TYPE_HEARTBEAT, task.(*tasks.ActivityTimeoutTask).TimeoutType)

	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_HEARTBEAT,
		VisibilityTimestamp: time.Time{},
		EventID:             scheduledEvent.GetEventId(),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.Equal(errNoTimerFired, resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowTaskTimeout_Fire() {
	for _, bound := range []bool{false, true} {
		name := "ordinary start-to-close"
		if bound {
			name = "single-session start-to-close"
		}
		s.Run(name, func() {
			s.Assertions = require.New(s.T())
			execution := &commonpb.WorkflowExecution{
				WorkflowId: "some random workflow ID",
				RunId:      uuid.NewString(),
			}
			workflowKey := definition.NewWorkflowKey(
				s.namespaceID.String(),
				execution.GetWorkflowId(),
				execution.GetRunId(),
			)
			workflowType := "some random workflow type"
			taskQueueName := "some random task queue"

			mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
			_, err := mutableState.AddWorkflowExecutionStartedEvent(
				execution,
				&historyservice.StartWorkflowExecutionRequest{
					Attempt:     1,
					NamespaceId: s.namespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
						TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(1 * time.Second),
					},
				},
			)
			s.NoError(err)

			if bound {
				s.Require().NoError(mutableState.SetStickyTaskQueue("S", nil))
				mutableState.GetExecutionInfo().SessionState = &persistencespb.SessionState{ExclusiveWorker: true}
			}
			wt := addWorkflowTaskScheduledEvent(mutableState)
			startedEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, mutableState.CurrentTaskQueue().GetName(), uuid.NewString())

			timerTask := &tasks.WorkflowTaskTimeoutTask{
				WorkflowKey:         workflowKey,
				ScheduleAttempt:     1,
				Version:             s.version,
				TaskID:              s.mustGenerateTaskID(),
				TimeoutType:         enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
				VisibilityTimestamp: s.now,
				EventID:             wt.ScheduledEventID,
			}

			persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					if bound {
						info := request.UpdateWorkflowMutation.ExecutionInfo
						s.True(info.GetSessionState().GetExclusiveWorker())
						s.Equal("S", info.GetStickyTaskQueue())
						s.Equal(int32(1), info.GetWorkflowTaskAttemptsSinceLastSuccess())
						s.Equal(taskQueueName, info.GetTaskQueue())
					}
					return tests.UpdateWorkflowExecutionResponse, nil
				})

			s.timeSource.Update(timerTask.VisibilityTimestamp)
			resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
			s.Require().NoError(resp.ExecutionErr)

			state := s.getMutableStateFromCache(workflowKey)
			workflowTask := state.GetPendingWorkflowTask()
			s.Require().NotNil(workflowTask)
			s.Greater(workflowTask.ScheduledEventID, timerTask.EventID)
			s.Equal(common.EmptyEventID, workflowTask.StartedEventID)
			s.Equal(int32(2), workflowTask.Attempt)
			if bound {
				s.Equal("S", workflowTask.TaskQueue.GetName())
				s.Equal(enumspb.TASK_QUEUE_KIND_STICKY, workflowTask.TaskQueue.GetKind())
				s.Nil(workflowTask.ScheduleToStartTimeoutTask)
			}
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowTaskTimeout_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startedEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())

	timerTask := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		ScheduleAttempt:     1,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		VisibilityTimestamp: s.now,
		EventID:             wt.ScheduledEventID - 1,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.Equal(consts.ErrWorkflowTaskNotFound, resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowTaskTimeout_StampMismatch() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startedEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())

	// Create timer task with original stamp
	timerTask := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		ScheduleAttempt:     1,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		VisibilityTimestamp: s.now,
		EventID:             wt.ScheduledEventID,
		Stamp:               wt.Stamp,
	}

	// Modify the workflow task stamp in mutable state to create mismatch
	mutableState.GetExecutionInfo().WorkflowTaskStamp = wt.Stamp + 1

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrStaleReference)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowBackoffTimer_Fire() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	event, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	timerTask := &tasks.WorkflowBackoffTimerTask{
		WorkflowKey:         workflowKey,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		WorkflowBackoffType: enumsspb.WORKFLOW_BACKOFF_TYPE_RETRY,
		VisibilityTimestamp: s.now,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	workflowTask := s.getMutableStateFromCache(workflowKey).GetPendingWorkflowTask()
	s.NotNil(workflowTask)
	s.True(workflowTask.ScheduledEventID != common.EmptyEventID)
	s.Equal(common.EmptyEventID, workflowTask.StartedEventID)
	s.Equal(int32(1), workflowTask.Attempt)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowBackoffTimer_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.WorkflowBackoffTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		WorkflowBackoffType: enumsspb.WORKFLOW_BACKOFF_TYPE_RETRY,
		VisibilityTimestamp: s.now,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, errNoTimerFired)
}

func (s *timerQueueActiveTaskExecutorSuite) TestActivityRetryTimer_Fire() {
	for _, tc := range []struct {
		name           string
		session        bool
		droppedSession bool
		workerGone     bool
	}{
		{name: "regular activity with sticky workflow"},
		{name: "workflow-session activity", session: true},
		{name: "workflow-session activity after the session was dropped", session: true, droppedSession: true},
		{name: "workflow-session activity whose bound worker is gone", session: true, workerGone: true},
	} {
		s.Run(tc.name, func() {
			execution := &commonpb.WorkflowExecution{
				WorkflowId: "some random workflow ID",
				RunId:      uuid.NewString(),
			}
			workflowType := "some random workflow type"
			taskQueueName := "some random task queue"

			mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
			_, err := mutableState.AddWorkflowExecutionStartedEvent(
				execution,
				&historyservice.StartWorkflowExecutionRequest{
					Attempt:     1,
					NamespaceId: s.namespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						WorkflowType: &commonpb.WorkflowType{Name: workflowType},
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueueName,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(1 * time.Second),
					},
				},
			)
			s.NoError(err)

			wt := addWorkflowTaskScheduledEvent(mutableState)
			event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
			wt.StartedEventID = event.GetEventId()
			event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

			activityID := "activity"
			activityType := "activity type"
			timerTimeout := 2 * time.Second
			scheduledEvent, activityInfo := addActivityTaskScheduledEventWithRetry(
				mutableState,
				event.GetEventId(),
				activityID,
				activityType,
				taskQueueName,
				nil,
				timerTimeout,
				timerTimeout,
				timerTimeout,
				timerTimeout,
				&commonpb.RetryPolicy{
					InitialInterval:        durationpb.New(1 * time.Second),
					BackoffCoefficient:     1.2,
					MaximumInterval:        durationpb.New(5 * time.Second),
					MaximumAttempts:        5,
					NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
				},
			)
			if tc.session {
				activityInfo.SessionState = &persistencespb.ActivitySessionState{Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
			}
			if tc.droppedSession {
				mutableState.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
			} else {
				s.Require().NoError(mutableState.SetStickyTaskQueue("sticky-worker", durationpb.New(time.Second)))
			}
			if tc.session && !tc.droppedSession {
				mutableState.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
			}

			activityInfo.Attempt = 1

			timerTask := &tasks.ActivityRetryTimerTask{
				WorkflowKey: definition.NewWorkflowKey(
					s.namespaceID.String(),
					execution.GetWorkflowId(),
					execution.GetRunId(),
				),
				Version:             s.version,
				TaskID:              s.mustGenerateTaskID(),
				VisibilityTimestamp: s.now,
				EventID:             activityInfo.ScheduledEventId,
				Attempt:             activityInfo.Attempt,
			}

			persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
			normalTaskQueue := &taskqueuepb.TaskQueue{Name: activityInfo.TaskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
			expectedTaskQueue := normalTaskQueue
			if tc.session && !tc.droppedSession {
				expectedTaskQueue = &taskqueuepb.TaskQueue{Name: "sticky-worker", Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: taskQueueName}
			}
			expectedRequest := func(taskQueue *taskqueuepb.TaskQueue) *matchingservice.AddActivityTaskRequest {
				var sessionDirective *taskqueuespb.TaskSessionDirective
				if taskQueue.GetKind() == enumspb.TASK_QUEUE_KIND_STICKY {
					sessionDirective = &taskqueuespb.TaskSessionDirective{}
				}
				return &matchingservice.AddActivityTaskRequest{
					NamespaceId:            s.namespaceID.String(),
					Execution:              execution,
					TaskQueue:              taskQueue,
					SessionDirective:       sessionDirective,
					ScheduledEventId:       activityInfo.ScheduledEventId,
					ScheduleToStartTimeout: activityInfo.ScheduleToStartTimeout,
					Clock:                  vclock.NewVectorClock(s.mockClusterMetadata.GetClusterID(), s.mockShard.GetShardID(), timerTask.TaskID),
					VersionDirective:       worker_versioning.MakeUseAssignmentRulesDirective(),
				}
			}
			var mutation *persistence.WorkflowMutation
			switch {
			case tc.droppedSession:
				// An unbound workflow's session activity waits for the next binding: nothing goes to Matching.
			case tc.workerGone:
				// The dead worker is reported, so the workflow is unbound in place instead of redirecting the activity.
				s.mockMatchingClient.EXPECT().AddActivityTask(gomock.Any(), pm.Eq(expectedRequest(expectedTaskQueue)), gomock.Any()).
					Return(nil, &serviceerrors.StickyWorkerUnavailable{})
				s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
						mutation = &request.UpdateWorkflowMutation
						return tests.UpdateWorkflowExecutionResponse, nil
					})
			default:
				s.mockMatchingClient.EXPECT().AddActivityTask(gomock.Any(), pm.Eq(expectedRequest(expectedTaskQueue)), gomock.Any()).
					Return(&matchingservice.AddActivityTaskResponse{}, nil)
			}

			resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
			if tc.droppedSession {
				s.ErrorIs(resp.ExecutionErr, consts.ErrActivityTaskNotFound)
				return
			}
			s.Require().NoError(resp.ExecutionErr)
			if tc.workerGone {
				s.Require().NotNil(mutation)
				s.Nil(mutation.ExecutionInfo.GetSessionState())
				s.Empty(mutation.ExecutionInfo.GetStickyTaskQueue())
			}
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestActivityRetryTimer_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	identity := "identity"
	taskqueue := "taskqueue"
	activityID := "activity"
	activityType := "activity type"
	timerTimeout := 2 * time.Second
	scheduledEvent, activityInfo := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		activityID,
		activityType,
		taskqueue,
		nil,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		timerTimeout,
		&commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(1 * time.Second),
			BackoffCoefficient:     1.2,
			MaximumInterval:        durationpb.New(5 * time.Second),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"（╯' - ')╯ ┻━┻ "},
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), identity)
	s.Nil(startedEvent)

	timerTask := &tasks.ActivityRetryTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now,
		EventID:             activityInfo.ScheduledEventId,
		Attempt:             activityInfo.Attempt,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrActivityTaskNotFound)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowRunTimeout_Fire() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	expirationTime := 10 * time.Second

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(expirationTime)),
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = startEvent.GetEventId()
	completionEvent := addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.WorkflowRunTimeoutTask{
		WorkflowKey:         workflowKey,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now.Add(expirationTime),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, completionEvent.GetEventId(), completionEvent.GetVersion())

	for _, currrentTime := range []time.Time{
		s.now.Add(expirationTime - 1*time.Second),
		s.now.Add(expirationTime + 1*time.Second),
	} {
		getWorkflowExecutionResponse := &persistence.GetWorkflowExecutionResponse{State: common.CloneProto(persistenceMutableState)}
		s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(getWorkflowExecutionResponse, nil)
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		s.timeSource.Update(currrentTime)
		resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
		s.NoError(resp.ExecutionErr)

		running := s.getMutableStateFromCache(workflowKey).IsWorkflowExecutionRunning()
		s.False(running)

		s.clearMutableStateFromCache(workflowKey)
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowRunTimeout_Retry() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	executionRunTimeout := time.Duration(10 * time.Second)
	workflowRunTimeout := time.Duration(200 * time.Second)

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(workflowRunTimeout),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(executionRunTimeout)),
		},
	)
	s.NoError(err)
	// need to override the workflow retry policy
	executionInfo := mutableState.GetExecutionInfo()
	executionInfo.HasRetryPolicy = true
	executionInfo.WorkflowExecutionExpirationTime = timestamp.TimeNowPtrUtcAddSeconds(1000)
	executionInfo.RetryMaximumAttempts = 10
	executionInfo.RetryInitialInterval = timestamp.DurationFromSeconds(1)
	executionInfo.RetryMaximumInterval = timestamp.DurationFromSeconds(1)
	executionInfo.RetryBackoffCoefficient = 1

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = startEvent.GetEventId()
	completionEvent := addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.WorkflowRunTimeoutTask{
		WorkflowKey:         workflowKey,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now,
	}

	executionInfo.SessionState = &persistencespb.SessionState{}
	executionInfo.StickyTaskQueue = "X"
	executionInfo.StickyScheduleToStartTimeout = durationpb.New(7 * time.Second)
	persistenceMutableState := s.createPersistenceMutableState(mutableState, completionEvent.GetEventId(), completionEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	// one for current workflow, one for new
	var update *persistence.UpdateWorkflowExecutionRequest
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			update = request
			return tests.UpdateWorkflowExecutionResponse, nil
		})

	// move
	s.timeSource.Advance(workflowRunTimeout + 1*time.Second)
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	state, status := s.getMutableStateFromCache(workflowKey).GetWorkflowStateStatus()
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, state)
	s.EqualValues(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, status)
	newExecutionInfo := update.NewWorkflowSnapshot.ExecutionInfo
	protorequire.ProtoEqual(s.T(), &persistencespb.SessionState{},
		newExecutionInfo.GetSessionState())
	s.Equal("X", newExecutionInfo.GetStickyTaskQueue())
	s.Nil(newExecutionInfo.GetStickyScheduleToStartTimeout())
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowRunTimeout_Cron() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	expirationTime := time.Duration(10 * time.Second)

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(expirationTime)),
		},
	)
	s.NoError(err)
	mutableState.GetExecutionState().StartTime = timestamppb.New(s.now)
	mutableState.GetExecutionInfo().CronSchedule = "* * * * *"

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = startEvent.GetEventId()
	completionEvent := addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.WorkflowRunTimeoutTask{
		WorkflowKey:         workflowKey,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, completionEvent.GetEventId(), completionEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	// one for current workflow, one for new
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	// advance timer past run expiration time
	s.timeSource.Advance(expirationTime + 1*time.Second)
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	state, status := s.getMutableStateFromCache(workflowKey).GetWorkflowStateStatus()
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, state)
	s.EqualValues(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, status)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowRunTimeout_WorkflowExpired() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(-1 * time.Second)),
		},
	)
	s.NoError(err)
	mutableState.GetExecutionState().StartTime = timestamppb.New(s.now)
	mutableState.GetExecutionInfo().CronSchedule = "* * * * *"

	wt := addWorkflowTaskScheduledEvent(mutableState)
	startEvent := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = startEvent.GetEventId()
	completionEvent := addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	timerTask := &tasks.WorkflowRunTimeoutTask{
		WorkflowKey:         workflowKey,
		Version:             s.version,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now,
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, completionEvent.GetEventId(), completionEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)

	state, status := s.getMutableStateFromCache(workflowKey).GetWorkflowStateStatus()
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, state)
	s.EqualValues(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, status)
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowExecutionTimeout_Fire() {
	firstRunID := uuid.NewString()
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	var mutableState historyi.MutableState
	mutableState = workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	startedEvent, err := mutableState.AddWorkflowExecutionStartedEventWithOptions(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(10 * time.Second)),
		},
		nil,
		uuid.NewString(),
		firstRunID,
	)
	s.NoError(err)

	timerTask := &tasks.WorkflowExecutionTimeoutTask{
		NamespaceID:         s.namespaceID.String(),
		WorkflowID:          execution.GetWorkflowId(),
		FirstRunID:          firstRunID,
		VisibilityTimestamp: s.now.Add(10 * time.Second),
		TaskID:              s.mustGenerateTaskID(),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())

	for _, currentTime := range []time.Time{
		s.now.Add(5 * time.Second),
		s.now.Add(15 * time.Second),
	} {
		getWorkflowExecutionResponse := &persistence.GetWorkflowExecutionResponse{State: common.CloneProto(persistenceMutableState)}
		persistenceExecutionState := getWorkflowExecutionResponse.State.ExecutionState
		s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), &persistence.GetCurrentExecutionRequest{
			ShardID:     s.mockShard.GetShardID(),
			NamespaceID: s.namespaceID.String(),
			WorkflowID:  execution.GetWorkflowId(),
			ArchetypeID: chasm.WorkflowArchetypeID,
		}).Return(&persistence.GetCurrentExecutionResponse{
			StartRequestID: persistenceExecutionState.CreateRequestId,
			RunID:          persistenceExecutionState.RunId,
			State:          persistenceExecutionState.State,
			Status:         persistenceExecutionState.Status,
		}, nil).Times(1)
		s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(getWorkflowExecutionResponse, nil)
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		s.timeSource.Update(currentTime)

		resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
		s.NoError(resp.ExecutionErr)

		mutableState = s.getMutableStateFromCache(workflowKey)
		s.False(mutableState.IsWorkflowExecutionRunning())
		state, status := mutableState.GetWorkflowStateStatus()
		s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, state)
		s.EqualValues(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, status)

		s.clearMutableStateFromCache(workflowKey)
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestWorkflowExecutionTimeout_Noop() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	startedEvent, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
			WorkflowExecutionExpirationTime: timestamppb.New(s.now.Add(10 * time.Second)),
		},
	)
	s.NoError(err)

	timerTask := &tasks.WorkflowExecutionTimeoutTask{
		NamespaceID:         s.namespaceID.String(),
		WorkflowID:          execution.GetWorkflowId(),
		FirstRunID:          uuid.NewString(), // does not match the firsrt runID of the execution
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
	persistenceExecutionState := persistenceMutableState.ExecutionState
	s.mockExecutionMgr.EXPECT().GetCurrentExecution(gomock.Any(), &persistence.GetCurrentExecutionRequest{
		ShardID:     s.mockShard.GetShardID(),
		NamespaceID: s.namespaceID.String(),
		WorkflowID:  execution.GetWorkflowId(),
		ArchetypeID: chasm.WorkflowArchetypeID,
	}).Return(&persistence.GetCurrentExecutionResponse{
		StartRequestID: persistenceExecutionState.CreateRequestId,
		RunID:          persistenceExecutionState.RunId,
		State:          persistenceExecutionState.State,
		Status:         persistenceExecutionState.Status,
	}, nil).Times(1)
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.Equal(errNoTimerFired, resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteChasmPureTimerTask_ZombieWorkflow() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: uuid.NewString(),
		RunId:      uuid.NewString(),
	}

	// Start the workflow with an event, and then push it into zombie state.
	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	startedEvent, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId:  s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{},
		},
	)
	s.NoError(err)
	mutableState.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE

	// Add a valid timer task.
	timerTask := &tasks.ChasmTaskPure{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	// Execution should fail due to zombie.
	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrWorkflowZombie)
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteStateMachineTimerTask_ZombieWorkflow() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	startedEvent, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId:  s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{},
		},
	)
	s.NoError(err)
	mutableState.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE

	timerTask := &tasks.StateMachineTimerTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
	}

	persistenceMutableState := s.createPersistenceMutableState(mutableState, startedEvent.GetEventId(), startedEvent.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrWorkflowZombie)
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteChasmSideEffectTimerTask_ExecutesTask() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowKey.WorkflowID,
		RunId:      tests.WorkflowKey.RunID,
	}

	// Mock the CHASM tree.
	chasmTree := historyi.NewMockChasmTree(s.controller)
	chasmTree.EXPECT().ExecuteSideEffectTask(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Times(1).Return(nil)

	// Mock mutable state.
	ms := historyi.NewMockMutableState(s.controller)
	info := &persistencespb.WorkflowExecutionInfo{}
	ms.EXPECT().GetCurrentVersion().Return(int64(2)).AnyTimes()
	ms.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes() // emulate transition history disabled.
	ms.EXPECT().GetNextEventID().Return(int64(2)).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetWorkflowKey().Return(tests.WorkflowKey).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(
		&persistencespb.WorkflowExecutionState{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	).AnyTimes()
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()

	// Add a valid timer task.
	timerTask := &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
		Info: &persistencespb.ChasmTaskInfo{
			ComponentInitialVersionedTransition:    &persistencespb.VersionedTransition{},
			ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{},
			Path:                                   []string{},
			TypeId:                                 1234,
			Data: &commonpb.DataBlob{
				EncodingType: enumspb.ENCODING_TYPE_PROTO3,
			},
			ArchetypeId: tests.ArchetypeID,
		},
	}

	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)

	mockCache := wcache.NewMockCache(s.controller)
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), execution, tests.ArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)

	timerQueueActiveTaskExecutor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		s.mockDeleteManager,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)

	// Execution should succeed.
	resp := timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NotNil(resp)
	s.Nil(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteChasmPureTimerTask_ExecutesAllPureTimers() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowKey.WorkflowID,
		RunId:      tests.WorkflowKey.RunID,
	}
	virtualNow := s.now.Add(time.Hour)

	// Mock the CHASM tree and execute interface.
	mockEach := &chasm.MockNodePureTask{
		HandleExecutePureTask: func(_ context.Context, _ chasm.TaskAttributes, _ any) (bool, error) {
			return true, nil
		},
	}
	chasmTree := historyi.NewMockChasmTree(s.controller)
	chasmTree.EXPECT().EachPureTask(virtualNow, gomock.Any()).
		Times(1).Do(
		func(_ time.Time, callback func(executor chasm.NodePureTask, taskAttributes chasm.TaskAttributes, task any) (bool, error)) error {
			_, err := callback(mockEach, chasm.TaskAttributes{}, nil)
			return err
		})

	// Mock mutable state.
	ms := historyi.NewMockMutableState(s.controller)
	info := &persistencespb.WorkflowExecutionInfo{}
	ms.EXPECT().GetCurrentVersion().Return(int64(2)).AnyTimes()
	ms.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes() // emulate transition history disabled.
	ms.EXPECT().GetNextEventID().Return(int64(2)).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetWorkflowKey().Return(tests.WorkflowKey).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(
		&persistencespb.WorkflowExecutionState{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	).AnyTimes()
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(virtualNow).AnyTimes()
	ms.EXPECT().ToLogicalTimeWithCurrentTimeSkippingOffset(gomock.Any()).DoAndReturn(func(t time.Time) time.Time { return t }).AnyTimes()

	// Add a valid timer task.
	timerTask := &tasks.ChasmTaskPure{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
		ArchetypeID:         tests.ArchetypeID,
	}

	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any())

	mockCache := wcache.NewMockCache(s.controller)
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), execution, tests.ArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)

	timerQueueActiveTaskExecutor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		s.mockDeleteManager,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)

	// Execution should succeed.
	resp := timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NotNil(resp)
	s.Nil(resp.ExecutionErr)
}

// TestExecuteChasmPureTimerTask_ClosesTransactionWhenInvalid verifies that the
// mutable state transaction is closed (via wfCtx.UpdateWorkflowExecutionAsActive,
// which calls CloseTransactionAsMutation on the mutable state) after executing
// a CHASM pure task even when the task is invalid. ExecutePureTask returns
// (false, nil) for invalid tasks ("no-op succeed"); the tree still gets marked
// dirty so the transaction must close to clean up the invalid task.
func (s *timerQueueActiveTaskExecutorSuite) TestExecuteChasmPureTimerTask_ClosesTransactionWhenInvalid() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowKey.WorkflowID,
		RunId:      tests.WorkflowKey.RunID,
	}

	// Mock the CHASM tree with an invalid pure task: ExecutePureTask returns
	// (false, nil) to simulate the validator rejecting the task.
	mockEach := &chasm.MockNodePureTask{
		HandleExecutePureTask: func(_ context.Context, _ chasm.TaskAttributes, _ any) (bool, error) {
			return false, nil
		},
	}
	chasmTree := historyi.NewMockChasmTree(s.controller)
	chasmTree.EXPECT().EachPureTask(gomock.Any(), gomock.Any()).
		Times(1).Do(
		func(_ time.Time, callback func(executor chasm.NodePureTask, taskAttributes chasm.TaskAttributes, task any) (bool, error)) error {
			_, err := callback(mockEach, chasm.TaskAttributes{}, nil)
			return err
		})

	// Mock mutable state.
	ms := historyi.NewMockMutableState(s.controller)
	info := &persistencespb.WorkflowExecutionInfo{}
	ms.EXPECT().GetCurrentVersion().Return(int64(2)).AnyTimes()
	ms.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes() // emulate transition history disabled.
	ms.EXPECT().GetNextEventID().Return(int64(2)).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetWorkflowKey().Return(tests.WorkflowKey).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(
		&persistencespb.WorkflowExecutionState{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	).AnyTimes()
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().ToLogicalTimeWithCurrentTimeSkippingOffset(gomock.Any()).DoAndReturn(func(t time.Time) time.Time { return t }).AnyTimes()

	timerTask := &tasks.ChasmTaskPure{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		VisibilityTimestamp: s.now,
		TaskID:              s.mustGenerateTaskID(),
		ArchetypeID:         tests.ArchetypeID,
	}

	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
	// Even though the pure task was invalid, the transaction must still be
	// closed so that the (now-dirty) tree can be flushed and the invalid task
	// can be cleaned up.
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any()).Times(1).Return(nil)

	mockCache := wcache.NewMockCache(s.controller)
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), execution, tests.ArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)

	timerQueueActiveTaskExecutor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		s.mockDeleteManager,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)

	resp := timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NotNil(resp)
	s.NoError(resp.ExecutionErr)
	s.Len(mockEach.ExecuteCalls, 1)
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteChasmPureTimerTaskWithNoDueTasks() {
	for _, tc := range []struct {
		name    string
		pending bool
	}{
		{name: "pending speculative transition", pending: true},
		{name: "no pending speculative transition"},
	} {
		s.Run(tc.name, func() {
			executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
			task := &tasks.ChasmTaskPure{
				WorkflowKey:         wakeup.WorkflowKey,
				VisibilityTimestamp: wakeup.VisibilityTimestamp,
				TaskID:              s.mustGenerateTaskID(),
				ArchetypeID:         wakeup.ArchetypeID,
			}
			tree := historyi.NewMockChasmTree(s.controller)
			ms := historyi.NewMockMutableState(s.controller)
			ms.EXPECT().GetCurrentVersion().Return(int64(2)).AnyTimes()
			ms.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes()
			ms.EXPECT().GetNextEventID().Return(int64(2)).AnyTimes()
			ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()
			ms.EXPECT().GetWorkflowKey().Return(task.WorkflowKey).AnyTimes()
			ms.EXPECT().GetExecutionState().Return(
				&persistencespb.WorkflowExecutionState{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			).AnyTimes()
			ms.EXPECT().ChasmTree().Return(tree).AnyTimes()
			ms.EXPECT().Now().Return(s.now).AnyTimes()
			ms.EXPECT().ToLogicalTimeWithCurrentTimeSkippingOffset(s.now).Return(s.now)

			wfCtx := historyi.NewMockWorkflowContext(s.controller)
			wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
			s.expectChasmMemoryTimerLoad(mockCache, wfCtx)
			tree.EXPECT().EachPureTask(s.now, gomock.Any()).Return(nil)
			tree.EXPECT().SpeculativeTransitionFailoverVersion().Return(int64(0), tc.pending)
			if tc.pending {
				wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), s.mockShard).Return(nil)
			}

			resp := executor.Execute(context.Background(), s.newTaskExecutable(task))
			s.Require().NoError(resp.ExecutionErr)
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteStateMachineTimerTask_ExecutesAllAvailableTimers() {
	numInvocations := 0

	reg := s.mockShard.StateMachineRegistry()
	s.NoError(dummy.RegisterStateMachine(reg))
	s.NoError(dummy.RegisterTaskSerializers(reg))
	s.NoError(dummy.RegisterExecutor(
		reg,
		dummy.TaskExecutorOptions{
			ImmediateExecutor: nil,
			TimerExecutor: func(env hsm.Environment, node *hsm.Node, task dummy.TimerTask) error {
				numInvocations++
				return nil
			},
		},
	))

	we := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	ms := historyi.NewMockMutableState(s.controller)
	info := &persistencespb.WorkflowExecutionInfo{}
	root, err := hsm.NewRoot(
		reg,
		workflow.StateMachineType,
		ms,
		make(map[string]*persistencespb.StateMachineMap),
		ms,
	)
	s.NoError(err)
	ms.EXPECT().GetCurrentVersion().Return(int64(2)).AnyTimes()
	ms.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes() // emulate transition history disabled.
	ms.EXPECT().GetNextEventID().Return(int64(2)).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetWorkflowKey().Return(tests.WorkflowKey).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(
		&persistencespb.WorkflowExecutionState{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	).AnyTimes()
	ms.EXPECT().HSM().Return(root).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().ToPhysicalTimeWithCurrentTimeSkippingOffset(gomock.Any()).DoAndReturn(func(t time.Time) time.Time { return t }).AnyTimes()

	_, err = dummy.MachineCollection(root).Add("dummy", dummy.NewDummy())
	s.NoError(err)

	// Track some tasks.

	// Invalid reference, should be dropped.
	invalidTask := &persistencespb.StateMachineTaskInfo{
		Ref: &persistencespb.StateMachineRef{
			MutableStateVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 1,
			},
			MachineInitialVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 2,
			},
		},
		Type: dummy.TaskTypeTimer,
	}
	validTask := &persistencespb.StateMachineTaskInfo{
		Ref: &persistencespb.StateMachineRef{
			Path: []*persistencespb.StateMachineKey{
				{Type: dummy.StateMachineType, Id: "dummy"},
			},
			MutableStateVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 2,
			},
			MachineInitialVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 2,
			},
		},
		Type: dummy.TaskTypeTimer,
	}

	// Past deadline, should get executed.
	workflow.TrackStateMachineTimer(ms, s.now.Add(-time.Hour), invalidTask)
	workflow.TrackStateMachineTimer(ms, s.now.Add(-time.Hour), validTask)
	workflow.TrackStateMachineTimer(ms, s.now.Add(-time.Minute), validTask)
	// Future deadline, new task should be scheduled.
	futureDeadline := s.now.Add(time.Hour)
	workflow.TrackStateMachineTimer(ms, futureDeadline, validTask)

	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any())

	mockCache := wcache.NewMockCache(s.controller)
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, tests.NamespaceID, we, chasm.WorkflowArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)

	task := &tasks.StateMachineTimerTask{
		WorkflowKey:         tests.WorkflowKey,
		VisibilityTimestamp: s.now,
		Version:             2,
	}

	// change now to a value earilier than task's visibility timestamp to test the case where system wall clock go backwards.
	s.timeSource.Update(s.now.Add(-30 * time.Minute))

	timerQueueActiveTaskExecutor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		s.mockDeleteManager,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)

	err = timerQueueActiveTaskExecutor.executeStateMachineTimerTask(context.Background(), task)
	s.NoError(err)
	s.Equal(2, numInvocations) // two valid tasks within the deadline.
	s.Equal(1, len(info.StateMachineTimers))
	s.Equal(futureDeadline, info.StateMachineTimers[0].Deadline.AsTime())
}

func (s *timerQueueActiveTaskExecutorSuite) createPersistenceMutableState(
	ms historyi.MutableState,
	lastEventID int64,
	lastEventVersion int64,
) *persistencespb.WorkflowMutableState {
	currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(ms.GetExecutionInfo().GetVersionHistories())
	s.NoError(err)
	err = versionhistory.AddOrUpdateVersionHistoryItem(currentVersionHistory, versionhistory.NewVersionHistoryItem(
		lastEventID, lastEventVersion,
	))
	s.NoError(err)
	return workflow.TestCloneToProto(context.Background(), ms)
}

func (s *timerQueueActiveTaskExecutorSuite) getMutableStateFromCache(
	workflowKey definition.WorkflowKey,
) historyi.MutableState {
	key := wcache.Key{
		WorkflowKey: workflowKey,
		ArchetypeID: chasm.WorkflowArchetypeID,
		ShardUUID:   s.mockShard.GetOwner(),
	}
	return wcache.GetMutableState(s.workflowCache, key)
}

func (s *timerQueueActiveTaskExecutorSuite) clearMutableStateFromCache(
	workflowKey definition.WorkflowKey,
) {
	wcache.ClearMutableState(s.workflowCache, wcache.Key{
		WorkflowKey: workflowKey,
		ArchetypeID: chasm.WorkflowArchetypeID,
		ShardUUID:   s.mockShard.GetOwner(),
	})
}

func (s *timerQueueActiveTaskExecutorSuite) newTaskExecutable(
	task tasks.Task,
) queues.Executable {
	return queues.NewExecutable(
		queues.DefaultReaderId,
		task,
		s.timerQueueActiveTaskExecutor,
		nil,
		nil,
		queues.NewNoopPriorityAssigner(),
		s.mockShard.GetTimeSource(),
		s.mockNamespaceCache,
		s.mockClusterMetadata,
		s.mockShard.ChasmRegistry(),
		queues.GetTaskTypeTagValue,
		nil,
		metrics.NoopMetricsHandler,
		telemetry.NoopTracer,
	)
}

func (s *timerQueueActiveTaskExecutorSuite) mustGenerateTaskID() int64 {
	taskID, err := s.mockShard.GenerateTaskID()
	s.NoError(err)
	return taskID
}

// makeTimeSkippingMS builds a running mutable state, snapshots it to a persistence proto,
// and returns the persistence proto plus the workflow key. The caller can mutate the
// returned ExecutionInfo (e.g. add TimeSkippingInfo / mark workflow completed) before
// programming GetWorkflowExecution.
func (s *timerQueueActiveTaskExecutorSuite) makeTimeSkippingMS() (*persistencespb.WorkflowMutableState, definition.WorkflowKey) {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "ts-fast-forward-wf-" + uuid.NewString(),
		RunId:      uuid.NewString(),
	}
	workflowKey := definition.NewWorkflowKey(s.namespaceID.String(), execution.GetWorkflowId(), execution.GetRunId())

	mutableState := workflow.TestGlobalMutableState(
		s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	event, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "test-wf-type"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "test-tq"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	pms := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	return pms, workflowKey
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteTimeSkippingTimerTask() {
	target := timestamppb.New(s.now.Add(time.Hour))
	// The fast-forward's versioned transition carries the failover version (NamespaceFailoverVersion)
	// and the fast-forward instance identity (TransitionCount, the successor of the old Stamp).
	enabledFF := func(version int64, transitionCount int64, hasReached bool) *persistencespb.TimeSkippingInfo {
		return &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
			FastForwardInfo: &persistencespb.FastForwardInfo{
				TargetTime: target,
				HasReached: hasReached,
			},
			FastForwardInfoLastUpdateVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: version,
				TransitionCount:          transitionCount,
			},
		}
	}
	for _, tc := range []struct {
		name                string
		completed           bool // mark workflow execution completed
		tsi                 *persistencespb.TimeSkippingInfo
		taskVersion         int64
		taskTransitionCount int64
		wantErr             error // nil => happy path: disable transition is applied
	}{
		{
			name:                "WorkflowNotRunning",
			completed:           true,
			tsi:                 enabledFF(s.version, 1, false),
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             consts.ErrWorkflowCompleted,
		},
		{
			name:                "TSINil",
			tsi:                 nil,
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             errNoTimerFired,
		},
		{
			name: "ConfigDisabled",
			tsi: &persistencespb.TimeSkippingInfo{
				Config:          &commonpb.TimeSkippingConfig{Enabled: false},
				FastForwardInfo: &persistencespb.FastForwardInfo{TargetTime: target},
				FastForwardInfoLastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: s.version, TransitionCount: 1},
			},
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             errNoTimerFired,
		},
		{
			name:                "FastForwardInfoDeleted",
			tsi:                 &persistencespb.TimeSkippingInfo{Config: &commonpb.TimeSkippingConfig{Enabled: true}},
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             errNoTimerFired,
		},
		{
			name:                "HasReached",
			tsi:                 enabledFF(s.version, 1, true),
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             errNoTimerFired,
		},
		{
			// fast-forward was reconfigured (transition count 2); the old task carries 1.
			name:                "TransitionCountMismatch",
			tsi:                 enabledFF(s.version, 2, false),
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             errNoTimerFired,
		},
		{
			// Transition count matches the live fast-forward, but the task carries a stale failover
			// version, so CheckTaskVersion rejects it before the disable transition is applied.
			name:                "VersionMismatch",
			tsi:                 enabledFF(s.version, 1, false),
			taskVersion:         s.version + 1,
			taskTransitionCount: 1,
			wantErr:             consts.ErrTaskVersionMismatch,
		},
		{
			name:                "HappyPath",
			tsi:                 enabledFF(s.version, 1, false),
			taskVersion:         s.version,
			taskTransitionCount: 1,
			wantErr:             nil,
		},
	} {
		s.Run(tc.name, func() {
			pms, workflowKey := s.makeTimeSkippingMS()
			if tc.completed {
				pms.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
			}
			pms.ExecutionInfo.TimeSkippingInfo = tc.tsi

			timerTask := &tasks.TimeSkippingFastForwardTimerTask{
				WorkflowKey:         workflowKey,
				TaskID:              s.mustGenerateTaskID(),
				VisibilityTimestamp: s.now.Add(time.Hour),
				VersionedTransition: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: tc.taskVersion,
					TransitionCount:          tc.taskTransitionCount,
				},
			}
			s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{State: pms}, nil)
			if tc.wantErr == nil {
				s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
					Return(tests.UpdateWorkflowExecutionResponse, nil)
			}

			resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))

			if tc.wantErr != nil {
				s.ErrorIs(resp.ExecutionErr, tc.wantErr)
				return
			}
			s.NoError(resp.ExecutionErr)

			// MS in cache must reflect the disable transition: Enabled=false, HasReached=true.
			loaded := s.getMutableStateFromCache(workflowKey)
			s.Require().NotNil(loaded)
			tsi := loaded.GetExecutionInfo().GetTimeSkippingInfo()
			s.Require().NotNil(tsi)
			s.False(tsi.GetConfig().GetEnabled(), "happy path must flip Enabled=false")
			s.True(tsi.GetFastForwardInfo().GetHasReached(), "happy path must set HasReached=true")
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestExecuteTimeSkippingTimerTask_ChasmExecution() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowKey.WorkflowID,
		RunId:      tests.WorkflowKey.RunID,
	}
	workflowKey := definition.NewWorkflowKey(
		s.namespaceID.String(),
		execution.GetWorkflowId(),
		execution.GetRunId(),
	)
	versionedTransition := &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: s.version,
		TransitionCount:          1,
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
			FastForwardInfo: &persistencespb.FastForwardInfo{
				TargetTime: timestamppb.New(s.now.Add(time.Hour)),
			},
			FastForwardInfoLastUpdateVersionedTransition: versionedTransition,
		},
	}

	chasmTree := historyi.NewMockChasmTree(s.controller)
	chasmTree.EXPECT().ArchetypeID().Return(tests.ArchetypeID).AnyTimes()

	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().GetWorkflowKey().Return(workflowKey).AnyTimes()
	ms.EXPECT().GetCurrentVersion().Return(s.version).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetNamespaceEntry().Return(s.namespaceEntry).AnyTimes()
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
	ms.EXPECT().Now().Return(s.now.Add(time.Hour))
	ms.EXPECT().RecordTimeSkippingTransition(gomock.Any()).Do(func(transition *chasm.TimeSkippingTransition) {
		s.True(transition.DisabledAfterFastForward)
		s.True(transition.GetTargetTime().IsZero())
	})

	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), s.mockShard).Return(nil)

	mockCache := wcache.NewMockCache(s.controller)
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), execution, tests.ArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)

	executor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		s.mockDeleteManager,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		s.mockShard.Resource.GetMatchingClient(),
		s.mockChasmEngine,
	)

	timerTask := &tasks.TimeSkippingFastForwardTimerTask{
		WorkflowKey:         workflowKey,
		TaskID:              s.mustGenerateTaskID(),
		VisibilityTimestamp: s.now.Add(time.Hour),
		VersionedTransition: versionedTransition,
		ArchetypeID:         tests.ArchetypeID,
	}
	resp := executor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessSingleActivityTimeoutTask() {
	ms := historyi.NewMockMutableState(s.controller)

	testCases := []struct {
		name                         string
		ai                           *persistencespb.ActivityInfo
		timerSequenceID              workflow.TimerSequenceID
		expectRetryActivity          bool
		retryState                   enumspb.RetryState
		retryError                   error
		clearStartedStateOnRetry     bool
		expectAddTimedTask           bool
		expectedUpdateMutableState   bool
		expectedScheduleWorkflowTask bool
		expectedDeploymentName       string
		expectedBuildID              string
	}{
		{
			name: "Retry Policy Not Set",
			timerSequenceID: workflow.TimerSequenceID{
				Attempt: 1,
			},
			ai: &persistencespb.ActivityInfo{
				Attempt:        1,
				Stamp:          1,
				StartedEventId: common.TransientEventID,
				LastDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
					DeploymentName: "deployment",
					BuildId:        "build-id",
				},
			},
			expectRetryActivity:          true,
			retryState:                   enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
			retryError:                   nil,
			expectAddTimedTask:           true,
			expectedUpdateMutableState:   true,
			expectedScheduleWorkflowTask: true,
			expectedDeploymentName:       "deployment",
			expectedBuildID:              "build-id",
		},
		{
			name: "Retry State Timeout",
			timerSequenceID: workflow.TimerSequenceID{
				Attempt:   1,
				TimerType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
			},
			ai: &persistencespb.ActivityInfo{
				Attempt: 1,
				Stamp:   1,
				LastDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
					DeploymentName: "previous-deployment",
					BuildId:        "previous-build",
				},
			},
			expectRetryActivity:          true,
			retryState:                   enumspb.RETRY_STATE_TIMEOUT,
			retryError:                   nil,
			expectAddTimedTask:           true,
			expectedUpdateMutableState:   true,
			expectedScheduleWorkflowTask: true,
		},
		{
			name: "Retry State In Progress",
			timerSequenceID: workflow.TimerSequenceID{
				Attempt:   1,
				TimerType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
			},
			ai: &persistencespb.ActivityInfo{
				Attempt:        1,
				StartedEventId: common.TransientEventID,
				LastDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
					DeploymentName: "deployment",
					BuildId:        "build-id",
				},
			},
			expectRetryActivity:          true,
			retryState:                   enumspb.RETRY_STATE_IN_PROGRESS,
			retryError:                   nil,
			clearStartedStateOnRetry:     true,
			expectAddTimedTask:           false,
			expectedUpdateMutableState:   true,
			expectedScheduleWorkflowTask: false,
			expectedDeploymentName:       "deployment",
			expectedBuildID:              "build-id",
		},
		{
			name: "Attempt dont match",
			timerSequenceID: workflow.TimerSequenceID{
				Attempt: 1,
			},
			ai: &persistencespb.ActivityInfo{
				Attempt: 2,
			},
			expectRetryActivity:          false,
			expectAddTimedTask:           false,
			expectedUpdateMutableState:   false,
			expectedScheduleWorkflowTask: false,
		},
	}
	info := &persistencespb.WorkflowExecutionInfo{}
	s.config.BreakdownMetricsByBuildID = dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true)

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			s.mockShard.SetMetricsHandler(handler)

			if tc.expectRetryActivity {
				retryCall := ms.EXPECT().RetryActivity(gomock.Any(), gomock.Any())
				if tc.clearStartedStateOnRetry {
					retryCall.Do(func(ai *persistencespb.ActivityInfo, _ *failurepb.Failure) {
						workflow.ClearActivityStartedState(ai)
					})
				}
				retryCall.Return(tc.retryState, tc.retryError)
				ms.EXPECT().GetWorkflowType().Return(&commonpb.WorkflowType{Name: "test-workflow-type"}).AnyTimes()
			}

			if tc.expectAddTimedTask {
				ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
				ms.EXPECT().AddActivityTaskTimedOutEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
			}
			ms.EXPECT().GetEffectiveVersioningBehavior().Return(enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED).AnyTimes()
			ms.EXPECT().GetNamespaceEntry().Return(tests.LocalNamespaceEntry).AnyTimes()

			result, err := s.timerQueueActiveTaskExecutor.processSingleActivityTimeoutTask(
				ms, tc.timerSequenceID, tc.ai)

			s.NoError(err)
			s.Equal(tc.expectedScheduleWorkflowTask, result.shouldScheduleWorkflowTask, "scheduleWorkflowTask")
			s.Equal(tc.expectedUpdateMutableState, result.shouldUpdateMutableState, "updateMutableState")
			if tc.expectRetryActivity && tc.retryError == nil {
				recordings := capture.Snapshot()[metrics.ActivityTaskTimeout.Name()]
				s.Require().Len(recordings, 1)
				s.Equal(tc.expectedDeploymentName, recordings[0].Tags["worker_deployment_name"])
				s.Equal(tc.expectedBuildID, recordings[0].Tags["worker_build_id"])
			}
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestProcessActivityTimeout_Heartbeat_DedupUnderSkip() {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "some random workflow ID",
		RunId:      uuid.NewString(),
	}
	workflowType := "some random workflow type"
	taskQueueName := "some random task queue"

	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: s.namespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
				WorkflowRunTimeout:  durationpb.New(72 * time.Hour),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, taskQueueName, uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "some random identity")

	// Long timeouts so the activity-timer loop in executeActivityTimeoutTask
	// doesn't fire on its own (it uses ms.Now() = wall+1h under the configured
	// skip). HeartbeatTimeout is strictly shorter so CreateNextActivityTimer
	// emits the heartbeat task first, setting TimerTaskStatusCreatedHeartbeat.
	const (
		otherTimeout = 24 * time.Hour
		heartbeatTO  = 12 * time.Hour
	)
	scheduledEvent, _ := addActivityTaskScheduledEventWithRetry(
		mutableState,
		event.GetEventId(),
		"activity", "activity-type", "taskqueue", nil,
		otherTimeout, otherTimeout, otherTimeout, heartbeatTO,
		&commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 1.2,
			MaximumInterval:    durationpb.New(5 * time.Second),
			MaximumAttempts:    5,
		},
	)
	startedEvent := addActivityTaskStartedEvent(mutableState, scheduledEvent.GetEventId(), "identity")
	// Activity has retry policy → started event is transient (nil) but
	// activityInfo.StartedTime is set; this is the same shape as the _Noop test.
	s.Nil(startedEvent)

	timerSequence := workflow.NewTimerSequence(mutableState)
	mutableState.InsertTasks[tasks.CategoryTimer] = nil
	modified, err := timerSequence.CreateNextActivityTimer()
	s.NoError(err)
	s.True(modified)
	createdTask := mutableState.InsertTasks[tasks.CategoryTimer][0]
	s.Equal(enumspb.TIMEOUT_TYPE_HEARTBEAT, createdTask.(*tasks.ActivityTimeoutTask).TimeoutType)

	persistenceMutableState := s.createPersistenceMutableState(mutableState, scheduledEvent.GetEventId(), scheduledEvent.GetVersion())
	// Attach time-skipping state to the persisted MS so ToPhysicalTimeWithCurrentTimeSkippingOffset sees a 1h offset
	// on reload. After load, pendingActivityTimerHeartbeats[id] is reset to the
	// year-2000 sentinel by NewMutableStateFromDB, and ToPhysicalTimeWithCurrentTimeSkippingOffset(year 2000) = 1999-12-31 23:00.
	persistenceMutableState.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		Config:                     &commonpb.TimeSkippingConfig{Enabled: true},
		AccumulatedSkippedDuration: durationpb.New(time.Hour),
	}

	// 1999-12-31 23:30 — strictly between ToPhysicalTimeWithCurrentTimeSkippingOffset(year 2000) and year 2000.
	// Lands in the 1h window where the fix and the bug diverge.
	heartbeatYear2000Reset := time.Unix(946684800, 0).UTC()
	timerTask := &tasks.ActivityTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.namespaceID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
		Attempt:             1,
		TaskID:              s.mustGenerateTaskID(),
		TimeoutType:         enumspb.TIMEOUT_TYPE_HEARTBEAT,
		VisibilityTimestamp: heartbeatYear2000Reset.Add(-30 * time.Minute),
		EventID:             scheduledEvent.GetEventId(),
	}

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	// Dedup fires only with the ToPhysicalTimeWithCurrentTimeSkippingOffset fix; that's what makes
	// updateMutableState=true and forces an UpdateWorkflowExecution call.
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil)

	resp := s.timerQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(timerTask))
	s.NoError(resp.ExecutionErr,
		"dedup branch must fire under accumulated skip via ToPhysicalTimeWithCurrentTimeSkippingOffset(heartbeatTimeoutVis); without it the executor would short-circuit with errNoTimerFired")
}

func (s *timerQueueActiveTaskExecutorSuite) newChasmMemoryTimerTest() (
	*timerQueueActiveTaskExecutor,
	*wcache.MockCache,
	*tasks.ChasmMemoryTimerTask,
) {
	wakeup := &tasks.ChasmMemoryTimerTask{
		WorkflowKey:         definition.NewWorkflowKey(s.namespaceID.String(), tests.WorkflowKey.WorkflowID, tests.WorkflowKey.RunID),
		VisibilityTimestamp: s.now,
		ArchetypeID:         tests.ArchetypeID,
	}
	mockCache := wcache.NewMockCache(s.controller)
	executor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		mockCache,
		nil,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		nil,
		s.mockChasmEngine,
	)
	return executor, mockCache, wakeup
}

func (s *timerQueueActiveTaskExecutorSuite) expectChasmMemoryTimerLoad(
	mockCache *wcache.MockCache,
	wfCtx historyi.WorkflowContext,
) *gomock.Call {
	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowKey.WorkflowID,
		RunId:      tests.WorkflowKey.RunID,
	}
	return mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), execution, tests.ArchetypeID, locks.PriorityLow,
	).Return(wfCtx, wcache.NoopReleaseFn, nil)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_NotCached() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	// A context with no mutable state means the execution is not cached; nothing is loaded.
	wfCtx := workflow.NewContext(
		s.config,
		wakeup.WorkflowKey,
		tests.ArchetypeID,
		s.mockShard.GetLogger(),
		s.mockShard.GetThrottledLogger(),
		metrics.NoopMetricsHandler,
		nil,
		testhooks.TestHooks{},
	)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.NoError(resp.ExecutionErr)
	s.Nil(wfCtx.MutableState)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_NamespaceNotActive() {
	executor, _, wakeup := s.newChasmMemoryTimerTest()
	// The mock cache has no expectations, so loading the execution fails the test.
	registry := namespace.NewMockRegistry(s.controller)
	registry.EXPECT().GetNamespaceByID(s.namespaceID).Return(tests.GlobalStandbyNamespaceEntry, nil).Times(1)
	executor.registry = registry

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_LockErrorIsPreLock() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	mockCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), s.mockShard, gomock.Any(), gomock.Any(), tests.ArchetypeID, locks.PriorityLow,
	).Return(nil, nil, consts.ErrResourceExhaustedBusyWorkflow).Times(1)

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.ErrorAs(resp.ExecutionErr, new(*queues.ChasmMemoryTimerPreLockError))
	s.ErrorIs(resp.ExecutionErr, consts.ErrResourceExhaustedBusyWorkflow)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_LoadErrorIsNotPreLock() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	loadErr := errors.New("load failed")
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(nil, loadErr).Times(1)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.ErrorIs(resp.ExecutionErr, loadErr)
	s.NotErrorAs(resp.ExecutionErr, new(*queues.ChasmMemoryTimerPreLockError))
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_RunsAndReschedules() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	chasmTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(1)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

	gomock.InOrder(
		ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup),
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{}, nil),
		chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil),
	)
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any()).Times(0)

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_PersistNow() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	chasmTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(1)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

	gomock.InOrder(
		ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup),
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
			Decision: chasm.TransitionDecision{PersistNow: true},
		}, nil),
		wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), s.mockShard).Return(nil),
	)
	// The write leaves nothing pending, so nothing is scheduled.
	chasmTree.EXPECT().ScheduleMemoryWakeup().Times(0)

	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.NoError(resp.ExecutionErr)
}

func captureChasmSideEffects(executor *timerQueueActiveTaskExecutor) func() {
	var jobs []ctasks.Runnable
	executor.submitSideEffect = func(_ tasks.TaskGroupNamespaceIDAndDestination, job ctasks.Runnable) bool {
		jobs = append(jobs, job)
		return true
	}
	return func() {
		for _, job := range jobs {
			job.Run(context.Background())
		}
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmSpeculativeWakeup_RunsPureAndSideEffect() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	chasmTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(1)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

	sideEffectTask := chasm.SpeculativeTask{}
	gomock.InOrder(
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
			Decision:        chasm.TransitionDecision{NotifyPollers: true},
			SideEffectTasks: []chasm.SpeculativeTask{sideEffectTask},
		}, nil),
		ms.EXPECT().ValidateChasmSpeculativeTransition().Return(nil),
		s.mockChasmEngine.EXPECT().NotifyExecution(chasm.ExecutionKey{
			NamespaceID: wakeup.NamespaceID,
			BusinessID:  wakeup.WorkflowID,
			RunID:       wakeup.RunID,
		}),
		chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil),
		chasmTree.EXPECT().ExecuteSpeculativeSideEffectTask(gomock.Any(), gomock.Any(), sideEffectTask, gomock.Any()).Return(nil),
	)
	// The pure task's changes stay in memory.
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any()).Times(0)

	runHandlers := captureChasmSideEffects(executor)
	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	runHandlers()
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmSpeculativeWakeup_FailedWakeupDiscardsSubmittedWork() {
	executor, cache, wakeup := s.newChasmMemoryTimerTest()
	tree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	s.expectChasmMemoryTimerLoad(cache, wfCtx)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil)
	ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
	ms.EXPECT().ChasmTree().Return(tree)
	ms.EXPECT().Now().Return(s.now)
	tree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
		SideEffectTasks: []chasm.SpeculativeTask{{}},
	}, nil)
	scheduleErr := errors.New("failed to schedule next wake-up")
	tree.EXPECT().ScheduleMemoryWakeup().Return(scheduleErr)
	runHandlers := captureChasmSideEffects(executor)
	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	s.ErrorIs(resp.ExecutionErr, scheduleErr)
	runHandlers() // The failed wake-up must suppress the side effect.
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmSpeculativeWakeup_RequeuesFailedSideEffect() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	chasmTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(2)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(2)

	sideEffectTask := chasm.SpeculativeTask{}
	gomock.InOrder(
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
			SideEffectTasks: []chasm.SpeculativeTask{sideEffectTask},
		}, nil),
		chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil),
		chasmTree.EXPECT().ExecuteSpeculativeSideEffectTask(gomock.Any(), gomock.Any(), sideEffectTask, gomock.Any()).
			Return(errors.New("handler failed")),
		chasmTree.EXPECT().RequeueSpeculativeTask(sideEffectTask, s.now.Add(chasmSpeculativeTaskRetryDelay)).Return(true),
		chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil),
	)

	runHandlers := captureChasmSideEffects(executor)
	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	runHandlers()
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmSpeculativeWakeup_DropsSideEffectWithMissingTarget() {
	for name, handlerErr := range map[string]error{
		"not found":           serviceerror.NewNotFound("component not found"),
		"zombie":              consts.ErrWorkflowZombie,
		"stale reference":     consts.ErrStaleReference,
		"namespace not found": serviceerror.NewNamespaceNotFound("namespace"),
	} {
		s.Run(name, func() {
			executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
			chasmTree := historyi.NewMockChasmTree(s.controller)
			ms := historyi.NewMockMutableState(s.controller)
			ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
			ms.EXPECT().Now().Return(s.now).AnyTimes()
			ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
			wfCtx := historyi.NewMockWorkflowContext(s.controller)
			wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(1)
			s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(1)

			chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
				SideEffectTasks: []chasm.SpeculativeTask{{}},
			}, nil)
			chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil)
			chasmTree.EXPECT().ExecuteSpeculativeSideEffectTask(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(fmt.Errorf("handler: %w", handlerErr))
			// The task can't succeed on retry, so nothing is requeued.

			runHandlers := captureChasmSideEffects(executor)
			resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
			runHandlers()
			s.NoError(resp.ExecutionErr)
		})
	}
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmSpeculativeWakeup_DropsFailedSideEffectAfterReload() {
	executor, mockCache, wakeup := s.newChasmMemoryTimerTest()
	chasmTree := historyi.NewMockChasmTree(s.controller)
	reloadedTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
	reloadedMS := historyi.NewMockMutableState(s.controller)
	reloadedMS.EXPECT().ChasmTree().Return(reloadedTree).AnyTimes()
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	gomock.InOrder(
		wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil),
		wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(reloadedMS, nil),
	)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Times(2)

	chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
		SideEffectTasks: []chasm.SpeculativeTask{{}},
	}, nil)
	chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil)
	chasmTree.EXPECT().ExecuteSpeculativeSideEffectTask(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(errors.New("handler failed"))
	// The reloaded tree has none of the taken tasks, so nothing is requeued or armed on it.

	runHandlers := captureChasmSideEffects(executor)
	resp := executor.Execute(context.Background(), s.newTaskExecutable(wakeup))
	runHandlers()
	s.NoError(resp.ExecutionErr)
}

func (s *timerQueueActiveTaskExecutorSuite) TestChasmMemoryTimerTask_PureWakeupWhileSideEffectPoolIsFull() {
	wakeup := &tasks.ChasmMemoryTimerTask{
		WorkflowKey:         definition.NewWorkflowKey(s.namespaceID.String(), tests.WorkflowKey.WorkflowID, tests.WorkflowKey.RunID),
		VisibilityTimestamp: s.now,
		ArchetypeID:         tests.ArchetypeID,
	}
	pureWakeup := &tasks.ChasmMemoryTimerTask{
		WorkflowKey: wakeup.WorkflowKey, ArchetypeID: wakeup.ArchetypeID, VisibilityTimestamp: wakeup.VisibilityTimestamp,
	}
	mockCache := wcache.NewMockCache(s.controller)
	chasmTree := historyi.NewMockChasmTree(s.controller)
	ms := historyi.NewMockMutableState(s.controller)
	ms.EXPECT().ChasmTree().Return(chasmTree).AnyTimes()
	ms.EXPECT().Now().Return(s.now).AnyTimes()
	ms.EXPECT().RemoveDueChasmMemoryTimers(wakeup)
	ms.EXPECT().RemoveDueChasmMemoryTimers(pureWakeup)
	wfCtx := historyi.NewMockWorkflowContext(s.controller)
	wfCtx.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(ms, nil).Times(2)
	released := make(chan struct{})
	firstLoad := s.expectChasmMemoryTimerLoad(mockCache, wfCtx).Return(wfCtx, historyi.ReleaseWorkflowContextFunc(func(error) { close(released) }), nil)
	s.expectChasmMemoryTimerLoad(mockCache, wfCtx).After(firstLoad)

	started := make(chan bool, 2)
	stopped := make(chan struct{}, 2)
	chasmTree.EXPECT().ExecuteSpeculativeSideEffectTask(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ chasm.ExecutionKey, _ chasm.SpeculativeTask, _ func(chasm.NodeBackend, chasm.Context, chasm.Component) error) error {
			select {
			case <-released:
				started <- true
			default:
				started <- false
			}
			<-ctx.Done()
			stopped <- struct{}{}
			return ctx.Err()
		}).Times(2)
	wakeupHandled := make(chan struct{})
	gomock.InOrder(
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
			SideEffectTasks: make([]chasm.SpeculativeTask, 3),
		}, nil),
		chasmTree.EXPECT().DeferSpeculativeTask(gomock.Any(), s.now.Add(chasmSpeculativeTaskRetryDelay)).Return(true),
		chasmTree.EXPECT().ScheduleMemoryWakeup().Return(nil),
		chasmTree.EXPECT().RunMemoryWakeup(gomock.Any(), s.now, 16).Return(chasm.MemoryWakeupResult{
			Decision: chasm.TransitionDecision{NotifyPollers: true},
		}, nil),
		ms.EXPECT().ValidateChasmSpeculativeTransition().Return(nil),
		s.mockChasmEngine.EXPECT().NotifyExecution(chasm.ExecutionKey{
			NamespaceID: wakeup.NamespaceID,
			BusinessID:  wakeup.WorkflowID,
			RunID:       wakeup.RunID,
		}),
		chasmTree.EXPECT().ScheduleMemoryWakeup().DoAndReturn(func() error {
			close(wakeupHandled)
			return nil
		}),
	)
	// The pure task's changes stay in memory.
	wfCtx.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), gomock.Any()).Times(0)

	s.config.MemoryTimerProcessorChasmTimerSchedulerWorkerCount = func(func(int)) (int, func()) { return 1, func() {} }
	s.config.MemoryTimerProcessorChasmSideEffectWorkerCount = dynamicconfig.GetIntPropertyFn(2)
	s.config.MemoryTimerProcessorChasmSideEffectBufferSize = dynamicconfig.GetIntPropertyFn(0)
	factory := NewMemoryScheduledQueueFactory(memoryScheduledQueueFactoryParams{
		NamespaceRegistry: s.mockNamespaceCache,
		ClusterMetadata:   s.mockClusterMetadata,
		WorkflowCache:     mockCache,
		Config:            s.config,
		TimeSource:        s.timeSource,
		ChasmRegistry:     s.mockShard.ChasmRegistry(),
		ChasmEngine:       s.mockChasmEngine,
		MetricsHandler:    metrics.NoopMetricsHandler,
		TracerProvider:    telemetry.NoopTracerProvider,
		Logger:            s.logger,
	})
	factory.Start()
	defer factory.Stop()
	queue := factory.CreateQueue(s.mockShard)
	queue.Start()
	defer queue.Stop()
	queue.NotifyNewTasks([]tasks.Task{wakeup})

	for range 2 {
		select {
		case unlocked := <-started:
			s.Require().True(unlocked, "side effect started before the wake-up released the execution lock")
		case <-time.After(time.Second * 5):
			s.FailNow("side-effect workers did not start both handlers")
		}
	}
	queue.NotifyNewTasks([]tasks.Task{pureWakeup})
	select {
	case <-wakeupHandled:
		s.Empty(stopped, "pure wake-up should finish while both side effects are still running")
	case <-time.After(5 * time.Second):
		s.FailNow("CHASM memory timer did not complete the wake-up")
	}
}
