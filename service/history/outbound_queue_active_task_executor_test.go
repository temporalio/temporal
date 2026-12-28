package history

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/workercommands"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

type outboundQueueActiveTaskExecutorSuite struct {
	suite.Suite
	*require.Assertions

	controller            *gomock.Controller
	mockShard             *shard.ContextTest
	mockWorkflowCache     *cache.MockCache
	mockChasmEngine       *chasm.MockEngine
	mockNamespaceRegistry *namespace.MockRegistry
	hsmRegistry           *hsm.Registry
	mockWorkflowContext   *historyi.MockWorkflowContext
	mockMutableState      *historyi.MockMutableState
	mockExecutable        *queues.MockExecutable
	mockChasmTree         *historyi.MockChasmTree

	logger         log.Logger
	metricsHandler metrics.Handler

	namespaceID    namespace.ID
	namespaceEntry *namespace.Namespace

	executor *outboundQueueActiveTaskExecutor
}

func TestOutboundQueueActiveTaskExecutorSuite(t *testing.T) {
	s := new(outboundQueueActiveTaskExecutorSuite)
	suite.Run(t, s)
}

func (s *outboundQueueActiveTaskExecutorSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.namespaceID = tests.NamespaceID
	s.namespaceEntry = tests.GlobalNamespaceEntry

	// Setup controller and mocks
	s.controller = gomock.NewController(s.T())
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		tests.NewDynamicConfig(),
	)
	s.mockWorkflowCache = cache.NewMockCache(s.controller)
	s.mockChasmEngine = chasm.NewMockEngine(s.controller)
	s.mockNamespaceRegistry = namespace.NewMockRegistry(s.controller)
	s.hsmRegistry = hsm.NewRegistry()
	s.mockWorkflowContext = historyi.NewMockWorkflowContext(s.controller)
	s.mockMutableState = historyi.NewMockMutableState(s.controller)
	s.mockExecutable = queues.NewMockExecutable(s.controller)
	s.mockChasmTree = historyi.NewMockChasmTree(s.controller)

	s.logger = s.mockShard.GetLogger()
	s.metricsHandler = s.mockShard.GetMetricsHandler()

	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{
		Name: s.namespaceEntry.Name().String(),
		Id:   string(s.namespaceID),
	}, nil, "")
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(ns, nil).AnyTimes()
	s.mockNamespaceRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(ns.Name(), nil).AnyTimes()

	s.mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(s.mockShard.GetShardID())).AnyTimes()
	s.mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(s.namespaceEntry, nil).AnyTimes()
	s.mockShard.SetStateMachineRegistry(s.hsmRegistry)
	s.mockShard.Resource.NamespaceCache.EXPECT().
		GetNamespaceByID(gomock.Any()).
		Return(s.namespaceEntry, nil).
		AnyTimes()

	s.mockWorkflowCache.EXPECT().GetOrCreateCurrentExecution(
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Return(cache.NoopReleaseFn, nil).AnyTimes()

	s.mockMutableState.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	s.mockMutableState.EXPECT().NextTransitionCount().Return(int64(0)).AnyTimes()
	s.mockMutableState.EXPECT().GetWorkflowKey().Return(tests.WorkflowKey).AnyTimes()

	s.executor = newOutboundQueueActiveTaskExecutor(
		s.mockShard,
		s.mockWorkflowCache,
		s.logger,
		s.metricsHandler,
		s.mockChasmEngine,
		nil, // matchingClient - not used in these tests
	)
}

func (s *outboundQueueActiveTaskExecutorSuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *outboundQueueActiveTaskExecutorSuite) TestExecute_ChasmTask() {
	tv := testvars.New(s.T())
	ctx := context.Background()

	testCases := []struct {
		name                string
		setupMocks          func(*tasks.ChasmTask)
		expectHandlerCalled bool
		expectedError       string
	}{
		{
			name: "success",
			setupMocks: func(task *tasks.ChasmTask) {
				// Setup successful workflow context loading and CHASM execution

				s.mockWorkflowCache.EXPECT().
					GetOrCreateChasmExecution(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), tests.ArchetypeID, gomock.Any()).
					Return(s.mockWorkflowContext, func(error) {}, nil)

				s.mockWorkflowContext.EXPECT().
					LoadMutableState(gomock.Any(), gomock.Any()).
					Return(s.mockMutableState, nil)

				s.mockMutableState.EXPECT().
					ChasmTree().
					Return(s.mockChasmTree)

				s.mockChasmTree.EXPECT().
					ExecuteSideEffectTask(
						gomock.Any(),
						gomock.Any(),
						gomock.Any(),
						gomock.Any(),
					)
			},
			expectHandlerCalled: true,
		},
		{
			name: "mutable state failure",
			setupMocks: func(task *tasks.ChasmTask) {
				// Workflow context loads but mutable state fails
				s.mockWorkflowCache.EXPECT().
					GetOrCreateChasmExecution(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), tests.ArchetypeID, gomock.Any()).
					Return(s.mockWorkflowContext, func(error) {}, nil)

				s.mockWorkflowContext.EXPECT().
					LoadMutableState(gomock.Any(), gomock.Any()).
					Return(nil, errors.New("mutable state failed to load"))
			},
			expectHandlerCalled: false,
			expectedError:       "mutable state failed to load",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			// Create a CHASM task
			task := &tasks.ChasmTask{
				WorkflowKey: tv.Any().WorkflowKey(),
				TaskID:      s.mustGenerateTaskID(),
				Category:    tasks.CategoryOutbound,
				Destination: tv.Any().String(),
				Info: &persistencespb.ChasmTaskInfo{
					TypeId:      tv.Any().UInt32(),
					ArchetypeId: tests.ArchetypeID,
				},
			}

			tc.setupMocks(task)
			s.mockExecutable.EXPECT().GetTask().Return(task).AnyTimes()
			s.mockExecutable.EXPECT().Attempt().Return(1).AnyTimes()
			s.mockExecutable.EXPECT().GetWorkflowID().Return("").AnyTimes()

			result := s.executor.Execute(ctx, s.mockExecutable)

			if tc.expectedError != "" {
				s.Error(result.ExecutionErr)
				s.Contains(result.ExecutionErr.Error(), tc.expectedError)
			} else {
				s.NoError(result.ExecutionErr)
			}
			s.True(result.ExecutedAsActive)
			s.NotEmpty(result.ExecutionMetricTags)
		})
	}
}

func (s *outboundQueueActiveTaskExecutorSuite) TestExecute_PreValidationFails() {
	tv := testvars.New(s.T())
	ctx := context.Background()

	testCases := []struct {
		name          string
		setupTask     func() tasks.Task
		setupMocks    func(tasks.Task)
		expectedError string
	}{
		{
			name: "invalid task type",
			setupTask: func() tasks.Task {
				// Create a task type that's NOT StateMachineOutboundTask or ChasmTask
				return &tasks.ActivityTask{
					WorkflowKey: tv.Any().WorkflowKey(),
					TaskID:      s.mustGenerateTaskID(),
					TaskQueue:   tv.Any().String(),
				}
			},
			setupMocks:    func(task tasks.Task) {},
			expectedError: "unknown task type",
		},
		{
			name: "clock validation failure",
			setupTask: func() tasks.Task {
				return &tasks.ChasmTask{
					Destination: tv.Any().String(),
					TaskID:      math.MaxInt64,
					Info:        &persistencespb.ChasmTaskInfo{},
				}
			},
			setupMocks:    func(task tasks.Task) {},
			expectedError: "task clock validation failed",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			task := tc.setupTask()
			tc.setupMocks(task)
			s.mockExecutable.EXPECT().GetTask().Return(task)
			s.mockExecutable.EXPECT().Attempt().Return(1).AnyTimes()
			s.mockExecutable.EXPECT().GetWorkflowID().Return("").AnyTimes()

			result := s.executor.Execute(ctx, s.mockExecutable)

			s.Error(result.ExecutionErr)
			s.Contains(result.ExecutionErr.Error(), tc.expectedError)
			s.True(result.ExecutedAsActive)
			s.NotEmpty(result.ExecutionMetricTags)
		})
	}
}

func (s *outboundQueueActiveTaskExecutorSuite) TestExecute_WorkerCommandsTask_ExceedsMaxAttempts() {
	ctx := context.Background()

	mockClient := matchingservicemock.NewMockMatchingServiceClient(s.controller)
	mockClient.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).Times(0)
	s.executor.workerCommandsDispatcher = workercommands.NewDispatcher(
		mockClient,
		s.mockShard.GetConfig(),
		s.metricsHandler,
		s.logger,
	)

	task := &tasks.WorkerCommandsTask{
		WorkflowKey: tests.WorkflowKey,
		TaskID:      s.mustGenerateTaskID(),
		Destination: "test-control-queue",
		Commands: []*workerpb.WorkerCommand{
			{Type: &workerpb.WorkerCommand_CancelActivity{
				CancelActivity: &workerpb.CancelActivityCommand{TaskToken: []byte("token")},
			}},
		},
	}

	s.mockShard.GetConfig().WorkerCommandsMaxAttempts = dynamicconfig.GetIntPropertyFn(3)
	s.mockExecutable.EXPECT().GetTask().Return(task).AnyTimes()
	s.mockExecutable.EXPECT().Attempt().Return(4).AnyTimes()
	s.mockExecutable.EXPECT().GetWorkflowID().Return("").AnyTimes()

	result := s.executor.Execute(ctx, s.mockExecutable)

	s.NoError(result.ExecutionErr)
	s.True(result.ExecutedAsActive)
}

func (s *outboundQueueActiveTaskExecutorSuite) mustGenerateTaskID() int64 {
	taskID, err := s.mockShard.GenerateTaskID()
	s.NoError(err)
	return taskID
}

type outboundTimeoutTestTask struct{}

// A task type registered with WithOutboundTimeout gets that deadline; others keep the default.
func (s *outboundQueueActiveTaskExecutorSuite) TestExecute_ChasmTaskTimeout() {
	lib := chasm.NewMockLibrary(s.controller)
	lib.EXPECT().Name().Return("timeouttest").AnyTimes()
	lib.EXPECT().Components().Return(nil).AnyTimes()
	lib.EXPECT().Tasks().Return([]*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask("slow", chasm.NewMockSideEffectTaskHandler[any, *outboundTimeoutTestTask](s.controller),
			chasm.WithOutboundTimeout(2*time.Minute)),
	}).AnyTimes()
	lib.EXPECT().NexusServices().Return(nil).AnyTimes()
	lib.EXPECT().NexusServiceProcessors().Return(nil).AnyTimes()
	registry := chasm.NewRegistry(s.logger)
	s.NoError(registry.Register(lib))
	s.mockShard.SetChasmRegistry(registry)
	slowID, ok := registry.TaskIDFor(&outboundTimeoutTestTask{})
	s.True(ok)

	tv := testvars.New(s.T())
	for _, tc := range []struct {
		name   string
		typeID uint32
		want   time.Duration
	}{
		{"registered timeout", slowID, 2 * time.Minute},
		{"default", slowID + 1, outboundTaskTimeout},
	} {
		s.Run(tc.name, func() {
			task := &tasks.ChasmTask{
				WorkflowKey: tv.Any().WorkflowKey(),
				TaskID:      s.mustGenerateTaskID(),
				Category:    tasks.CategoryOutbound,
				Destination: tv.Any().String(),
				Info:        &persistencespb.ChasmTaskInfo{TypeId: tc.typeID, ArchetypeId: tests.ArchetypeID},
			}
			var deadline time.Time
			s.mockWorkflowCache.EXPECT().
				GetOrCreateChasmExecution(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), tests.ArchetypeID, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _, _, _, _, _ any) (historyi.WorkflowContext, historyi.ReleaseWorkflowContextFunc, error) {
					deadline, _ = ctx.Deadline()
					return s.mockWorkflowContext, func(error) {}, nil
				})
			s.mockWorkflowContext.EXPECT().LoadMutableState(gomock.Any(), gomock.Any()).Return(s.mockMutableState, nil)
			s.mockMutableState.EXPECT().ChasmTree().Return(s.mockChasmTree)
			s.mockChasmTree.EXPECT().ExecuteSideEffectTask(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any())
			executable := queues.NewMockExecutable(s.controller)
			executable.EXPECT().GetTask().Return(task).AnyTimes()
			executable.EXPECT().Attempt().Return(1).AnyTimes()
			executable.EXPECT().GetWorkflowID().Return("").AnyTimes()

			start := time.Now()
			result := s.executor.Execute(context.Background(), executable)
			s.NoError(result.ExecutionErr)
			s.WithinDuration(start.Add(tc.want), deadline, time.Second)
		})
	}
}
