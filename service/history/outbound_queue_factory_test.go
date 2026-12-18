package history

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/circuitbreaker"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/replication/eventhandler"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

func TestSpeculativeAndDurableSideEffectsShareOutboundCapacity(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	config := configs.NewConfig(dynamicconfig.NewNoopCollection(), 1)
	config.OutboundQueueGroupLimiterConcurrency = dynamicconfig.GetIntPropertyFnFilteredByDestination(1)
	config.OutboundQueueGroupLimiterBufferSize = dynamicconfig.GetIntPropertyFnFilteredByDestination(0)
	registry := namespace.NewMockRegistry(ctrl)
	registry.EXPECT().GetNamespaceName(tests.NamespaceID).Return(tests.Namespace, nil).AnyTimes()
	logger := log.NewTestLogger()
	outbound := newOutboundHostScheduler(QueueFactoryBaseParams{
		NamespaceRegistry: registry,
		Config:            config,
		MetricsHandler:    metrics.NoopMetricsHandler,
		Logger:            logger,
	}, circuitbreakerpool.OutboundQueueCircuitBreakerPoolProvider(registry, config, logger))
	outbound.Start()
	t.Cleanup(outbound.Stop)
	memory := &memoryScheduledQueueFactory{outboundScheduler: outbound}
	key := tasks.TaskGroupNamespaceIDAndDestination{
		TaskGroup: "callback", NamespaceID: tests.NamespaceID.String(), Destination: "destination-a",
	}
	started := make(chan struct{}, 1)
	work := ctasks.NewMockRunnable(ctrl)
	work.EXPECT().Run(gomock.Any()).Do(func(ctx context.Context) {
		started <- struct{}{}
		<-ctx.Done()
	})
	require.True(t, memory.trySubmitSideEffect(key, work))
	await.Rcv(t, started)

	task := &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(key.NamespaceID, "workflow", "run"),
		Destination: key.Destination,
	}
	task.SetOutboundTaskGroup(key.TaskGroup)
	durable := queues.NewMockExecutable(ctrl)
	durable.EXPECT().GetTask().Return(task).AnyTimes()
	require.False(t, outbound.TrySubmit(durable))

	key.Destination = "destination-b"
	ran := make(chan struct{}, 1)
	other := ctasks.NewMockRunnable(ctrl)
	other.EXPECT().Run(gomock.Any()).Do(func(context.Context) { ran <- struct{}{} })
	require.True(t, memory.trySubmitSideEffect(key, other))
	await.Rcv(t, ran)
}

func TestOutboundQueueFactory_ChasmTaskGroupWiring(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	chasmRegistry := chasm.NewRegistry(log.NewTestLogger())
	lib := chasm.NewMockLibrary(ctrl)
	lib.EXPECT().Name().Return("TestLib").AnyTimes()
	lib.EXPECT().Components().Return(nil)
	lib.EXPECT().NexusServices().Return(nil)
	lib.EXPECT().NexusServiceProcessors().Return(nil)
	type testTaskType struct{}
	lib.EXPECT().Tasks().Return([]*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask(
			"MyTask",
			chasm.NewMockSideEffectTaskHandler[*chasm.MockComponent, testTaskType](ctrl),
			chasm.WithTaskGroup("my-task-group"),
		),
	})
	require.NoError(t, chasmRegistry.Register(lib))

	config := tests.NewDynamicConfig()
	mockShard := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{
		ShardId: 1,
		RangeId: 1,
		Owner:   "test-owner",
	}, config)
	mockShard.SetChasmRegistry(chasmRegistry)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()

	taskTypeID := chasm.GenerateTypeID("TestLib.MyTask")
	chasmTask := &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(tests.NamespaceID.String(), "wf-id", "run-id"),
		Category:    tasks.CategoryOutbound,
		Destination: "test-destination",
		TaskID:      1,
		Info:        &persistencespb.ChasmTaskInfo{TypeId: taskTypeID},
	}
	require.Empty(t, chasmTask.OutboundTaskGroup(), "task group should not be set before loading through queue")

	mockShard.Resource.ExecutionMgr.EXPECT().GetHistoryTasks(gomock.Any(), gomock.Any()).Return(
		&persistence.GetHistoryTasksResponse{
			Tasks: []tasks.Task{chasmTask},
		}, nil,
	).AnyTimes()

	nsRegistry := namespace.NewMockRegistry(ctrl)
	nsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-ns"), nil).AnyTimes()
	nsRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	rateLimiter, err := queues.NewPrioritySchedulerRateLimiter(
		func(string) float64 { return 100 },
		func() float64 { return 100 },
		func(string) float64 { return 100 },
		func() float64 { return 100 },
	)
	require.NoError(t, err)

	cbPool := &circuitbreakerpool.OutboundQueueCircuitBreakerPool{
		CircuitBreakerPool: circuitbreakerpool.NewCircuitBreakerPool(
			func(tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
				cb := circuitbreaker.NewTwoStepCircuitBreakerWithDynamicSettings(circuitbreaker.Settings{Name: "test"})
				cb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
				return cb
			},
		),
	}

	taskCh := make(chan tasks.Task, 1)
	baseParams := QueueFactoryBaseParams{
		NamespaceRegistry:    nsRegistry,
		ClusterMetadata:      mockShard.Resource.ClusterMetadata,
		WorkflowCache:        cache.NewMockCache(ctrl),
		Config:               configs.NewConfig(dynamicconfig.NewNoopCollection(), 1),
		TimeSource:           clock.NewRealTimeSource(),
		MetricsHandler:       metrics.NoopMetricsHandler,
		TracerProvider:       telemetry.NoopTracerProvider,
		Logger:               log.NewTestLogger(),
		SchedulerRateLimiter: rateLimiter,
		DLQWriter:            nil,
		ExecutorWrapper:      &captureExecutorWrapper{taskCh: taskCh},
		Serializer:           serialization.NewSerializer(),
		RemoteHistoryFetcher: eventhandler.NewMockHistoryPaginatedFetcher(ctrl),
		ChasmEngine:          chasm.NewMockEngine(ctrl),
		ChasmRegistry:        chasmRegistry,
	}
	factory := NewOutboundQueueFactory(outboundQueueFactoryParams{
		QueueFactoryBaseParams: baseParams,
		ClientBean:             client.NewMockBean(ctrl),
		HostScheduler:          newOutboundHostScheduler(baseParams, cbPool),
		MatchingClient:         nil,
	})

	queue := factory.CreateQueue(mockShard)
	require.NotNil(t, queue)

	factory.Start()
	defer factory.Stop()

	queue.Start()
	defer queue.Stop()

	queue.NotifyNewTasks([]tasks.Task{chasmTask})

	select {
	case executedTask := <-taskCh:
		ct, ok := executedTask.(*tasks.ChasmTask)
		require.True(t, ok, "expected ChasmTask, got %T", executedTask)
		require.Equal(t, "my-task-group", ct.OutboundTaskGroup())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for task to reach executor")
	}
}

// captureExecutorWrapper intercepts tasks at the executor level.
type captureExecutorWrapper struct {
	taskCh chan<- tasks.Task
}

func (w *captureExecutorWrapper) Wrap(delegate queues.Executor) queues.Executor {
	return &captureExecutor{taskCh: w.taskCh}
}

// captureExecutor captures the first task it sees and sends it to the channel.
type captureExecutor struct {
	taskCh chan<- tasks.Task
}

func (e *captureExecutor) Execute(_ context.Context, executable queues.Executable) queues.ExecuteResponse {
	select {
	case e.taskCh <- executable.GetTask():
	default:
	}
	return queues.ExecuteResponse{}
}

func TestNexusOperationDestinationThrottled(t *testing.T) {
	t.Parallel()
	settings := dynamicconfig.DefaultTaskThrottleControllerSettings
	settings.Enabled = true
	state := queues.NewThrottleState(func() dynamicconfig.TaskThrottleControllerSettings { return settings }, clock.NewEventTimeSource(), metrics.NoopMetricsHandler)
	allowed, _ := state.Admit(queues.ThrottleKey{
		Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT, NamespaceName: "caller", Destination: "endpoint",
	})
	require.True(t, allowed)
	isThrottled := NexusOperationDestinationThrottledProvider(state)
	require.True(t, isThrottled("caller", "endpoint"))
	require.False(t, isThrottled("other caller", "endpoint"))
	require.False(t, isThrottled("caller", "other endpoint"))
}
