package history

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/circuitbreaker"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/queues"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"go.temporal.io/server/service/history/replication/eventhandler"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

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
	factory := NewOutboundQueueFactory(outboundQueueFactoryParams{
		QueueFactoryBaseParams: QueueFactoryBaseParams{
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
		},
		ClientBean:         client.NewMockBean(ctrl),
		CircuitBreakerPool: cbPool,
		MatchingClient:     nil,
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

// TestOutboundQueue_BreakerBlockedTasksDelayHealthyDestination runs the real outbound queue wiring
// (reader, host scheduler, rescheduler, circuit breaker) over tasks for a destination whose circuit
// breaker trips and tasks for a healthy destination, and checks how long the healthy ones take.
//
// The healthy tasks overflow their group's concurrency and buffer limits, so some of them go
// through the rescheduler. Breaker-blocked tasks keep going there too, and keep their own group
// full while they're rejected. The rescheduler stops draining a line when the scheduler refuses the
// task at its head, so if blocked and healthy tasks shared a line (as they did when lines were keyed
// by namespace and priority only), blocked tasks would hold back healthy tasks in the same namespace.
func TestOutboundQueue_BreakerBlockedTasksDelayHealthyDestination(t *testing.T) {
	const (
		numHealthy = 300
		numBlocked = 300
		// The healthy tasks complete in about 2s, with or without blocked tasks; the limit leaves
		// room for slow machines. Before lines were keyed by group, blocked tasks in the same
		// namespace pushed this to ~20s.
		maxHealthyElapsed = 10 * time.Second
	)
	nsA := namespace.ID("ns-a-id")
	nsB := namespace.ID("ns-b-id")

	for _, tc := range []struct {
		name      string
		healthyNS namespace.ID
		blocked   int
	}{
		{name: "NoBlockedTasks", healthyNS: nsA, blocked: 0},
		{name: "BlockedTasksInSameNamespace", healthyNS: nsA, blocked: numBlocked},
		{name: "BlockedTasksInOtherNamespace", healthyNS: nsB, blocked: numBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				elapsed, rejections := runOutboundQueue(t, newOutboundTestTasks(nsA, tc.blocked, tc.healthyNS, numHealthy), numHealthy)
				t.Logf("%d healthy tasks completed in %v; circuit breaker rejected %d attempts",
					numHealthy, elapsed, rejections)
				require.LessOrEqual(t, elapsed, maxHealthyElapsed, "healthy tasks were delayed")
			})
		})
	}
}

// newOutboundTestTasks returns numBlocked tasks for "dead-destination" in blockedNS, followed by
// numHealthy tasks for "healthy-destination" in healthyNS.
func newOutboundTestTasks(
	blockedNS namespace.ID,
	numBlocked int,
	healthyNS namespace.ID,
	numHealthy int,
) []tasks.Task {
	taskList := make([]tasks.Task, 0, numBlocked+numHealthy)
	nextID := int64(1)
	// Blocked tasks first, so they're loaded first and stay ahead of the healthy ones.
	for range numBlocked {
		taskList = append(taskList, newOutboundTestTask(blockedNS, "dead-destination", nextID))
		nextID++
	}
	for range numHealthy {
		taskList = append(taskList, newOutboundTestTask(healthyNS, "healthy-destination", nextID))
		nextID++
	}
	return taskList
}

func newOutboundTestTask(nsID namespace.ID, destination string, taskID int64) *tasks.ChasmTask {
	return &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(nsID.String(), "wf-id", "run-id"),
		Category:    tasks.CategoryOutbound,
		Destination: destination,
		TaskID:      taskID,
		Info:        &persistencespb.ChasmTaskInfo{TypeId: chasm.GenerateTypeID("TestLib.MyTask")},
	}
}

// runOutboundQueue runs a real outbound queue over a fake task store holding taskList, with an
// executor that fails every task for "dead-destination" with a DestinationDownError, so its circuit
// breaker opens and stays open. Every other task waits until the scheduler has rejected at least
// one healthy task (so healthy tasks have overflowed into the rescheduler), then completes after
// 5ms. It returns once numHealthy of those other tasks have completed, with how long that took and
// how many attempts circuit breakers rejected.
func runOutboundQueue(t *testing.T, taskList []tasks.Task, numHealthy int) (time.Duration, int64) {
	logger := log.NewTestLogger()
	ctrl := gomock.NewController(t)

	chasmRegistry := chasm.NewRegistry(logger)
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
			chasm.WithTaskGroup("test-task-group"),
		),
	})
	require.NoError(t, chasmRegistry.Register(lib))

	dcClient := dynamicconfig.NewMemoryClient()
	dcClient.OverrideSetting(dynamicconfig.OutboundQueueCircuitBreakerSettings, map[string]any{"Timeout": "1h"})
	dcClient.OverrideSetting(dynamicconfig.OutboundProcessorUpdateAckInterval, time.Hour)
	dcClient.OverrideSetting(dynamicconfig.OutboundQueueGroupLimiterBufferSize, 100)
	dcClient.OverrideSetting(dynamicconfig.OutboundQueueGroupLimiterConcurrency, 100)
	dcClient.OverrideSetting(dynamicconfig.OutboundQueueHostSchedulerMaxTaskRPS, 100.0)
	config := configs.NewConfig(dynamicconfig.NewCollection(dcClient, logger), 1)

	mockShard := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{
		ShardId: 1,
		RangeId: 1,
		Owner:   "test-owner",
	}, tests.NewDynamicConfig())
	mockShard.SetChasmRegistry(chasmRegistry)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()
	mockShard.Resource.ExecutionMgr.EXPECT().GetHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *persistence.GetHistoryTasksRequest) (*persistence.GetHistoryTasksResponse, error) {
			return pageOutboundTestTasks(taskList, req), nil
		},
	).AnyTimes()

	nsRegistry := namespace.NewMockRegistry(ctrl)
	nsRegistry.EXPECT().GetNamespaceName(gomock.Any()).DoAndReturn(
		func(id namespace.ID) (namespace.Name, error) { return namespace.Name("name-" + id.String()), nil },
	).AnyTimes()
	nsRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	rateLimiter, err := queues.NewPrioritySchedulerRateLimiter(
		func(string) float64 { return 100 },
		func() float64 { return 100 },
		func(string) float64 { return 100 },
		func() float64 { return 100 },
	)
	require.NoError(t, err)

	executor := &destinationExecutor{
		healthyLatency: 5 * time.Millisecond,
		healthyDone:    make(chan struct{}, numHealthy),
	}
	realCBPool := circuitbreakerpool.OutboundQueueCircuitBreakerPoolProvider(nsRegistry, config, logger)
	var rejections atomic.Int64
	cbPool := &circuitbreakerpool.OutboundQueueCircuitBreakerPool{
		CircuitBreakerPool: circuitbreakerpool.NewCircuitBreakerPool(
			func(key tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
				return &rejectionCountingBreaker{TwoStepCircuitBreaker: realCBPool.Get(key), rejections: &rejections}
			},
		),
	}
	executor.releaseHealthy = make(chan struct{})
	releaseHealthy := sync.OnceFunc(func() { close(executor.releaseHealthy) })
	healthyRejected := make(chan struct{})
	signalHealthyRejected := sync.OnceFunc(func() { close(healthyRejected) })
	metricsHandler := metricstest.NewCaptureHandler()
	rejected := metrics.DynamicWorkerPoolSchedulerRejectedTasks.Name()
	destination := metrics.DestinationTag("healthy-destination")
	capture := metricsHandler.StartCaptureWithFilter(func(name string, r *metricstest.CapturedRecording) bool {
		if name == rejected && r.Tags[destination.Key] == destination.Value {
			signalHealthyRejected()
		}
		return false // The test only needs the signal.
	})
	defer metricsHandler.StopCapture(capture)

	factory := NewOutboundQueueFactory(outboundQueueFactoryParams{
		QueueFactoryBaseParams: QueueFactoryBaseParams{
			NamespaceRegistry:    nsRegistry,
			ClusterMetadata:      mockShard.Resource.ClusterMetadata,
			WorkflowCache:        cache.NewMockCache(ctrl),
			Config:               config,
			TimeSource:           clock.NewRealTimeSource(),
			MetricsHandler:       metricsHandler,
			TracerProvider:       telemetry.NoopTracerProvider,
			Logger:               logger,
			SchedulerRateLimiter: rateLimiter,
			ExecutorWrapper:      executor,
			Serializer:           serialization.NewSerializer(),
			RemoteHistoryFetcher: eventhandler.NewMockHistoryPaginatedFetcher(ctrl),
			ChasmEngine:          chasm.NewMockEngine(ctrl),
			ChasmRegistry:        chasmRegistry,
		},
		ClientBean:         client.NewMockBean(ctrl),
		CircuitBreakerPool: cbPool,
	})

	queue := factory.CreateQueue(mockShard)
	factory.Start()
	defer factory.Stop()

	start := time.Now()
	queue.Start()
	defer queue.Stop()
	defer releaseHealthy() // Let workers exit before stopping the queue on failure.
	queue.NotifyNewTasks(taskList)

	timeout := time.After(time.Minute)
	select {
	case <-healthyRejected:
		releaseHealthy()
	case <-timeout:
		require.FailNow(t, "healthy worker pool never rejected a task")
	}
	for i := range numHealthy {
		select {
		case <-executor.healthyDone:
		case <-timeout:
			require.FailNow(t, "timed out waiting for healthy tasks", "%d of %d completed", i, numHealthy)
		}
	}
	return time.Since(start), rejections.Load()
}

// rejectionCountingBreaker counts the attempts its circuit breaker rejects.
type rejectionCountingBreaker struct {
	circuitbreaker.TwoStepCircuitBreaker
	rejections *atomic.Int64
}

func (b *rejectionCountingBreaker) Allow() (func(bool), error) {
	done, err := b.TwoStepCircuitBreaker.Allow()
	if err != nil {
		b.rejections.Add(1)
	}
	return done, err
}

// pageOutboundTestTasks serves GetHistoryTasks from an in-memory, TaskID-ordered task list.
func pageOutboundTestTasks(taskList []tasks.Task, req *persistence.GetHistoryTasksRequest) *persistence.GetHistoryTasksResponse {
	start := 0
	if len(req.NextPageToken) > 0 {
		start = int(binary.BigEndian.Uint64(req.NextPageToken))
	}
	resp := &persistence.GetHistoryTasksResponse{}
	for i := start; i < len(taskList); i++ {
		key := taskList[i].GetKey()
		if key.CompareTo(req.InclusiveMinTaskKey) < 0 || key.CompareTo(req.ExclusiveMaxTaskKey) >= 0 {
			continue
		}
		if len(resp.Tasks) == req.BatchSize {
			resp.NextPageToken = binary.BigEndian.AppendUint64(nil, uint64(i))
			break
		}
		resp.Tasks = append(resp.Tasks, taskList[i])
	}
	return resp
}

// destinationExecutor fails every task for "dead-destination" with a DestinationDownError (so its
// circuit breaker trips). Healthy tasks wait for the pool rejection signal before completing.
type destinationExecutor struct {
	healthyLatency time.Duration
	healthyDone    chan struct{}
	releaseHealthy chan struct{}
}

func (e *destinationExecutor) Wrap(queues.Executor) queues.Executor { return e }

func (e *destinationExecutor) Execute(_ context.Context, executable queues.Executable) queues.ExecuteResponse {
	if executable.GetTask().(tasks.HasDestination).GetDestination() == "dead-destination" {
		return queues.ExecuteResponse{
			ExecutionErr:     queueserrors.NewDestinationDownError("dead", serviceerror.NewUnavailable("dead")),
			ExecutedAsActive: true,
		}
	}
	<-e.releaseHealthy
	time.Sleep(e.healthyLatency) //nolint:forbidigo // simulates the destination's response latency, not a wait for a condition
	e.healthyDone <- struct{}{}
	return queues.ExecuteResponse{ExecutedAsActive: true}
}
