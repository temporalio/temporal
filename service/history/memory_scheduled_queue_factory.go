package history

import (
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/circuitbreaker"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/fx"
)

type (
	memoryScheduledQueueFactoryParams struct {
		fx.In

		NamespaceRegistry namespace.Registry
		ClusterMetadata   cluster.Metadata
		WorkflowCache     wcache.Cache
		Config            *configs.Config
		TimeSource        clock.TimeSource
		ChasmRegistry     *chasm.Registry
		ChasmEngine       chasm.Engine
		MetricsHandler    metrics.Handler
		TracerProvider    trace.TracerProvider
		Logger            log.SnTaggedLogger

		OutboundCircuitBreakerPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool
		ExecutorWrapper            queues.ExecutorWrapper `optional:"true"`
	}

	memoryScheduledQueueFactory struct {
		workflowTaskTimeoutScheduler ctasks.Scheduler[ctasks.Task]
		chasmTimerScheduler          ctasks.Scheduler[ctasks.Task]
		chasmSideEffectScheduler     ctasks.Scheduler[ctasks.Task]
		outboundCircuitBreakerPool   *circuitbreakerpool.OutboundQueueCircuitBreakerPool
		priorityAssigner             queues.PriorityAssigner

		namespaceRegistry namespace.Registry
		clusterMetadata   cluster.Metadata
		workflowCache     wcache.Cache
		timeSource        clock.TimeSource
		chasmRegistry     *chasm.Registry
		chasmEngine       chasm.Engine
		metricsHandler    metrics.Handler
		tracer            trace.Tracer
		logger            log.SnTaggedLogger

		executorWrapper queues.ExecutorWrapper
	}
)

func NewMemoryScheduledQueueFactory(
	params memoryScheduledQueueFactoryParams,
) QueueFactory {
	logger := log.With(params.Logger, tag.ComponentMemoryScheduledQueue)
	metricsHandler := params.MetricsHandler.WithTags(metrics.OperationTag(metrics.OperationMemoryScheduledQueueProcessorScope))

	// Schedulers don't buffer tasks. If all workers are busy, memoryScheduledQueue reschedules tasks into itself.
	workflowTaskTimeoutScheduler := ctasks.NewFIFOScheduler[ctasks.Task](
		&ctasks.FIFOSchedulerOptions{
			QueueSize:   0,
			WorkerCount: params.Config.MemoryTimerProcessorSchedulerWorkerCount,
		},
		logger,
	)
	chasmTimerScheduler := ctasks.NewFIFOScheduler[ctasks.Task](
		&ctasks.FIFOSchedulerOptions{
			QueueSize:   0,
			WorkerCount: params.Config.MemoryTimerProcessorChasmTimerSchedulerWorkerCount,
		},
		logger,
	)

	chasmSideEffectScheduler := ctasks.NewFIFOScheduler[ctasks.Task](
		&ctasks.FIFOSchedulerOptions{
			QueueSize:   0,
			WorkerCount: params.Config.MemoryTimerProcessorChasmSideEffectSchedulerWorkerCount,
		},
		logger,
	)

	return &memoryScheduledQueueFactory{
		workflowTaskTimeoutScheduler: workflowTaskTimeoutScheduler,
		chasmTimerScheduler:          chasmTimerScheduler,
		chasmSideEffectScheduler:     chasmSideEffectScheduler,
		outboundCircuitBreakerPool:   params.OutboundCircuitBreakerPool,
		priorityAssigner: queues.NewPriorityAssigner(
			params.NamespaceRegistry,
			params.ClusterMetadata.GetCurrentClusterName(),
		),
		namespaceRegistry: params.NamespaceRegistry,
		clusterMetadata:   params.ClusterMetadata,
		workflowCache:     params.WorkflowCache,
		timeSource:        params.TimeSource,
		chasmRegistry:     params.ChasmRegistry,
		chasmEngine:       params.ChasmEngine,
		metricsHandler:    metricsHandler,
		tracer:            params.TracerProvider.Tracer(telemetry.ComponentQueueMemory),
		logger:            logger,
		executorWrapper:   params.ExecutorWrapper,
	}
}

func (f *memoryScheduledQueueFactory) Start() {
	f.workflowTaskTimeoutScheduler.Start()
	f.chasmTimerScheduler.Start()
	f.chasmSideEffectScheduler.Start()
}

func (f *memoryScheduledQueueFactory) Stop() {
	f.workflowTaskTimeoutScheduler.Stop()
	f.chasmTimerScheduler.Stop()
	f.chasmSideEffectScheduler.Stop()
}

func (f *memoryScheduledQueueFactory) CreateQueue(
	shardCtx historyi.ShardContext,
) queues.Queue {

	// Reuse TimerQueueActiveTaskExecutor only for speculative workflow task timeouts, CHASM memory timers and
	// speculative CHASM side-effect tasks. Unused dependencies are nil.
	speculativeTaskExecutor := newTimerQueueActiveTaskExecutor(
		shardCtx,
		f.workflowCache,
		nil,
		f.logger,
		f.metricsHandler,
		shardCtx.GetConfig(),
		nil,
		f.chasmEngine,
	)
	if f.executorWrapper != nil {
		speculativeTaskExecutor = f.executorWrapper.Wrap(speculativeTaskExecutor)
	}

	return queues.NewSpeculativeTaskQueue(
		f.workflowTaskTimeoutScheduler,
		f.chasmTimerScheduler,
		f.chasmSideEffectScheduler,
		shardCtx.GetConfig().MemoryTimerProcessorChasmSideEffectMaxPendingTasks,
		func(key tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
			return f.outboundCircuitBreakerPool.Get(key)
		},
		f.priorityAssigner,
		speculativeTaskExecutor,
		f.namespaceRegistry,
		f.clusterMetadata,
		f.timeSource,
		f.chasmRegistry,
		f.metricsHandler,
		f.tracer,
		f.logger,
	)
}
