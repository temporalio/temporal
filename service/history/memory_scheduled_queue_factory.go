package history

import (
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/server/chasm"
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

		OutboundScheduler  *outboundHostScheduler
		CircuitBreakerPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool
		ExecutorWrapper    queues.ExecutorWrapper `optional:"true"`
	}

	memoryScheduledQueueFactory struct {
		workflowTaskTimeoutScheduler ctasks.Scheduler[ctasks.Task]
		chasmTimerScheduler          ctasks.Scheduler[ctasks.Task]
		sideEffectPool               ctasks.RunnableScheduler
		outboundScheduler            *outboundHostScheduler
		circuitBreakerPool           *circuitbreakerpool.OutboundQueueCircuitBreakerPool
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

type chasmSideEffectPoolLimits struct {
	config *configs.Config
}

func (l chasmSideEffectPoolLimits) Concurrency() int {
	return max(1, l.config.MemoryTimerProcessorChasmSideEffectWorkerCount())
}

func (l chasmSideEffectPoolLimits) BufferSize() int {
	return l.config.MemoryTimerProcessorChasmSideEffectBufferSize()
}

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

	return &memoryScheduledQueueFactory{
		workflowTaskTimeoutScheduler: workflowTaskTimeoutScheduler,
		chasmTimerScheduler:          chasmTimerScheduler,
		sideEffectPool: ctasks.NewDynamicWorkerPoolScheduler(
			chasmSideEffectPoolLimits{params.Config},
			params.MetricsHandler.WithTags(metrics.OperationTag("ChasmSpeculativeSideEffect")),
		),
		priorityAssigner: queues.NewPriorityAssigner(
			params.NamespaceRegistry,
			params.ClusterMetadata.GetCurrentClusterName(),
		),
		circuitBreakerPool: params.CircuitBreakerPool,
		outboundScheduler:  params.OutboundScheduler,
		namespaceRegistry:  params.NamespaceRegistry,
		clusterMetadata:    params.ClusterMetadata,
		workflowCache:      params.WorkflowCache,
		timeSource:         params.TimeSource,
		chasmRegistry:      params.ChasmRegistry,
		chasmEngine:        params.ChasmEngine,
		metricsHandler:     metricsHandler,
		tracer:             params.TracerProvider.Tracer(telemetry.ComponentQueueMemory),
		logger:             logger,
		executorWrapper:    params.ExecutorWrapper,
	}
}

func (f *memoryScheduledQueueFactory) Start() {
	f.workflowTaskTimeoutScheduler.Start()
	f.chasmTimerScheduler.Start()
}

func (f *memoryScheduledQueueFactory) Stop() {
	f.workflowTaskTimeoutScheduler.Stop()
	f.chasmTimerScheduler.Stop()
	f.sideEffectPool.InitiateShutdown()
	f.sideEffectPool.WaitShutdown()
}

func (f *memoryScheduledQueueFactory) CreateQueue(
	shardCtx historyi.ShardContext,
) queues.Queue {

	// Reuse TimerQueueActiveTaskExecutor only for speculative workflow task timeouts and CHASM
	// memory timers. Unused dependencies are nil.
	timerExecutor := newTimerQueueActiveTaskExecutor(
		shardCtx,
		f.workflowCache,
		nil,
		f.logger,
		f.metricsHandler,
		shardCtx.GetConfig(),
		nil,
		f.chasmEngine,
	)
	timerExecutor.circuitBreakerPool = f.circuitBreakerPool
	timerExecutor.submitSideEffect = f.trySubmitSideEffect
	var speculativeTaskExecutor queues.Executor = timerExecutor
	if f.executorWrapper != nil {
		speculativeTaskExecutor = f.executorWrapper.Wrap(speculativeTaskExecutor)
	}

	return queues.NewSpeculativeTaskQueue(
		f.workflowTaskTimeoutScheduler,
		f.chasmTimerScheduler,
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

func (f *memoryScheduledQueueFactory) trySubmitSideEffect(key tasks.TaskGroupNamespaceIDAndDestination, work ctasks.Runnable) bool {
	if key.Destination != "" {
		return f.outboundScheduler.TrySubmitRunnable(key, work)
	}
	return f.sideEffectPool.TrySubmit(work)
}
