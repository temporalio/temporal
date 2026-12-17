package queues

import (
	"math"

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
	"go.temporal.io/server/service/history/tasks"
)

type (
	// SpeculativeTaskQueue runs in-memory tasks: speculative workflow task timeouts, CHASM memory timers and
	// the side-effect tasks of speculative CHASM transitions. Each kind has its own scheduler so they don't delay
	// each other.
	SpeculativeTaskQueue struct {
		workflowTaskTimeoutQueue *memoryScheduledQueue
		chasmTimerQueue          *memoryScheduledQueue
		chasmSideEffectQueue     *memoryScheduledQueue
		executor                 Executor // *timerQueueActiveTaskExecutor
		priorityAssigner         PriorityAssigner
		// outboundCircuitBreaker returns the outbound queue's circuit breaker for a destination, so speculative
		// side-effect tasks back off from a destination that durable ones found down, and the reverse.
		outboundCircuitBreaker func(tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker

		namespaceRegistry namespace.Registry
		clusterMetadata   cluster.Metadata
		timeSource        clock.TimeSource
		chasmRegistry     *chasm.Registry
		metricsHandler    metrics.Handler
		tracer            trace.Tracer
		logger            log.SnTaggedLogger
	}
)

func NewSpeculativeTaskQueue(
	workflowTaskTimeoutScheduler ctasks.Scheduler[ctasks.Task],
	chasmTimerScheduler ctasks.Scheduler[ctasks.Task],
	chasmSideEffectScheduler ctasks.Scheduler[ctasks.Task],
	chasmSideEffectMaxTasks func() int,
	outboundCircuitBreaker func(tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker,
	priorityAssigner PriorityAssigner,
	executor Executor,
	namespaceRegistry namespace.Registry,
	clusterMetadata cluster.Metadata,
	timeSource clock.TimeSource,
	chasmRegistry *chasm.Registry,
	metricsHandler metrics.Handler,
	tracer trace.Tracer,
	logger log.SnTaggedLogger,
) *SpeculativeTaskQueue {
	return &SpeculativeTaskQueue{
		workflowTaskTimeoutQueue: newMemoryScheduledQueue(
			workflowTaskTimeoutScheduler,
			nil,
			timeSource,
			logger,
			metricsHandler,
		),
		chasmTimerQueue: newMemoryScheduledQueue(
			chasmTimerScheduler,
			nil,
			timeSource,
			logger,
			metricsHandler,
		),
		chasmSideEffectQueue: newMemoryScheduledQueue(
			chasmSideEffectScheduler,
			func() int {
				if maxTasks := chasmSideEffectMaxTasks(); maxTasks > 0 {
					return maxTasks
				}
				return math.MaxInt
			},
			timeSource,
			logger,
			metricsHandler,
		),
		outboundCircuitBreaker: outboundCircuitBreaker,
		executor:               executor,
		priorityAssigner:       priorityAssigner,
		namespaceRegistry:      namespaceRegistry,
		clusterMetadata:        clusterMetadata,
		timeSource:             timeSource,
		chasmRegistry:          chasmRegistry,
		metricsHandler:         metricsHandler,
		tracer:                 tracer,
		logger:                 logger,
	}
}

func (q SpeculativeTaskQueue) Start() {
	q.workflowTaskTimeoutQueue.Start()
	q.chasmTimerQueue.Start()
	q.chasmSideEffectQueue.Start()
}

func (q SpeculativeTaskQueue) Stop() {
	q.workflowTaskTimeoutQueue.Stop()
	q.chasmTimerQueue.Stop()
	q.chasmSideEffectQueue.Stop()
}

func (q SpeculativeTaskQueue) Category() tasks.Category {
	return tasks.CategoryMemoryTimer
}

func (q SpeculativeTaskQueue) NotifyNewTasks(ts []tasks.Task) {
	for _, task := range ts {
		switch t := task.(type) {
		case *tasks.WorkflowTaskTimeoutTask:
			q.workflowTaskTimeoutQueue.Add(newSpeculativeWorkflowTaskTimeoutExecutable(q.newExecutable(t), t))
		case *tasks.ChasmMemoryTimerTask:
			q.chasmTimerQueue.Add(newChasmMemoryTimerExecutable(q.newExecutable(t), t))
		case *tasks.ChasmTask:
			if t.Speculative != nil {
				q.TryAddChasmSpeculativeTask(t)
			}
		default:
		}
	}
}

// TryAddChasmSpeculativeTask adds the side-effect task of a speculative CHASM transition, unless the shard already
// holds the maximum number of them or the queue has stopped. It reports whether it added the task.
func (q SpeculativeTaskQueue) TryAddChasmSpeculativeTask(task *tasks.ChasmTask) bool {
	return q.chasmSideEffectQueue.TryAdd(q.newChasmSpeculativeSideEffectExecutable(task))
}

// newChasmSpeculativeSideEffectExecutable returns the executable of a speculative CHASM side-effect task. A task with
// a destination goes through the destination's outbound circuit breaker, as its durable task would.
func (q SpeculativeTaskQueue) newChasmSpeculativeSideEffectExecutable(task *tasks.ChasmTask) Executable {
	var executable Executable = newChasmSpeculativeSideEffectExecutable(q.newExecutable(task))
	if task.Destination == "" {
		return executable
	}
	taskGroup := ""
	if rt, ok := q.chasmRegistry.TaskByID(task.Info.GetTypeId()); ok {
		taskGroup = rt.TaskGroup()
	} else {
		q.logger.Warn("Unknown CHASM task type for a speculative side-effect task.", tag.TaskType(task.GetType()))
	}
	key := tasks.TaskGroupNamespaceIDAndDestination{
		TaskGroup:   taskGroup,
		NamespaceID: task.NamespaceID,
		Destination: task.Destination,
	}
	return NewCircuitBreakerExecutable(executable, q.outboundCircuitBreaker(key), q.metricsHandler.WithTags(
		metrics.DestinationTag(task.Destination),
	))
}

func (q SpeculativeTaskQueue) newExecutable(task tasks.Task) Executable {
	return NewExecutable(
		0,
		task,
		q.executor,
		nil,
		nil,
		q.priorityAssigner,
		q.timeSource,
		q.namespaceRegistry,
		q.clusterMetadata,
		q.chasmRegistry,
		GetTaskTypeTagValue,
		q.logger,
		q.metricsHandler,
		q.tracer,
	)
}

func (q SpeculativeTaskQueue) FailoverNamespace(_ string) {
}
