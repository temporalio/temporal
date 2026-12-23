package queues

import (
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	ctasks "go.temporal.io/server/common/tasks"
)

const (
	workerBusyRescheduleDelay = 1 * time.Second
)

type (
	memoryScheduledQueue struct {
		scheduler ctasks.Scheduler[ctasks.Task]
		// maxTasks limits the tasks TryAdd accepts. Nil means no limit.
		maxTasks func() int

		// mu guards taskQueue and stopped. Adding a task only takes mu, so callers that hold an execution lock
		// never wait for the queue's loop.
		mu        sync.Mutex
		taskQueue collection.Queue[Executable]
		stopped   bool

		// notifyCh wakes the loop when a task becomes the earliest one.
		notifyCh      chan struct{}
		nextTaskTimer *time.Timer

		timeSource     clock.TimeSource
		logger         log.Logger
		metricsHandler metrics.Handler

		status     int32
		shutdownCh chan struct{}
		shutdownWG sync.WaitGroup
	}
)

func newMemoryScheduledQueue(
	scheduler ctasks.Scheduler[ctasks.Task],
	maxTasks func() int,
	timeSource clock.TimeSource,
	logger log.Logger,
	metricsHandler metrics.Handler,
) *memoryScheduledQueue {
	nextTaskTimer := time.NewTimer(time.Hour)
	nextTaskTimer.Stop()

	return &memoryScheduledQueue{
		scheduler: scheduler,
		maxTasks:  maxTasks,

		taskQueue: collection.NewPriorityQueue[Executable](executableVisibilityTimeCompareLess),

		notifyCh:      make(chan struct{}, 1),
		nextTaskTimer: nextTaskTimer,

		timeSource:     timeSource,
		logger:         logger,
		metricsHandler: metricsHandler,

		status:     common.DaemonStatusInitialized,
		shutdownCh: make(chan struct{}),
	}
}

func executableVisibilityTimeCompareLess(
	this Executable,
	that Executable,
) bool {
	return this.GetVisibilityTime().Before(that.GetVisibilityTime())
}

func (q *memoryScheduledQueue) Start() {
	if !atomic.CompareAndSwapInt32(&q.status, common.DaemonStatusInitialized, common.DaemonStatusStarted) {
		return
	}

	q.logger.Info("", tag.LifeCycleStarting)
	defer q.logger.Info("", tag.LifeCycleStarted)

	q.shutdownWG.Add(1)
	go q.processQueueLoop()
}

func (q *memoryScheduledQueue) Stop() {
	if !atomic.CompareAndSwapInt32(&q.status, common.DaemonStatusStarted, common.DaemonStatusStopped) {
		return
	}

	q.logger.Info("", tag.LifeCycleStopping)
	defer q.logger.Info("", tag.LifeCycleStopped)

	q.mu.Lock()
	q.stopped = true
	q.mu.Unlock()

	close(q.shutdownCh)

	if success := common.AwaitWaitGroup(&q.shutdownWG, time.Minute); !success {
		q.logger.Warn("", tag.LifeCycleStopTimedout)
	}
}

// Add adds the task without a limit. Once the queue has stopped, it drops the task.
func (q *memoryScheduledQueue) Add(task Executable) {
	q.add(task, false)
}

// TryAdd adds the task unless the queue holds maxTasks tasks or has stopped. It reports whether it added the task.
func (q *memoryScheduledQueue) TryAdd(task Executable) bool {
	return q.add(task, true)
}

func (q *memoryScheduledQueue) add(task Executable, limited bool) bool {
	q.mu.Lock()
	if q.stopped || (limited && q.maxTasks != nil && q.taskQueue.Len() >= q.maxTasks()) {
		q.mu.Unlock()
		return false
	}
	earliest := q.taskQueue.IsEmpty() || task.GetVisibilityTime().Before(q.taskQueue.Peek().GetVisibilityTime())
	q.taskQueue.Add(task)
	q.mu.Unlock()

	metrics.NewTimerNotifyCounter.With(q.metricsHandler).Record(1)
	if earliest {
		select {
		case q.notifyCh <- struct{}{}:
		default:
		}
	}
	return true
}

func (q *memoryScheduledQueue) processQueueLoop() {
	defer q.shutdownWG.Done()

	dueBy := q.timeSource.Now()
	for {
		q.nextTaskTimer.Stop()
		next := q.submitDueTasks(dueBy)
		if !next.IsZero() {
			q.nextTaskTimer.Reset(next.Sub(q.timeSource.Now()))
		}

		select {
		case <-q.shutdownCh:
			return
		case <-q.notifyCh:
			dueBy = q.timeSource.Now()
		case <-q.nextTaskTimer.C:
			// The timer was set for the next task, so that task is due even if the time source is behind the timer.
			dueBy = q.timeSource.Now()
			if next.After(dueBy) {
				dueBy = next
			}
		}
	}
}

// submitDueTasks submits the tasks due by dueBy to the scheduler and returns when the next task is due, or the zero
// time when there is none. A task the scheduler can't take because all workers are busy goes back to the queue.
func (q *memoryScheduledQueue) submitDueTasks(dueBy time.Time) time.Time {
	now := q.timeSource.Now()
	var due []Executable
	q.mu.Lock()
	for !q.taskQueue.IsEmpty() && !q.taskQueue.Peek().GetVisibilityTime().After(dueBy) {
		// Skip tasks which are already canceled. Majority of the tasks in the queue should be cancelled already.
		if task := q.taskQueue.Remove(); task.State() != ctasks.TaskStateCancelled {
			due = append(due, task)
		}
	}
	q.mu.Unlock()

	var busy []Executable
	for _, task := range due {
		// For scheduler metrics to work properly.
		task.SetScheduledTime(now)
		if !q.scheduler.TrySubmit(task) {
			task.SetVisibilityTime(dueBy.Add(workerBusyRescheduleDelay))
			busy = append(busy, task)
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	for _, task := range busy {
		q.taskQueue.Add(task)
	}
	for !q.taskQueue.IsEmpty() && q.taskQueue.Peek().State() == ctasks.TaskStateCancelled {
		q.taskQueue.Remove()
	}
	if q.taskQueue.IsEmpty() {
		return time.Time{}
	}
	return q.taskQueue.Peek().GetVisibilityTime()
}
