package tasks

import (
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
)

// GroupBySchedulerOptions are options for creating a [GroupByScheduler].
type GroupBySchedulerOptions[K comparable, T Task] struct {
	Logger log.Logger
	// A function to determine the group of a task.
	KeyFn func(T) K
	// Factory for creating a runnable from a task.
	RunnableFactory func(T) Runnable
	// When a new group is encountered, use this function to create a scheduler for that group.
	SchedulerFactory func(K) RunnableScheduler
}

var _ Scheduler[Task] = &GroupByScheduler[string, Task]{}

// GroupByScheduler groups tasks based on a provided key function and submits that task for processing on a dedicated
// scheduler for that group.
type GroupByScheduler[K comparable, T Task] struct {
	stopped atomic.Bool
	options GroupBySchedulerOptions[K, T]
	// Synchronizes access to the schedulers map.
	mu         sync.RWMutex
	schedulers map[K]RunnableScheduler
}

// NewGroupByScheduler creates a new [GroupByScheduler] from given options.
func NewGroupByScheduler[K comparable, T Task](options GroupBySchedulerOptions[K, T]) *GroupByScheduler[K, T] {
	return &GroupByScheduler[K, T]{
		options:    options,
		schedulers: make(map[K]RunnableScheduler),
	}
}

func (*GroupByScheduler[K, T]) Start() {
	// noop
}

// Stop signals running tasks to stop, aborts any pending tasks and waits up to a minute for all running tasks to
// complete.
func (s *GroupByScheduler[K, T]) Stop() {
	if !s.stopped.CompareAndSwap(false, true) {
		return
	}
	s.mu.Lock()
	for _, lim := range s.schedulers {
		lim.InitiateShutdown()
	}
	s.mu.Unlock()

	if success := common.BlockWithTimeout(s.waitShutdown, time.Minute); !success {
		s.options.Logger.Warn("GroupByScheduler timed out waiting for groups to complete shutdown")
	} else {
		s.options.Logger.Debug("GroupByScheduler shutdown complete")
	}
}

func (s *GroupByScheduler[K, T]) waitShutdown() {
	for _, lim := range s.schedulers {
		lim.WaitShutdown()
	}
}

func (s *GroupByScheduler[K, T]) Submit(task T) {
	if !s.TrySubmit(task) {
		task.Reschedule()
	}
}

// TrySubmit submits a task for processing. If called after the scheduler is shut down, the task will be accepted and
// aborted.
func (s *GroupByScheduler[K, T]) TrySubmit(task T) bool {
	if s.stopped.Load() {
		// No need to reschedule this task, just abort after we've shut down.
		task.Abort()
		return true
	}
	key := s.options.KeyFn(task)
	return s.TrySubmitRunnable(key, s.options.RunnableFactory(task))
}

// TrySubmitRunnable submits work to the same worker pool as tasks with the given key.
// It returns true if the pool accepts the work or shutdown aborts it.
// It returns false if the caller needs to handle the rejected work.
func (s *GroupByScheduler[K, T]) TrySubmitRunnable(key K, work Runnable) (handled bool) {
	sched := s.getOrCreateScheduler(key)
	if sched == nil {
		work.Abort()
		return true
	}
	return sched.TrySubmit(work)
}

// getOrCreateScheduler returns nil once shutdown starts.
func (s *GroupByScheduler[K, T]) getOrCreateScheduler(key K) RunnableScheduler {
	s.mu.RLock()
	if s.stopped.Load() {
		s.mu.RUnlock()
		return nil
	}
	sched, ok := s.schedulers[key]
	s.mu.RUnlock()
	if !ok {
		s.mu.Lock()
		if s.stopped.Load() {
			s.mu.Unlock()
			return nil
		}
		// Another submitter may have created the group.
		if sched, ok = s.schedulers[key]; !ok {
			sched = s.options.SchedulerFactory(key)
			s.schedulers[key] = sched
		}
		s.mu.Unlock()
	}
	return sched
}
