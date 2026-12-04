package queues

import (
	"container/heap"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
)

type workflowTaskTimeoutDeferral struct {
	ctasks.TaskDeferredError
	rescheduler    *reschedulerImpl
	task           *tasks.WorkflowTaskTimeoutTask
	startedEventID int64
	executable     Executable
	index          int
	retired        bool
}

func (d *workflowTaskTimeoutDeferral) Unwrap() error { return &d.TaskDeferredError }

type workflowTaskTimeoutHeap []*workflowTaskTimeoutDeferral

func (h workflowTaskTimeoutHeap) Len() int           { return len(h) }
func (h workflowTaskTimeoutHeap) Less(i, j int) bool { return h[i].RetryAt.Before(h[j].RetryAt) }
func (h workflowTaskTimeoutHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *workflowTaskTimeoutHeap) Push(value any) {
	d := value.(*workflowTaskTimeoutDeferral) //nolint:revive // Heap items have one type.
	d.index = len(*h)
	*h = append(*h, d)
}
func (h *workflowTaskTimeoutHeap) Pop() any {
	last := len(*h) - 1
	d := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	d.index = -1
	return d
}

// DeferWorkflowTaskTimeout registers a check before the executor releases the workflow lock.
// The scheduler can park it only after the executor returns, by which time a commit may have retired it.
func (r *reschedulerImpl) DeferWorkflowTaskTimeout(
	task *tasks.WorkflowTaskTimeoutTask,
	startedEventID int64,
	retryAt time.Time,
) error {
	d := &workflowTaskTimeoutDeferral{
		TaskDeferredError: ctasks.TaskDeferredError{RetryAt: retryAt},
		rescheduler:       r,
		task:              task,
		startedEventID:    startedEventID,
		index:             -1,
	}
	r.Lock()
	defer r.Unlock()
	if !r.isStopped() {
		if r.workflowTaskTimeouts[task.WorkflowKey] == nil {
			r.workflowTaskTimeouts[task.WorkflowKey] = make(map[*workflowTaskTimeoutDeferral]struct{})
		}
		r.workflowTaskTimeouts[task.WorkflowKey][d] = struct{}{}
		r.hasDeferredWorkflowTasks.Store(true)
	}
	return d
}

func (d *workflowTaskTimeoutDeferral) park(executable Executable) {
	r := d.rescheduler
	r.Lock()
	defer r.Unlock()
	if d.retired {
		executable.Ack()
		return
	}
	if r.isStopped() || executable.State() != ctasks.TaskStatePending {
		r.removeWorkflowTaskTimeout(d)
		return
	}
	d.executable = executable
	r.numExecutables++
	heap.Push(&r.workflowTaskTimeoutHeap, d)
	r.timerGate.Update(d.RetryAt)
}

func (r *reschedulerImpl) wakeDueWorkflowTaskTimeouts(now time.Time) {
	for len(r.workflowTaskTimeoutHeap) > 0 {
		d := r.workflowTaskTimeoutHeap[0]
		if now.Before(d.RetryAt) {
			r.timerGate.Update(d.RetryAt)
			return
		}
		r.wakeWorkflowTaskTimeout(d, now)
	}
}

func (r *reschedulerImpl) wakeWorkflowTaskTimeout(d *workflowTaskTimeoutDeferral, now time.Time) {
	executable := d.executable
	if executable == nil {
		return
	}
	r.removeWorkflowTaskTimeout(d)
	if executable.State() == ctasks.TaskStatePending && !r.isStopped() {
		r.addLocked(executable, now, ThrottleKey{})
	}
}

func (r *reschedulerImpl) removeWorkflowTaskTimeout(d *workflowTaskTimeoutDeferral) {
	if d.index >= 0 {
		heap.Remove(&r.workflowTaskTimeoutHeap, d.index)
	}
	if d.executable != nil {
		d.executable = nil
		r.numExecutables--
	}
	waiting := r.workflowTaskTimeouts[d.task.WorkflowKey]
	delete(waiting, d)
	if len(waiting) == 0 {
		delete(r.workflowTaskTimeouts, d.task.WorkflowKey)
		if len(r.workflowTaskTimeouts) == 0 {
			r.hasDeferredWorkflowTasks.Store(false)
		}
	}
}

func (r *reschedulerImpl) retireWorkflowTaskTimeouts(
	info *persistencespb.WorkflowExecutionInfo,
	state *persistencespb.WorkflowExecutionState,
) {
	// Avoid taking the rescheduler lock on workflow writes when no timeouts are deferred.
	if !r.hasDeferredWorkflowTasks.Load() {
		return
	}
	key := definition.NewWorkflowKey(info.GetNamespaceId(), info.GetWorkflowId(), state.GetRunId())
	r.Lock()
	defer r.Unlock()
	for d := range r.workflowTaskTimeouts[key] {
		task := d.task
		if state.GetState() == enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING &&
			info.GetWorkflowTaskStartedEventId() != common.EmptyEventID &&
			info.GetWorkflowTaskStartedEventId() == d.startedEventID &&
			info.GetWorkflowTaskScheduledEventId() == task.EventID &&
			info.GetWorkflowTaskAttempt() == task.ScheduleAttempt &&
			info.GetWorkflowTaskStamp() == task.Stamp &&
			info.GetWorkflowTaskVersion() == task.Version &&
			info.GetWorkflowTaskLeaseWorkerInstanceKey() == task.LeaseWorkerInstanceKey {
			continue
		}
		d.retired = true
		if d.executable != nil {
			d.executable.Ack()
		}
		r.removeWorkflowTaskTimeout(d)
	}
}
