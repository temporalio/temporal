package matching

import (
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/metrics"
)

// dropReason is why a backlog task was dropped; it is recorded as the `reason` tag on
// tasks_dropped. The zero value (dropReasonUnspecified) means the task was not dropped.
type dropReason int

const (
	dropReasonUnspecified dropReason = iota
	dropReasonNotFound
	dropReasonInternalError
	dropReasonDataLoss
	dropReasonExpiredRead
	dropReasonExpiredMemory
	dropReasonStickyWorkerUnavailable
	dropReasonInvalid
	// History moved the task's workflow off a draining worker queue, rescheduling its tasks on the normal queue, so this
	// copy is obsolete.
	dropReasonSessionWorkerQueueDraining
	dropReasonFlowControlCommitFailed
)

// tag maps the drop reason to its tasks_dropped `reason` metric tag.
func (r dropReason) tag() metrics.Tag {
	switch r {
	case dropReasonNotFound:
		return metrics.ReasonTag(metrics.DroppedTaskReasonNotFound)
	case dropReasonInternalError:
		return metrics.ReasonTag(metrics.DroppedTaskReasonInternalError)
	case dropReasonDataLoss:
		return metrics.ReasonTag(metrics.DroppedTaskReasonDataLoss)
	case dropReasonExpiredRead:
		return metrics.ReasonTag(metrics.DroppedTaskReasonExpiredRead)
	case dropReasonExpiredMemory:
		return metrics.ReasonTag(metrics.DroppedTaskReasonExpiredMemory)
	case dropReasonStickyWorkerUnavailable:
		return metrics.ReasonTag(metrics.DroppedTaskReasonStickyWorkerUnavailable)
	case dropReasonInvalid:
		return metrics.ReasonTag(metrics.DroppedTaskReasonInvalid)
	case dropReasonSessionWorkerQueueDraining:
		return metrics.ReasonTag(metrics.DroppedTaskReasonSessionWorkerQueueDraining)
	case dropReasonFlowControlCommitFailed:
		return metrics.ReasonTag(metrics.DroppedTaskReasonFlowControlCommitFailed)
	default:
		return metrics.ReasonTag(metrics.DroppedTaskReasonInvalid)
	}
}

// implement error to allow dropReason to be used as an error in internalTask.finish
func (r dropReason) Error() string {
	return r.tag().Value
}

// getDroppedTaskExpiryReason returns the drop reason for a task being dropped due to
// in-memory expiry or validation failure.
func getDroppedTaskExpiryReason(task *internalTask) dropReason {
	if IsTaskExpired(task.event.AllocatedTaskInfo) {
		return dropReasonExpiredMemory
	}
	return dropReasonInvalid
}

// recordDroppedTask records the tasks_dropped counter on the given physical-queue
// handler. It is a no-op when reason is dropReasonUnspecified (a non-drop completion).
func recordDroppedTask(handler metrics.Handler, config *taskQueueConfig, reason dropReason, pri *commonpb.Priority) {
	if reason == dropReasonUnspecified {
		return
	}
	metrics.DroppedTasksCounter.With(handler).Record(1, reason.tag(),
		metrics.FairnessKeyTag(pri.GetFairnessKey(), config.BreakdownMetricsByFairnessKey()))
}
