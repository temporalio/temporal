package tasks

import (
	"strings"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
)

func Tags(
	task Task,
) []tag.Tag {
	// TODO: convert this to a method GetEventID on task interface
	// or remove this tag as the value is visible in the Task tag value.
	taskEventID := common.EmptyEventID
	taskEidOk := false
	taskCategory := task.GetCategory()
	switch taskCategory.ID() {
	case CategoryIDTransfer:
		taskEventID, taskEidOk = GetTransferTaskEventID(task)
	case CategoryIDTimer, CategoryIDMemoryTimer:
		taskEventID, taskEidOk = GetTimerTaskEventID(task)
	default:
		// no-op, other task categories don't have task eventID
	}

	if !taskEidOk {
		taskEventID = common.EmptyEventID
	}

	tags := []tag.Tag{
		tag.WorkflowNamespaceID(task.GetNamespaceID()),
		tag.WorkflowID(task.GetWorkflowID()),
		tag.WorkflowRunID(task.GetRunID()),
		tag.TaskKey(task.GetKey()),
		tag.TaskType(task.GetType()),
		tag.Task(task),
		tag.WorkflowEventID(taskEventID),
	}
	if stage, ok := nexusStageTag(task); ok {
		tags = append(tags, stage)
	}
	return tags
}

// nexusStageTag returns the Nexus lifecycle stage of an outbound task. It keys on the outbound task
// group, which names all of a library's outbound tasks at once and matches how the outbound queue and
// circuit breaker group them.
func nexusStageTag(task Task) (tag.Tag, bool) {
	if task.GetCategory().ID() != CategoryIDOutbound {
		return nil, false
	}
	grouped, ok := task.(HasOutboundTaskGroup)
	if !ok {
		return nil, false
	}
	// The group names are defined by the HSM and CHASM Nexus and callback libraries, which this package
	// cannot import.
	switch group := grouped.OutboundTaskGroup(); {
	case group == "nexus", // CHASM
		strings.HasPrefix(group, "nexusoperations."): // HSM
		return tag.NexusStageCallerOutbound, true
	// Every callback kind today delivers a Nexus operation completion (see common/callbacks.Kind);
	// revisit if a non-Nexus kind is added.
	case group == "callback.invoke", // CHASM
		strings.HasPrefix(group, "callbacks."): // HSM
		return tag.NexusStageHandlerOutbound, true
	default:
		return nil, false
	}
}

// TODO: deprecate this method, use logger from executable.Logger() instead
func InitializeLogger(
	task Task,
	logger log.Logger,
) log.Logger {
	return log.With(
		logger,
		Tags(task)...,
	)
}

// GetChasmTaskEventID is a dummy getter for CHASM tasks, as Components don't have events.
func getChasmTaskEventID() (int64, bool) {
	return 0, false
}

func GetTransferTaskEventID(
	transferTask Task,
) (int64, bool) {
	eventID := int64(0)
	switch task := transferTask.(type) {
	case *ActivityTask:
		eventID = task.ScheduledEventID
	case *WorkflowTask:
		eventID = task.ScheduledEventID
	case *CloseExecutionTask:
		eventID = common.FirstEventID
	case *DeleteExecutionTask:
		return getChasmTaskEventID()
	case *CancelExecutionTask:
		eventID = task.InitiatedEventID
	case *SignalExecutionTask:
		eventID = task.InitiatedEventID
	case *StartChildExecutionTask:
		eventID = task.InitiatedEventID
	case *ResetWorkflowTask:
		eventID = common.FirstEventID
	case *ReleaseLimiterTask:
		// release task doesn't depend on any event
		return getChasmTaskEventID()
	case *ChasmTask:
		return getChasmTaskEventID()
	case *FakeTask:
		// no-op
	default:
		panic(serviceerror.NewInternal("unknown transfer task"))
	}
	return eventID, true
}

func GetTimerTaskEventID(
	timerTask Task,
) (int64, bool) {
	eventID := int64(0)

	switch task := timerTask.(type) {
	case *UserTimerTask:
		eventID = task.EventID
	case *ActivityTimeoutTask:
		eventID = task.EventID
	case *WorkflowTaskTimeoutTask:
		eventID = task.EventID
	case *WorkflowBackoffTimerTask:
		eventID = common.FirstEventID
	case *ActivityRetryTimerTask:
		eventID = task.EventID
	case *WorkflowRunTimeoutTask:
		eventID = common.FirstEventID
	case *WorkflowExecutionTimeoutTask:
		eventID = common.FirstEventID
	case *DeleteHistoryEventTask:
		// Retention task will be used by chasm framework as well,
		// and it doesn't depend on any particular state (thus eventID) of the run.
		return getChasmTaskEventID()
	case *StateMachineTimerTask:
		eventID = common.FirstEventID
	case *TimeSkippingFastForwardTimerTask:
		// time skipping timer tasks supports both for workflow and chasm executions,
		// and it doesn't depend on eventID, so it uses the dummy chasm task eventID here.
		return getChasmTaskEventID()
	case *DeferredChildCompletionTimerTask:
		eventID = task.InitiatedEventID
	case *ChasmTaskPure:
		return getChasmTaskEventID()
	case *ChasmTask:
		return getChasmTaskEventID()
	case *ChasmMemoryTimerTask:
		return getChasmTaskEventID()
	case *FakeTask:
		// no-op
	default:
		panic(serviceerror.NewInternal("unknown timer task"))
	}
	return eventID, true
}
