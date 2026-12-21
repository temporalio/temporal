//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination physical_task_queue_manager_mock.go

package matching

import (
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
)

type (
	physicalTaskQueueManager interface {
		Start()
		Stop(unloadCause)
		WaitUntilInitialized(context.Context) error
		// StartScaleManager is called by a backlog manager of the root partition's default
		// queue after it's loaded metadata: by the active one if there's no draining one,
		// otherwise by the draining one (with fromDraining=true), which merges the scale state
		// from its own table into the active one's scale state first.
		StartScaleManager(scaleState *persistencespb.PartitionScaleState, fromDraining bool)
		// UpdateScaleState is called from the scale manager to update the scale state in the db.
		UpdateScaleState(*persistencespb.PartitionScaleState, bool) error
		SetupDraining()
		// FinishedDraining is called by a draining backlog manager when it has fully drained.
		FinishedDraining()
		// ReprocessRedirectedTasksAfterStop sends tasks in the matcher that came from other
		// physical queues back to be reprocessed. Note this is called after Stop.
		ReprocessRedirectedTasksAfterStop()
		// PollTask blocks waiting for a task Returns error when context deadline is exceeded
		// maxDispatchPerSecond is the max rate at which tasks are allowed to be dispatched
		// from this task queue to pollers
		PollTask(ctx context.Context, pollMetadata *pollMetadata) (*internalTask, error)
		// MarkAlive updates the liveness timer to keep this physicalTaskQueueManager alive.
		MarkAlive()
		// TrySyncMatch tries to match task to a local or remote poller. Returns a syncMatchOutcome
		// indicating success or the reason the match failed, and a boolean indicating whether the
		// task was forwarded to another partition (regardless of whether it matched there).
		TrySyncMatch(ctx context.Context, task *internalTask) (syncMatchOutcome, bool, error)
		// SpoolTask spools a task to persistence to be matched asynchronously when a poller is available.
		SpoolTask(taskInfo *persistencespb.TaskInfo) error
		AddSpooledTask(task *internalTask) error
		AddSpooledTaskToMatcher(task *internalTask) error
		UserDataChanged()
		RefreshLimiters()
		// DispatchQueryTask will dispatch query to local or remote poller. If forwarded then result or error is returned,
		// if dispatched to local poller then nil and nil is returned.
		DispatchQueryTask(ctx context.Context, task *internalTask) (*matchingservice.QueryWorkflowResponse, error)
		// DispatchNexusTask dispatches a nexus task to a local or remote poller. If forwarded then result or
		// error is returned, if dispatched to local poller then nil and nil is returned.
		DispatchNexusTask(ctx context.Context, task *internalTask) (*matchingservice.DispatchNexusTaskResponse, error)
		UpdatePollerInfo(pollerIdentity, *pollMetadata)
		RemovePoller(pollerIdentity)
		GetAllPollerInfo() []*taskqueuepb.PollerInfo
		HasPollerAfter(accessTime time.Time) bool
		// LegacyDescribeTaskQueue returns pollers info and legacy TaskQueueStatus for this physical queue
		LegacyDescribeTaskQueue(includeTaskQueueStatus bool) *matchingservice.DescribeTaskQueueResponse
		GetStatsByPriority(includeRates bool) map[int32]*taskqueuepb.TaskQueueStats
		// NonNegligibleBacklogPriority returns the highest-priority non-negligible backlog
		// across active and draining queues, or 0 as a sentinel when neither has one.
		NonNegligibleBacklogPriority() priorityKey
		GetInternalTaskQueueStatus() []*taskqueuespb.InternalTaskQueueStatus
		UnloadFromPartitionManager(unloadCause)
		// DrainSessionWorkerQueueAsync drains this dead multi-session worker's queue in the background; onDone reports
		// how the drain ended.
		DrainSessionWorkerQueueAsync(onDone func(sessionWorkerQueueDrainResult))
		// SessionWorkerQueueDraining reports whether this queue is persisted as being drained.
		SessionWorkerQueueDraining() bool
		// SetSessionWorkerQueueDraining persists whether this dead multi-session worker's queue is being drained, so a
		// drain cut short by an unload resumes on the next load.
		SetSessionWorkerQueueDraining(draining bool) error
		// UnbindSession asks History to unbind the task's workflow from this queue's multi-session worker.
		UnbindSession(ctx context.Context, task *persistencespb.AllocatedTaskInfo) error
		// ExclusiveWorkerWorkflowID returns the workflow this queue's single-session worker is assigned to, or "" if none.
		ExclusiveWorkerWorkflowID() string
		// AssignExclusiveWorker records the workflow this queue's single-session worker is assigned to.
		AssignExclusiveWorker(workflowID string) error
		QueueKey() *PhysicalTaskQueueKey
		// MakePollerScalingDecision makes a decision on whether to scale pollers up or down based on the current state
		// of the task queue and the task about to be returned.
		MakePollerScalingDecision(ctx context.Context, pollStartTime time.Time, task *internalTask) *taskqueuepb.PollerScalingDecision
		// GetFairnessWeightOverrides returns current fairness weight overrides for this queue.
		GetFairnessWeightOverrides() fairnessWeightOverrides
		UpdateRemotePriorityBacklogs(remotePriorityBacklogSet)
		// RecordTaskAdd records a task added to this physical queue using the queue's tagged
		// metrics handler, so all per-physical-queue labels are included. Only call it on the
		// partition that received the task, for tasks that were successfully added.
		RecordTaskAdd(result string, forwarded bool, behavior enumspb.VersioningBehavior)
	}
)
