package matching

import (
	"context"
	"sync/atomic"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/matching/fc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// genericTaskInfo contains the info for an activity or workflow task
	genericTaskInfo struct {
		*persistencespb.AllocatedTaskInfo
		completionFunc func(*internalTask, taskResponse)
	}
	// queryTaskInfo contains the info for a query task
	queryTaskInfo struct {
		taskID     string
		createTime *timestamppb.Timestamp
		request    *matchingservice.QueryWorkflowRequest
	}
	// nexusTaskInfo contains the info for a nexus task
	nexusTaskInfo struct {
		taskID            string
		createTime        *timestamppb.Timestamp
		deadline          time.Time
		operationDeadline time.Time
		request           *matchingservice.DispatchNexusTaskRequest
	}
	// startedTaskInfo contains info for any task received from
	// another matching host. This type of task is already marked as started
	startedTaskInfo struct {
		workflowTaskInfo *matchingservice.PollWorkflowTaskQueueResponse
		activityTaskInfo *matchingservice.PollActivityTaskQueueResponse
		nexusTaskInfo    *matchingservice.PollNexusTaskQueueResponse
	}
	// internalTask represents an activity, workflow, query or started (received from another host).
	// this struct is more like a union and only one of [ query, event, forwarded ] is
	// non-nil for any given task
	// TODO(pri): after deprecating classic matcher, we can consolidate backlogCountHint
	// and removeFromMatcher into a single *physicalTaskQueueManager field.
	internalTask struct {
		event     *genericTaskInfo // non-nil for activity or workflow task that's locally generated
		query     *queryTaskInfo   // non-nil for a query task that's locally sync matched
		nexus     *nexusTaskInfo   // non-nil for a nexus task that's locally sync matched
		started   *startedTaskInfo // non-nil for a task received from a parent partition which is already started
		namespace namespace.Name
		source    enumsspb.TaskSource
		// queueType is the type of the task queue this task is dispatched from, set with the
		// limiters. Used to say which kind of task holds a concurrency slot.
		queueType        enumspb.TaskQueueType
		responseC        chan taskResponse // non-nil only where there is a caller waiting for response (sync match)
		backlogCountHint func() int64
		// forwardInfo contains information about forward source partition and versioning decisions made by it
		// a parent partition receiving forwarded tasks makes no versioning decisions and only follows what the source
		// partition instructed.
		forwardInfo *taskqueuespb.TaskForwardInfo
		// redirectInfo is only set when redirect rule is applied on the task. for forwarded tasks,
		// this is populated based on forwardInfo (V2 versioning).
		redirectInfo *taskqueuespb.BuildIdRedirectInfo
		// redirectedFromBacklog is true if this task was redirectedFromBacklog from the backlog it was read from
		// (V2 and V3 versioning).
		redirectedFromBacklog bool
		// queued is true while this task is in matcherData.tasks. It's a matcher field (see below)
		// but lives here so it packs into the padding next to redirectedFromBacklog.
		queued bool
		// fcBlockedBy is the enumsspb.LimiterType that first blocked this task in flow control,
		// or zero if the task isn't blocked. fcBlockedByKeyed is true if that limiter was a keyed
		// limiter (e.g. per fairness key) rather than a whole-queue one, and fcBlockedAtMs is
		// when, as truncated unix milliseconds.
		// Only the difference between two such times is meaningful. They're set under
		// matcherData lock, read when the task is dispatched (after it's left the matcher), and
		// kept if the dispatch fails and the task goes back to the matcher. They're sized to also
		// pack into this padding.
		fcBlockedBy      uint8
		fcBlockedByKeyed bool
		fcBlockedAtMs    uint32
		// pollerScalingDecision is assigned when the queue has advice to give to the poller about whether
		// it should adjust its poller count
		pollerScalingDecision *taskqueuepb.PollerScalingDecision
		removeFromMatcher     atomic.Pointer[func()]
		// taskDispatchRevisionNumber represents the revision number used by the task and is
		// max(taskDirectiveRevisionNumber, routingConfigRevisionNumber) for the task.
		taskDispatchRevisionNumber    int64
		targetWorkerDeploymentVersion *deploymentspb.WorkerDeploymentVersion
		// pollSuccessMatcher is the matcher that handed this task to a poller. finish has it
		// record poll_success if the dispatch succeeded.
		pollSuccessMatcher *priTaskMatcher

		// Flow control fields:
		// After construction, limiters should only be accessed under matcherData lock.
		limiters []fc.Limiter
		fcTx     *fc.Tx

		// The following fields are for use by priMatcher/matcherData:
		waitableMatchResult
		forwardCtx context.Context // non-nil for sync match task only
		// effectivePriority is initialized from an explicit task priority if present, or the
		// default for the task queue. It can also be the special pollForwarderPriority (higher
		// than normal priorities) to indicate the poll forwarder. In some other cases (e.g.
		// migration) it may be adjusted from the explicit task priority.
		// The scale of effectivePriority is 10× the normal scale to allow inserting forwards
		// in between priority levels.
		effectivePriority priorityKey
		pollForwarderType pollForwarderType
	}

	// taskResponse is used to report the result of either a match with a local poller,
	// or forwarding a task, query, or nexus task.
	taskResponse struct {
		// If forwarded is true, then forwardRes and forwardErr have the result of forwarding.
		// If it's false, then startErr has the result of RecordTaskStarted.
		forwarded  bool
		forwardRes any // note this may be a non-nil "any" containing a nil pointer
		forwardErr error
		startErr   error
		// dropReason, when set, marks a dropped backlog task;
		// reader.completeTask records it in tasks_dropped.
		dropReason dropReason
	}
)

var (
	// sentinel values for task.removeFromMatcher
	removeFuncNotAddedYet = func() {}
	removeFuncEvicted     = func() {}
)

func (res taskResponse) err() error {
	if res.forwarded {
		return res.forwardErr
	}
	return res.startErr
}

func newInternalTaskForSyncMatch(
	info *persistencespb.TaskInfo,
	forwardInfo *taskqueuespb.TaskForwardInfo,
	taskDispatchRevisionNumber int64,
	targetVersion *deploymentspb.WorkerDeploymentVersion,
) *internalTask {
	var redirectInfo *taskqueuespb.BuildIdRedirectInfo
	// if this task is not forwarded, source can only be history
	source := enumsspb.TASK_SOURCE_HISTORY
	if forwardInfo != nil {
		// if task is forwarded, it may be history or backlog. setting based on forward info
		source = forwardInfo.TaskSource
		redirectInfo = forwardInfo.GetRedirectInfo()
	}
	return &internalTask{
		event: &genericTaskInfo{
			AllocatedTaskInfo: &persistencespb.AllocatedTaskInfo{
				Data:   info,
				TaskId: syncMatchTaskId,
			},
		},
		forwardInfo:  forwardInfo,
		source:       source,
		redirectInfo: redirectInfo,
		responseC:    make(chan taskResponse, 1),

		taskDispatchRevisionNumber:    taskDispatchRevisionNumber,
		targetWorkerDeploymentVersion: targetVersion,

		effectivePriority: effectivePriorityFactor * priorityKey(info.GetPriority().GetPriorityKey()),
	}
}

func newInternalTaskFromBacklog(
	info *persistencespb.AllocatedTaskInfo,
	completionFunc func(*internalTask, taskResponse),
) *internalTask {
	return &internalTask{
		event: &genericTaskInfo{
			AllocatedTaskInfo: info,
			completionFunc:    completionFunc,
		},
		source:            enumsspb.TASK_SOURCE_DB_BACKLOG,
		effectivePriority: effectivePriorityFactor * priorityKey(info.GetData().GetPriority().GetPriorityKey()),
	}
}

func newInternalQueryTask(
	taskID string,
	request *matchingservice.QueryWorkflowRequest,
) *internalTask {
	return &internalTask{
		query: &queryTaskInfo{
			taskID:     taskID,
			createTime: getCreateTime(request.GetForwardInfo()),
			request:    request,
		},
		forwardInfo:       request.GetForwardInfo(),
		responseC:         make(chan taskResponse, 1),
		source:            enumsspb.TASK_SOURCE_HISTORY,
		effectivePriority: effectivePriorityFactor * priorityKey(request.GetPriority().GetPriorityKey()),
	}
}

func getCreateTime(f *taskqueuespb.TaskForwardInfo) *timestamppb.Timestamp {
	if t := f.GetCreateTime(); t != nil {
		return t
	}
	return timestamppb.Now()
}

func newInternalNexusTask(
	taskID string,
	deadline time.Time,
	operationDeadline time.Time,
	request *matchingservice.DispatchNexusTaskRequest,
) *internalTask {
	return &internalTask{
		nexus: &nexusTaskInfo{
			taskID:            taskID,
			createTime:        getCreateTime(request.GetForwardInfo()),
			deadline:          deadline,
			operationDeadline: operationDeadline,
			request:           request,
		},
		forwardInfo: request.GetForwardInfo(),
		responseC:   make(chan taskResponse, 1),
		source:      enumsspb.TASK_SOURCE_HISTORY,
	}
}

func newInternalStartedTask(info *startedTaskInfo) *internalTask {
	return &internalTask{started: info}
}

func newPollForwarderTask(p priorityKey, t pollForwarderType) *internalTask {
	return &internalTask{effectivePriority: p, pollForwarderType: t}
}

func (task *internalTask) isPollForwarder() bool {
	return task.pollForwarderType != notPollForwarder
}

// isQuery returns true if the underlying task is a query task
func (task *internalTask) isQuery() bool {
	return task.query != nil
}

// isNexus returns true if the underlying task is a nexus task
func (task *internalTask) isNexus() bool {
	return task.nexus != nil
}

// isStarted is true when this task is already marked as started
func (task *internalTask) isStarted() bool {
	return task.started != nil
}

// isForwarded returns true if the underlying task is forwarded by a remote matching host
// forwarded tasks are already marked as started in history
func (task *internalTask) isForwarded() bool {
	return task.forwardInfo != nil
}

func (task *internalTask) isSyncMatchTask() bool {
	return task.responseC != nil
}

func (task *internalTask) getCreateTime() *timestamppb.Timestamp {
	if task.forwardInfo.GetCreateTime() != nil {
		return task.forwardInfo.GetCreateTime()
	} else if task.event != nil {
		return task.event.Data.GetCreateTime()
	} else if task.query != nil {
		return task.query.createTime
	} else if task.nexus != nil {
		return task.nexus.createTime
	}

	return timestamppb.Now()
}

func (task *internalTask) workflowExecution() *commonpb.WorkflowExecution {
	switch {
	case task.event != nil:
		return &commonpb.WorkflowExecution{WorkflowId: task.event.Data.GetWorkflowId(), RunId: task.event.Data.GetRunId()}
	case task.query != nil:
		return task.query.request.GetQueryRequest().GetExecution()
	case task.started != nil && task.started.workflowTaskInfo != nil:
		return task.started.workflowTaskInfo.WorkflowExecution
	case task.started != nil && task.started.activityTaskInfo != nil:
		return task.started.activityTaskInfo.WorkflowExecution
	}
	return &commonpb.WorkflowExecution{}
}

// Limiters implements fc.fcTask interface.
func (task *internalTask) Limiters() []fc.Limiter {
	return task.limiters
}

// PriorityAndAge implements fc.fcTask interface.
func (task *internalTask) PriorityAndAge() (int32, time.Time) {
	pri := int32(task.effectivePriority / effectivePriorityFactor)
	createTime := task.getCreateTime().AsTime()
	return pri, createTime
}

// SlotOwner implements fc.fcTask interface. A task with a CHASM component ref (e.g. a standalone
// activity) is owned by that component. Otherwise an activity or workflow task is owned by its
// workflow's scheduled event. Other tasks return nil: nobody could interpret their IDs.
func (task *internalTask) SlotOwner() *taskqueuespb.SlotOwner {
	if task.event == nil {
		return nil
	}
	data := task.event.Data
	if refBytes := data.GetComponentRef(); len(refBytes) > 0 {
		// The namespace is the limiter's, so don't store it in every slot.
		stripped, err := concurrency.StripComponentRefNamespace(refBytes)
		if err != nil {
			return nil
		}
		return &taskqueuespb.SlotOwner{Owner: &taskqueuespb.SlotOwner_ComponentRef{ComponentRef: stripped}}
	}
	switch task.queueType {
	case enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_WORKFLOW:
		return &taskqueuespb.SlotOwner{Owner: &taskqueuespb.SlotOwner_WorkflowEvent{
			WorkflowEvent: &taskqueuespb.SlotOwner_WorkflowEventOwner{
				WorkflowId:       data.GetWorkflowId(),
				RunId:            data.GetRunId(),
				ScheduledEventId: data.GetScheduledEventId(),
			},
		}}
	default:
		return nil
	}
}

func (task *internalTask) updateLimitersFromConfig(manager *fcManager) (err error) {
	task.limiters, err = manager.UpdateLimitersFromConfig(task.limiters, task)
	return
}

// pollWorkflowTaskQueueResponse returns the poll response for a workflow task that is
// already marked as started. This method should only be called when isStarted() is true
func (task *internalTask) pollWorkflowTaskQueueResponse() *matchingservice.PollWorkflowTaskQueueResponse {
	if task.isStarted() {
		return task.started.workflowTaskInfo
	}
	return nil
}

// pollActivityTaskQueueResponse returns the poll response for an activity task that is
// already marked as started. This method should only be called when isStarted() is true
func (task *internalTask) pollActivityTaskQueueResponse() *matchingservice.PollActivityTaskQueueResponse {
	if task.isStarted() {
		return task.started.activityTaskInfo
	}
	return nil
}

// pollNexusTaskQueueResponse returns the poll response for a nexus task that is ready for dispatching. This method
// should only be called when isStarted() is true
func (task *internalTask) pollNexusTaskQueueResponse() *matchingservice.PollNexusTaskQueueResponse {
	if task.isStarted() {
		if task.started.nexusTaskInfo.Response != nil {
			task.started.nexusTaskInfo.Response.PollerScalingDecision = task.pollerScalingDecision
		}
		return task.started.nexusTaskInfo
	}
	return nil
}

// getResponse waits for a response on the task's response channel.
func (task *internalTask) getResponse() (taskResponse, bool) {
	if task.responseC == nil {
		return taskResponse{}, false
	}
	return <-task.responseC, true
}

func (task *internalTask) getPriority() *commonpb.Priority {
	if task.event != nil {
		return task.event.AllocatedTaskInfo.GetData().GetPriority()
	} else if task.query != nil {
		return task.query.request.GetPriority()
	}
	// nexus tasks don't have priorities for now
	return nil
}

func (task *internalTask) fairLevel() fairLevel {
	return fairLevelFromAllocatedTask(task.event.AllocatedTaskInfo)
}

// resetMatcherState must be called before adding or re-adding a backlog task to priMatcher.
func (task *internalTask) resetMatcherState() {
	task.removeFromMatcher.Store(&removeFuncNotAddedYet)
}

// setRemoveFunc sets the function to remove the task from the matcher.
// It returns true if the task is still valid and the function was set,
// false if the task was evicted already and should not be added.
func (task *internalTask) setRemoveFunc(remove func()) bool {
	return task.removeFromMatcher.CompareAndSwap(&removeFuncNotAddedYet, &remove)
}

// setEvicted marks the task as evicted. If it was added to a matcher it will be removed.
func (task *internalTask) setEvicted() {
	remove := task.removeFromMatcher.Swap(&removeFuncEvicted)
	(*remove)()
}

// finish marks a task as finished. Must be called after a poller picks up a task
// and marks it as started. If the task is unable to marked as started, then this
// method should be called with a non-nil error argument.
//
// When a backlog task is being dropped rather than dispatched, use one of the values of
// dropReason as err; it is carried on the taskResponse and counted in tasks_dropped by the
// backlog completion callback (reader.completeTask).
//
// A successful dispatch (nil err) records poll_success, so each task leaves the backlog exactly
// once across poll_success and tasks_dropped.
func (task *internalTask) finish(err error) {
	if err != nil {
		task.fcTx.Rollback(context.Background())
	}

	pollSuccessMatcher := task.pollSuccessMatcher
	task.pollSuccessMatcher = nil // clear so it's only used once; a re-dispatch sets it again
	if pollSuccessMatcher != nil && err == nil {
		pollSuccessMatcher.recordPollSuccess(task)
	}

	if dr, ok := err.(dropReason); ok {
		task.finishInternal(taskResponse{dropReason: dr})
	} else {
		task.finishInternal(taskResponse{startErr: err})
	}
}

// finishForward must be called after forwarding a task.
func (task *internalTask) finishForward(forwardRes any, forwardErr error) {
	// Don't rollback for query or nexus since forwardErr isn't a remote "start" error for those
	// (they don't have RecordTaskStarted calls), it's a query/nexus error. This doesn't really
	// matter since we don't apply rate limits there anyway.
	if forwardErr != nil && !task.isQuery() && !task.isNexus() {
		task.fcTx.Rollback(context.Background())
	}

	task.finishInternal(taskResponse{forwarded: true, forwardRes: forwardRes, forwardErr: forwardErr})
}

func (task *internalTask) finishInternal(res taskResponse) {
	task.fcTx.Close()

	switch {
	case task.responseC != nil:
		task.responseC <- res
	case task.event.completionFunc != nil:
		// TODO: this probably should not be done synchronously in PollWorkflow/ActivityTaskQueue
		task.event.completionFunc(task, res)
	}
}
