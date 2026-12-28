package matching

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/common/taskqueue"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/matching/counter"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// Time budget for empty task to propagate through the function stack and be returned to
	// pollForActivityTask or pollForWorkflowTask handler.
	returnEmptyTaskTimeBudget = time.Second

	// Fake Task ID to wrap a task for syncmatch
	syncMatchTaskId = -137

	ioTimeout = 5 * time.Second * debug.TimeoutMultiplier

	// Threshold for counting a AddTask call as a no recent poller call
	noPollerThreshold = time.Minute * 2

	// We avoid retrying failed deployment registration for this period.
	deploymentRegisterErrorBackoff = 5 * time.Second
)

type (
	addTaskParams struct {
		taskInfo         *persistencespb.TaskInfo
		forwardInfo      *taskqueuespb.TaskForwardInfo
		sessionDirective *taskqueuespb.TaskSessionDirective
	}
	// physicalTaskQueueManagerImpl manages a set of physical queues that comprise one logical
	// queue, corresponding to a single versioned queue of a task queue partition.
	// TODO(pri): rename this
	physicalTaskQueueManagerImpl struct {
		status       int32
		partitionMgr *taskQueuePartitionManagerImpl
		queue        *PhysicalTaskQueueKey
		config       *taskQueueConfig

		// This context is valid for lifetime of this physicalTaskQueueManagerImpl.
		// It can be used to notify when the task queue is closing.
		tqCtx       context.Context
		tqCtxCancel context.CancelFunc

		backlogMgr          backlogManager
		drainBacklogMgrLock sync.Mutex
		drainBacklogMgr     backlogManager // protected by drainBacklogMgrLock
		liveness            *liveness
		matcher             *priTaskMatcher
		namespaceRegistry   namespace.Registry
		logger              log.Logger
		throttledLogger     log.ThrottledLogger
		matchingClient      matchingservice.MatchingServiceClient
		clusterMeta         cluster.Metadata
		metricsHandler      metrics.Handler // namespace/taskqueue tagged metric scope
		// pollerHistory stores poller which poll from this taskqueue in last few minutes
		pollerHistory                   *pollerHistory
		currentPolls                    atomic.Int64
		taskValidator                   taskValidator
		deploymentRegistrationCh        chan struct{}
		deploymentVersionMonitorRunning atomic.Bool

		pollerScalingRateLimiter quotas.RateLimiter

		taskTrackerLock sync.Mutex
		tasksAdded      map[priorityKey]*taskTracker
		tasksDispatched map[priorityKey]*taskTracker
		// tasksSyncMatched tracks sync matches for internal poller scaling decisions.
		tasksSyncMatched map[priorityKey]*taskTracker
		// These track flow control events in a sliding window for stats reporting.
		tasksRateLimited        *taskTracker
		tasksConcurrencyLimited *taskTracker
	}
)

var _ physicalTaskQueueManager = (*physicalTaskQueueManagerImpl)(nil)

var (
	errRemoteSyncMatchFailed     = serviceerror.NewCanceled("remote sync match failed")
	errMissingNormalQueueName    = errors.New("missing normal queue name")
	errDeploymentVersionNotReady = serviceerror.NewUnavailable("task queue is not ready to process polls from this deployment version, try again shortly")
	ErrBlackholedQuery           = "You are trying to query a closed Workflow that is PINNED to Worker Deployment Version %s, but %s is drained and has no pollers to answer the query. Immediately: You can re-deploy Workers in this Deployment Version to take those queries, or you can workflow update-options to change your workflow to AUTO_UPGRADE. For the future: In your infrastructure, consider waiting longer after the last queried timestamp as reported in Describe Deployment before you sunset Workers. Or mark this workflow as AUTO_UPGRADE."

	backlogTagPriority      = tag.String("backlog", "priority")
	backlogTagFairness      = tag.String("backlog", "fairness")
	backlogTagPriorityDrain = tag.String("backlog", "priority-drain")
	backlogTagFairnessDrain = tag.String("backlog", "fairness-drain")

	SkipSyncMatch = failpoint.NewSwitch("matching.skip_sync_match",
		"Skips sync match optimization, always sends tasks through backlog")
)

func newPhysicalTaskQueueManager(
	partitionMgr *taskQueuePartitionManagerImpl,
	queue *PhysicalTaskQueueKey,
) (*physicalTaskQueueManagerImpl, error) {
	e := partitionMgr.engine
	config := partitionMgr.config
	versionTagValue := queue.Version().MetricsTagValue()
	buildIDTag := tag.WorkerVersion(versionTagValue)
	taggedMetricsHandler := partitionMgr.metricsHandler.WithTags(
		metrics.OperationTag(metrics.MatchingTaskQueueMgrScope),
		metrics.WorkerVersionTag(versionTagValue, config.BreakdownMetricsByBuildID()),
		metrics.WorkerDeploymentNameTag(queue.Version().Deployment().GetSeriesName(), config.BreakdownMetricsByBuildID()),
		metrics.WorkerDeploymentBuildIDTag(queue.Version().Deployment().GetBuildId(), config.BreakdownMetricsByBuildID()),
	)

	tqCtx, tqCancel := context.WithCancel(partitionMgr.callerInfoContext(context.Background()))

	// We multiply by a big number so that we can later divide it by the number of pollers when grabbing permits,
	// to allow us to make more decisions per second when there are more pollers.
	pollerScalingRateLimitFn := func() float64 {
		return config.PollerScalingDecisionsPerSecond() * 1e6
	}
	pqMgr := &physicalTaskQueueManagerImpl{
		status:                   common.DaemonStatusInitialized,
		partitionMgr:             partitionMgr,
		queue:                    queue,
		config:                   config,
		tqCtx:                    tqCtx,
		tqCtxCancel:              tqCancel,
		namespaceRegistry:        e.namespaceRegistry,
		matchingClient:           e.matchingRawClient,
		clusterMeta:              e.clusterMeta,
		metricsHandler:           taggedMetricsHandler,
		tasksAdded:               make(map[priorityKey]*taskTracker),
		tasksDispatched:          make(map[priorityKey]*taskTracker),
		tasksSyncMatched:         make(map[priorityKey]*taskTracker),
		tasksRateLimited:         e.newTaskTracker(),
		tasksConcurrencyLimited:  e.newTaskTracker(),
		pollerScalingRateLimiter: quotas.NewDefaultOutgoingRateLimiter(pollerScalingRateLimitFn),
		deploymentRegistrationCh: make(chan struct{}, 1),
	}
	pqMgr.deploymentRegistrationCh <- struct{}{} // seed

	pqMgr.pollerHistory = newPollerHistory(partitionMgr.config.PollerHistoryTTL())

	pqMgr.liveness = newLiveness(
		clock.NewRealTimeSource(),
		config.MaxTaskQueueIdleTime,
		func() { pqMgr.UnloadFromPartitionManager(unloadCauseIdle) },
	)

	pqMgr.taskValidator = newTaskValidator(
		tqCtx,
		config,
		pqMgr.clusterMeta,
		pqMgr.namespaceRegistry,
		pqMgr.partitionMgr.engine.historyClient,
	)

	if config.EnableFairness {
		pqMgr.logger = log.With(partitionMgr.logger, buildIDTag, backlogTagFairness)
		pqMgr.throttledLogger = log.With(partitionMgr.throttledLogger, buildIDTag, backlogTagFairness)

		pqMgr.backlogMgr = newFairBacklogManager(
			tqCtx,
			pqMgr,
			config,
			e.fairTaskManager,
			pqMgr.logger,
			pqMgr.throttledLogger,
			e.matchingRawClient,
			taggedMetricsHandler,
			pqMgr.counterFactory,
			false,
		)
	} else {
		pqMgr.logger = log.With(partitionMgr.logger, buildIDTag, backlogTagPriority)
		pqMgr.throttledLogger = log.With(partitionMgr.throttledLogger, buildIDTag, backlogTagPriority)

		pqMgr.backlogMgr = newPriBacklogManager(
			tqCtx,
			pqMgr,
			config,
			e.taskManager,
			pqMgr.logger,
			pqMgr.throttledLogger,
			e.matchingRawClient,
			taggedMetricsHandler,
			false,
		)
	}

	var fwdr *priForwarder
	var err error
	if queue.Partition().IsChild() {
		// Every DB Queue needs its own forwarder so that the throttles do not interfere
		fwdr, err = newPriForwarder(&config.forwarderConfig, queue, e.matchingRawClient, e.testHooks)
		if err != nil {
			return nil, err
		}
	}

	pqMgr.matcher = newPriTaskMatcher(
		tqCtx,
		config,
		queue.partition,
		fwdr,
		pqMgr.matchingClient,
		pqMgr.taskValidator,
		pqMgr.logger,
		taggedMetricsHandler,
		partitionMgr.fcManager,
		pqMgr.onBlocked,
		pqMgr.MarkAlive,
		pqMgr.ExclusiveWorkerWorkflowID,
		pqMgr.AssignExclusiveWorker,
	)
	return pqMgr, nil
}

func (c *physicalTaskQueueManagerImpl) Start() {
	if !atomic.CompareAndSwapInt32(
		&c.status,
		common.DaemonStatusInitialized,
		common.DaemonStatusStarted,
	) {
		return
	}
	c.liveness.Start()
	c.backlogMgr.Start()
	c.matcher.Start()
	c.logger.Info("Started physicalTaskQueueManager", tag.LifeCycleStarted, tag.Cause(c.config.loadCause.String()))
	c.metricsHandler.Counter(metrics.TaskQueueStartedCounter.Name()).Record(1)
	c.partitionMgr.engine.updatePhysicalTaskQueueGauge(c.partitionMgr.ns, c.partitionMgr.partition, c.queue.version, 1)
}

// Stop does not unload the queue from its partition. It is intended to be called by the partition manager when
// unloading a queues. For stopping and unloading a queue call UnloadFromPartitionManager instead.
func (c *physicalTaskQueueManagerImpl) Stop(unloadCause unloadCause) {
	if !atomic.CompareAndSwapInt32(
		&c.status,
		common.DaemonStatusStarted,
		common.DaemonStatusStopped,
	) {
		return
	}
	// this may attempt to write one final ack update, do this before canceling tqCtx
	c.backlogMgr.Stop()
	if m := c.getDrainBacklogMgr(); m != nil {
		m.Stop()
	}
	c.matcher.Stop()
	c.liveness.Stop()
	c.tqCtxCancel()

	// Emitting zero values for backlog gauges to prevent stale values persisting after a partition is unloaded.
	// The call is placed here instead of backlogMgr.Stop() since there could be a race condition where a task is
	// added to the backlog after we have emitted the zero values inside of the backlogMgr.Stop() call. This happens
	// since task reader's and writer's contexts are cancelled after the backlogMgr.Stop() call.
	c.backlogMgr.getDB().emitZeroPhysicalBacklogGauges()
	c.logger.Info("Stopped physicalTaskQueueManager", tag.LifeCycleStopped, tag.Cause(unloadCause.String()))
	c.metricsHandler.Counter(metrics.TaskQueueStoppedCounter.Name()).Record(1)
	c.partitionMgr.engine.updatePhysicalTaskQueueGauge(c.partitionMgr.ns, c.partitionMgr.partition, c.queue.version, -1)
}

// getDrainBacklogMgr returns the draining backlog manager, or nil if none.
func (c *physicalTaskQueueManagerImpl) getDrainBacklogMgr() backlogManager {
	c.drainBacklogMgrLock.Lock()
	defer c.drainBacklogMgrLock.Unlock()
	return c.drainBacklogMgr
}

func (c *physicalTaskQueueManagerImpl) WaitUntilInitialized(ctx context.Context) error {
	err := c.backlogMgr.WaitUntilInitialized(ctx)
	if err == nil {
		// If we're also draining another, then we need to wait for that also to write.
		// TODO: we could try to optimize this so we can _dispatch_ before loading the other
		// but still block on writing.
		if m := c.getDrainBacklogMgr(); m != nil {
			err = m.WaitUntilInitialized(ctx)
		}
	}
	return err
}

// StartScaleManager is called by a backlog manager of the root partition's default queue after
// it's loaded metadata. If there's no draining backlog manager, the active one calls this with
// its scale state. Otherwise, the draining one calls this with fromDraining=true and the scale
// state from the other table.
//
// Scale state is stored in task queue metadata, and the fairness and non-fairness tables have
// separate metadata, so when we switch, the active one may have missing or stale scale state.
// The active backlog manager defers starting the scale manager when it has a draining backlog
// manager, so we can merge in the other table's scale state here first.
//
// This is sufficient to never lose track of partitions with backlog, without having to read
// both metadata records on every load:
//   - The draining backlog manager always writes OtherHasTasks=true to its own (the other)
//     record. So the first time the root loads after a switch, the active record will have
//     OtherHasTasks=true, and we'll get here.
//   - The scale manager doesn't start, so scale state in the active record doesn't change,
//     until after the draining backlog manager has taken ownership of the other record.
//   - The merged state is in the active db in memory before the drain can finish, so the
//     write that sets OtherHasTasks=false on the active record also persists the merged state.
//
// So whenever the active record has OtherHasTasks=false, its scale state supersedes the other.
func (c *physicalTaskQueueManagerImpl) StartScaleManager(scaleState *persistencespb.PartitionScaleState, fromDraining bool) {
	if fromDraining {
		db := c.backlogMgr.getDB()
		merged, changed := mergeScaleStates(db.getScaleState(), scaleState, time.Now())
		if changed {
			c.logger.Info("merged partition scale state from draining queue",
				tag.Int32("read", scaleStateToReadCount(merged)),
				tag.Int32("target", merged.GetTarget()))
			// Update in memory only (ctx is unused). This will be persisted on the next metadata
			// write, which will be no later than the write that clears OtherHasTasks.
			_ = db.UpdateScaleState(c.tqCtx, merged, false)
		}
		scaleState = merged
	}
	c.partitionMgr.StartScaleManager(scaleState)
}

func (c *physicalTaskQueueManagerImpl) UpdateScaleState(scaleState *persistencespb.PartitionScaleState, syncToDB bool) error {
	if !syncToDB {
		return c.backlogMgr.getDB().UpdateScaleState(c.tqCtx /* unused */, scaleState, false)
	}
	ctx, cancel := context.WithTimeout(c.tqCtx, ioTimeout)
	defer cancel()
	return c.backlogMgr.getDB().UpdateScaleState(ctx, scaleState, true)
}

// Call this to set up dual-read from the other table.
// Must be called by the active backlog manager before it sets itself initialized.
// Must only be called when using new matcher.
func (c *physicalTaskQueueManagerImpl) SetupDraining() {
	var drainBacklogMgr backlogManager
	var logger log.Logger
	switch c.backlogMgr.(type) {
	case *fairBacklogManagerImpl:
		logger = log.With(c.logger, backlogTagPriorityDrain)
		drainBacklogMgr = newPriBacklogManager(
			c.tqCtx,
			c,
			c.config,
			c.partitionMgr.engine.taskManager,
			logger,
			log.With(c.throttledLogger, backlogTagPriorityDrain),
			c.partitionMgr.engine.matchingRawClient,
			c.metricsHandler,
			true,
		)
	case *priBacklogManagerImpl:
		logger = log.With(c.logger, backlogTagFairnessDrain)
		drainBacklogMgr = newFairBacklogManager(
			c.tqCtx,
			c,
			c.config,
			c.partitionMgr.engine.fairTaskManager,
			logger,
			log.With(c.throttledLogger, backlogTagFairnessDrain),
			c.partitionMgr.engine.matchingRawClient,
			c.metricsHandler,
			c.counterFactory,
			true,
		)
	default:
		softassert.Fail(c.logger, "SetupDraining called with unknown backlogMgr type")
		return
	}

	c.drainBacklogMgrLock.Lock()
	prev := c.drainBacklogMgr
	c.drainBacklogMgr = drainBacklogMgr
	c.drainBacklogMgrLock.Unlock()
	if !softassert.That(c.logger, prev == nil, "SetupDraining called twice") {
		return
	}
	logger.Info("Starting draining")
	drainBacklogMgr.Start()
}

// FinishedDraining is called by a draining backlog manager when it has fully drained.
// This updates the active backlog manager's metadata and unloads the draining manager.
func (c *physicalTaskQueueManagerImpl) FinishedDraining() {
	c.drainBacklogMgrLock.Lock()
	drainMgr := c.drainBacklogMgr
	c.drainBacklogMgr = nil
	c.drainBacklogMgrLock.Unlock()

	// Update active manager's OtherHasTasks field and persist
	ctx, cancel := context.WithTimeout(c.tqCtx, ioTimeout)
	err := c.backlogMgr.getDB().SetOtherHasTasks(ctx, false)
	cancel()
	if err != nil {
		c.logger.Warn("Failed to sync state after drain completion", tag.Error(err))
		// Note: we've already cleared drainBacklogMgr, so we won't retry.
		// The active manager's otherHasTasks is already false in memory,
		// it will be persisted on the next periodic sync.
	}

	// Do final gc before stopping since this is the last chance to clean up
	drainMgr.FinalGC()
	drainMgr.Stop()
	c.logger.Info("Drain completed, unloaded draining backlog manager")
}

func (c *physicalTaskQueueManagerImpl) ReprocessRedirectedTasksAfterStop() {
	c.matcher.ReprocessRedirectedTasksAfterStop()
}

func (c *physicalTaskQueueManagerImpl) SpoolTask(taskInfo *persistencespb.TaskInfo) error {
	c.liveness.markAlive()
	return c.backlogMgr.SpoolTask(taskInfo)
}

func (c *physicalTaskQueueManagerImpl) RecordTaskAdd(result string, forwarded bool, behavior enumspb.VersioningBehavior) {
	c.metricsHandler.Counter(metrics.TasksAddedCounter.Name()).Record(
		1,
		metrics.TaskAddResultTag(result),
		metrics.ForwardedTag(forwarded),
		metrics.VersioningBehaviorTag(behavior),
	)
}

// PollTask blocks waiting for a task.
// Returns error when context deadline is exceeded
// maxDispatchPerSecond is the max rate at which tasks are allowed
// to be dispatched from this task queue to pollers
func (c *physicalTaskQueueManagerImpl) PollTask(
	ctx context.Context,
	pollMetadata *pollMetadata,
) (*internalTask, error) {
	c.liveness.markAlive()

	metrics.PendingPolls.With(c.metricsHandler).Record(float64(c.currentPolls.Add(1)))
	defer func() {
		metrics.PendingPolls.With(c.metricsHandler).Record(float64(c.currentPolls.Add(-1)))
	}()

	namespaceId := namespace.ID(c.queue.NamespaceId())
	namespaceEntry, err := c.namespaceRegistry.GetNamespaceByID(namespaceId)
	if err != nil {
		return nil, err
	}

	if c.partitionMgr.engine.config.EnableDeploymentVersions(namespaceEntry.Name().String()) {
		if err = c.ensureRegisteredInDeploymentVersion(ctx, namespaceEntry, pollMetadata); err != nil {
			return nil, err
		}
	}

	//nolint:forbidigo // physical task queue lifecycle is namespace-scoped
	if !namespaceEntry.ActiveInCluster(c.clusterMeta.GetCurrentClusterName()) {
		return c.matcher.PollForQuery(ctx, pollMetadata)
	}

	for {
		task, err := c.matcher.Poll(ctx, pollMetadata)
		if err != nil {
			return nil, err
		}

		// It's possible to get an expired task here: taskReader checks for expiration when
		// reading from persistence, and physicalTaskQueueManager checks for expiration in
		// ProcessSpooledTask, but the one task blocked in the matcher could expire while it's
		// there. In that case, go back for another task.
		// If we didn't do this, the task would be rejected when we call RecordXTaskStarted on
		// history, but this is more efficient.
		if task.event != nil && IsTaskExpired(task.event.AllocatedTaskInfo) {
			// task is expired while polling
			task.finish(dropReasonExpiredMemory)
			continue
		}

		task.namespace = c.partitionMgr.ns.Name()
		task.backlogCountHint = c.backlogCountHint

		pri := priorityKey(task.getPriority().GetPriorityKey())
		if pollMetadata.forwardedFrom == "" {
			// Count the dispatch on the partition that received the original poll.
			c.incTaskTracker(c.tasksDispatched, pri, 1)
		}
		if task.source == enumsspb.TASK_SOURCE_HISTORY && !task.isForwarded() {
			// Count the sync match if the task was added and matched on this partition,
			// even if the poll was forwarded.
			c.incTaskTracker(c.tasksSyncMatched, pri, 1)
		}
		return task, nil
	}
}

func (c *physicalTaskQueueManagerImpl) backlogCountHint() int64 {
	n := c.backlogMgr.BacklogCountHint()
	if m := c.getDrainBacklogMgr(); m != nil {
		n += m.BacklogCountHint()
	}
	return n
}

func (c *physicalTaskQueueManagerImpl) MarkAlive() {
	c.liveness.markAlive()
}

// onBlocked records a rate-limit event.
func (c *physicalTaskQueueManagerImpl) onBlocked(reason syncMatchOutcome) {
	c.taskTrackerLock.Lock()
	defer c.taskTrackerLock.Unlock()

	switch reason {
	case syncMatchRateLimited:
		c.tasksRateLimited.inc(1)
	case syncMatchConcurrencyLimited:
		c.tasksConcurrencyLimited.inc(1)
	default:
	}
}

func (c *physicalTaskQueueManagerImpl) AddSpooledTask(task *internalTask) error {
	return c.partitionMgr.AddSpooledTask(c.tqCtx, task, c.queue)
}

func (c *physicalTaskQueueManagerImpl) AddSpooledTaskToMatcher(task *internalTask) error {
	return c.matcher.AddTask(task)
}

func (c *physicalTaskQueueManagerImpl) UserDataChanged() {
	c.matcher.ReprocessAllTasks()
}

func (c *physicalTaskQueueManagerImpl) RefreshLimiters() {
	c.matcher.data.RefreshLimiters()
}

// DispatchQueryTask will dispatch query to local or remote poller. If forwarded then result or error is returned,
// if dispatched to local poller then nil and nil is returned.
func (c *physicalTaskQueueManagerImpl) DispatchQueryTask(
	ctx context.Context,
	task *internalTask,
) (*matchingservice.QueryWorkflowResponse, error) {
	if !task.isForwarded() {
		c.incTaskTracker(c.tasksAdded, priorityKey(task.getPriority().GetPriorityKey()), 1)
	}
	return c.matcher.OfferQuery(ctx, task)
}

func (c *physicalTaskQueueManagerImpl) DispatchNexusTask(
	ctx context.Context,
	task *internalTask,
) (*matchingservice.DispatchNexusTaskResponse, error) {
	if !task.isForwarded() {
		c.incTaskTracker(c.tasksAdded, priorityKey(0), 1) // Nexus has no priorities
	}
	return c.matcher.OfferNexusTask(ctx, task)
}

func (c *physicalTaskQueueManagerImpl) UpdatePollerInfo(id pollerIdentity, pollMetadata *pollMetadata) {
	c.pollerHistory.updatePollerInfo(id, pollMetadata)
}

func (c *physicalTaskQueueManagerImpl) RemovePoller(id pollerIdentity) {
	if c.pollerHistory != nil {
		c.pollerHistory.removePoller(id)
	}
}

// GetAllPollerInfo returns all pollers that polled from this taskqueue in last few minutes
func (c *physicalTaskQueueManagerImpl) GetAllPollerInfo() []*taskqueuepb.PollerInfo {
	if c.pollerHistory == nil {
		return nil
	}
	res := c.pollerHistory.getPollerInfo(time.Time{})
	return res
}

func (c *physicalTaskQueueManagerImpl) HasPollerAfter(accessTime time.Time) bool {
	if c.currentPolls.Load() > 0 {
		return true
	}
	if c.pollerHistory == nil {
		return false
	}
	recentPollers := c.pollerHistory.getPollerInfo(accessTime)
	return len(recentPollers) > 0
}

// LegacyDescribeTaskQueue returns information about the target taskqueue, right now this API returns the
// pollers which polled this taskqueue in last few minutes and status of taskqueue's ackManager
// (readLevel, ackLevel, backlogCountHint and taskIDBlock).
func (c *physicalTaskQueueManagerImpl) LegacyDescribeTaskQueue(includeTaskQueueStatus bool) *matchingservice.DescribeTaskQueueResponse {
	response := &matchingservice.DescribeTaskQueueResponse{
		DescResponse: &workflowservice.DescribeTaskQueueResponse{
			Pollers: c.GetAllPollerInfo(),
		},
	}
	if includeTaskQueueStatus {
		// Don't look at c.drainBacklogMgr here, we can't merge info from the draining queue
		// with this interface. Use GetInternalTaskQueueStatus instead.
		response.DescResponse.TaskQueueStatus = c.backlogMgr.BacklogStatus()
		rps, _ := c.partitionMgr.GetRateLimitManager().GetEffectiveRPSAndSource()
		//nolint:staticcheck // SA1019: using deprecated TaskQueueStatus for legacy compatibility
		response.DescResponse.TaskQueueStatus.RatePerSecond = rps
	}
	return response
}

func (c *physicalTaskQueueManagerImpl) GetStatsByPriority(includeRates bool) map[int32]*taskqueuepb.TaskQueueStats {
	stats := c.backlogMgr.BacklogStatsByPriority()

	if m := c.getDrainBacklogMgr(); m != nil {
		drainStats := m.BacklogStatsByPriority()
		for pri, tqs := range drainStats {
			taskqueue.MergeStats(util.GetOrSetNew(stats, pri), tqs)
		}
	}

	if includeRates {
		c.taskTrackerLock.Lock()
		for pri, tt := range c.tasksAdded {
			util.GetOrSetNew(stats, int32(pri)).TasksAddRate = tt.rate()
		}
		for pri, tt := range c.tasksDispatched {
			util.GetOrSetNew(stats, int32(pri)).TasksDispatchRate = tt.rate()
		}
		rateLimitingActive := c.tasksRateLimited.rate() > 0
		concurrencyLimitingActive := c.tasksConcurrencyLimited.rate() > 0
		c.taskTrackerLock.Unlock()

		for _, s := range stats {
			s.RateLimitingActive = rateLimitingActive
			// TODO(fc): add back after this is in api:
			// s.FlowControlActive = rateLimitingActive || concurrencyLimitingActive
			_ = concurrencyLimitingActive
		}
	}

	return stats
}

// NonNegligibleBacklogPriority returns 0 when neither active nor draining queues have a
// non-negligible backlog.
func (c *physicalTaskQueueManagerImpl) NonNegligibleBacklogPriority() priorityKey {
	highest := c.backlogMgr.NonNegligibleBacklogPriority()
	if draining := c.getDrainBacklogMgr(); draining != nil {
		drainingHighest := draining.NonNegligibleBacklogPriority()
		if drainingHighest != 0 && (highest == 0 || drainingHighest < highest) {
			highest = drainingHighest
		}
	}
	return highest
}

func (c *physicalTaskQueueManagerImpl) GetInternalTaskQueueStatus() []*taskqueuespb.InternalTaskQueueStatus {
	status := c.backlogMgr.InternalStatus()
	if m := c.getDrainBacklogMgr(); m != nil {
		drainStatus := m.InternalStatus()
		for _, st := range drainStatus {
			st.Draining = true
		}
		status = append(status, drainStatus...)
	}
	return status
}

func (c *physicalTaskQueueManagerImpl) TrySyncMatch(ctx context.Context, task *internalTask) (syncMatchOutcome, bool, error) {
	if !task.isForwarded() {
		// request sent by history service
		c.liveness.markAlive()
		c.incTaskTracker(c.tasksAdded, priorityKey(task.getPriority().GetPriorityKey()), 1)

		// If failpoint is enabled, the task is persisted and dispatched from the backlog, as if no poller was waiting.
		if registry := c.partitionMgr.engine.failpointRegistry; registry != nil &&
			SkipSyncMatch.Trip(ctx, registry, failpoint.Scope{failpointscope.NamespaceID.Is(c.partitionMgr.ns.ID())}...) {
			return syncMatchNoPoller, false, nil
		}
	}

	return c.matcher.Offer(ctx, task)
}

func (c *physicalTaskQueueManagerImpl) ensureRegisteredInDeploymentVersion(
	ctx context.Context,
	namespaceEntry *namespace.Namespace,
	pollMetadata *pollMetadata,
) error {
	workerDeployment, err := worker_versioning.DeploymentFromCapabilities(pollMetadata.workerVersionCapabilities, pollMetadata.deploymentOptions)
	if err != nil {
		return err
	}
	if workerDeployment == nil {
		return nil
	}
	// Skip registration for partitions that don't support versioning (e.g. worker commands).
	if !c.partitionMgr.partition.SupportsVersioning() {
		return nil
	}
	if !c.partitionMgr.engine.config.EnableDeploymentVersions(namespaceEntry.Name().String()) {
		return errMissingDeploymentVersion
	}

	userData, _, err := c.partitionMgr.getPerTypeUserData()
	if err != nil {
		return err
	}

	deploymentData := userData.GetDeploymentData()
	if worker_versioning.HasDeploymentVersion(deploymentData, worker_versioning.DeploymentVersionFromDeployment(workerDeployment)) {
		// already registered in user data, we can assume the workflow is running.
		// TODO: consider replication scenarios where user data is replicated before
		// the deployment workflow.
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.deploymentRegistrationCh:
		// lock so that only one poll does the update and the rest wait for it
		// using a channel instead of mutex so we can honor the context timeout
	}

	defer func() {
		select {
		// release the lock
		case c.deploymentRegistrationCh <- struct{}{}:
		default:
			c.logger.Error("deploymentRegistrationCh is already unlocked")
		}
	}()

	// Recheck user data in case it was updated in the meantime while we were waiting for the lock.
	userData, _, err = c.partitionMgr.getPerTypeUserData()
	if err != nil {
		return err
	}

	deploymentData = userData.GetDeploymentData()
	if worker_versioning.HasDeploymentVersion(deploymentData, worker_versioning.DeploymentVersionFromDeployment(workerDeployment)) {
		// already registered in user data, we can assume the workflow is running.
		// TODO: consider replication scenarios where user data is replicated before
		// the deployment workflow.
		return nil
	}

	backoff := deploymentRegisterErrorBackoff
	if testBackoff, ok := testhooks.Get(c.partitionMgr.engine.testHooks, testhooks.MatchingDeploymentRegisterErrorBackoff, c.partitionMgr.ns.ID()); ok {
		backoff = testBackoff
	}

	limit := c.config.MaxVersionsInTaskQueue()
	// Using > instead of >= to give the Deployment a chance to delete some old versions if MatchingMaxVersionsInDeployment is also reached.
	if worker_versioning.CountDeploymentVersions(deploymentData) > limit {
		metrics.WorkerDeploymentLimitExceeded.With(c.partitionMgr.engine.metricsHandler).Record(1,
			metrics.NamespaceTag(namespaceEntry.Name().String()), metrics.WorkerDeploymentLimitTypeTag(metrics.WorkerDeploymentLimitVersionsPerTaskQueue))
		// Before retrying the error, hold the poller for some time so it does not retry immediately
		// Parallel polls are already serialized using the lock.
		time.Sleep(backoff)
		return &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_WORKER_DEPLOYMENT_LIMITS,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: fmt.Sprintf("exceeding maximum number of Deployment Versions in this task queue (limit = %d)", limit),
		}
	}

	err = c.partitionMgr.engine.workerDeploymentClient.RegisterTaskQueueWorker(
		ctx, namespaceEntry, workerDeployment.SeriesName, workerDeployment.BuildId, c.queue.TaskQueueFamily().Name(), c.queue.TaskType(),
		"matching service")
	if err != nil {
		if common.IsContextDeadlineExceededErr(err) || common.IsContextCanceledErr(err) {
			// error is not from registration, just return it without waiting
			return err
		}
		var errResourceExhausted *serviceerror.ResourceExhausted
		if !errors.As(err, &errResourceExhausted) || errResourceExhausted.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_WORKER_DEPLOYMENT_LIMITS {
			// Do not surface low level error to user
			// Also, we don't surface resource exhausted errors that are not about deployment limits as they are caused by our workflow-based implementation.
			c.logger.Error("error while registering version", tag.Error(err))
			err = errDeploymentVersionNotReady
		}
		// Before retrying the error, hold the poller for some time so it does not retry immediately
		// Parallel polls are already serialized using the lock.
		time.Sleep(backoff)
		return err
	}

	// the deployment workflow will register itself in this task queue's user data.
	// wait for it to propagate here.
	for {
		userData, userDataChanged, err := c.partitionMgr.getPerTypeUserData()
		if err != nil {
			return err
		}
		deploymentData := userData.GetDeploymentData()
		if worker_versioning.HasDeploymentVersion(deploymentData, worker_versioning.DeploymentVersionFromDeployment(workerDeployment)) {
			break
		}
		select {
		case <-userDataChanged:
		case <-ctx.Done():
			c.maybeStartDeploymentVersionMonitor()
			c.throttledLogger.Warn("Worker deployment version not yet in user data; background monitoring active",
				tag.Deployment(workerDeployment.SeriesName),
				tag.BuildId(workerDeployment.BuildId),
				tag.Error(ctx.Err()),
			)
			return ctx.Err()
		}
	}

	return nil
}

// maybeStartDeploymentVersionMonitor starts a monitor goroutine if one is not already running.
// The monitor checks whether this physical task queue's deployment version is present in user
// data. It can be restarted: if the version appears then later disappears (e.g., after a
// migration), a new poll will start a fresh monitor.
func (c *physicalTaskQueueManagerImpl) maybeStartDeploymentVersionMonitor() {
	if c.deploymentVersionMonitorRunning.CompareAndSwap(false, true) {
		go c.monitorDeploymentVersionInUserData()
	}
}

// monitorDeploymentVersionInUserData waits an initial grace period, then periodically checks
// whether this physical task queue's deployment version is present in its task queue's user data.
// If the version is missing after the grace period, it emits a counter on each check until the
// version appears or the task queue unloads. No metric is emitted when the version is found.
// Clears the running flag on exit so a future poll can restart the monitor if needed.
func (c *physicalTaskQueueManagerImpl) monitorDeploymentVersionInUserData() {
	defer c.deploymentVersionMonitorRunning.Store(false)

	gracePeriod := c.config.DeploymentVersionMonitorGracePeriod()
	// Grace period before first check to allow normal propagation to complete.
	select {
	case <-c.tqCtx.Done():
		return
	case <-time.After(gracePeriod):
	}

	version := worker_versioning.DeploymentVersionFromDeployment(c.queue.Version().Deployment())
	ticker := time.NewTicker(c.config.DeploymentVersionMonitorInterval())
	defer ticker.Stop()
	for {
		found, err := c.isDeploymentVersionInUserData(version)
		if err != nil {
			// Inconclusive (e.g., partition unloading); skip this tick.
		} else if found {
			return
		} else {
			c.throttledLogger.Error("Worker deployment version missing from user data beyond grace period",
				tag.Deployment(version.GetDeploymentName()),
				tag.BuildId(version.GetBuildId()),
				tag.Duration("grace-period", gracePeriod),
			)
			metrics.DeploymentVersionMissingFromUserData.With(c.metricsHandler).Record(1)
		}
		select {
		case <-c.tqCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

// isDeploymentVersionInUserData checks whether the given deployment version is present in this
// task queue's user data.
func (c *physicalTaskQueueManagerImpl) isDeploymentVersionInUserData(
	version *deploymentspb.WorkerDeploymentVersion,
) (bool, error) {
	userData, _, err := c.partitionMgr.getPerTypeUserData()
	if err != nil {
		return false, err
	}
	return worker_versioning.HasDeploymentVersion(userData.GetDeploymentData(), version), nil
}

func (c *physicalTaskQueueManagerImpl) QueueKey() *PhysicalTaskQueueKey {
	return c.queue
}

func (c *physicalTaskQueueManagerImpl) UnloadFromPartitionManager(unloadCause unloadCause) {
	c.partitionMgr.unloadPhysicalQueue(c, unloadCause)
}

func (c *physicalTaskQueueManagerImpl) DrainSessionWorkerQueueAsync(onDone func(drained bool)) {
	backlogDrained := func() bool {
		for _, status := range c.backlogMgr.InternalStatus() {
			if !status.GetBacklogDrained() {
				return false
			}
		}
		return true
	}
	unbind := c.UnbindSession
	engine, nsName := c.partitionMgr.engine, c.partitionMgr.ns.Name().String()
	if engine.config.EnableSessionWorkerQueueDrainEvents(nsName) {
		partition := c.queue.Partition()
		events := startSessionWorkerQueueDrainEvents(engine.eventLogger, wideevents.SessionWorkerQueueDrainPayload{
			Namespace:         nsName,
			TaskQueue:         partition.TaskQueue().Name(),
			WorkerInstanceKey: partition.RpcName(),
			TaskType:          partition.TaskType().String(),
			DrainID:           uuid.NewString(),
		}, c.backlogMgr.getDB().getTotalApproximateBacklogCount)
		unbind = func(ctx context.Context, task *persistencespb.AllocatedTaskInfo) error {
			err := c.UnbindSession(ctx, task)
			events.recordUnbind(ctx, task, err)
			return err
		}
		callerOnDone := onDone
		onDone = func(drained bool) {
			events.finish(c.tqCtx, c.config.SessionWorkerQueueDrainMaxRatePerSecond(), drained)
			callerOnDone(drained)
		}
	}
	go c.matcher.drainSessionWorkerQueue(unbind, backlogDrained, onDone)
}

func (c *physicalTaskQueueManagerImpl) UnbindSession(ctx context.Context, task *persistencespb.AllocatedTaskInfo) error {
	ctx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	_, err := c.partitionMgr.engine.historyClient.UnbindSession(ctx, &historyservice.UnbindSessionRequest{
		NamespaceId: task.GetData().GetNamespaceId(),
		Execution:   &commonpb.WorkflowExecution{WorkflowId: task.GetData().GetWorkflowId(), RunId: task.GetData().GetRunId()},
		WorkerQueue: c.queue.Partition().RpcName(),
	})
	return err
}

func (c *physicalTaskQueueManagerImpl) counterFactory() counter.Counter {
	src := rand.NewPCG(rand.Uint64(), rand.Uint64())
	return counter.NewHybridCounter(c.config.FairnessCounter(), src)
}

func (c *physicalTaskQueueManagerImpl) GetFairnessWeightOverrides() fairnessWeightOverrides {
	return c.partitionMgr.GetRateLimitManager().GetFairnessWeightOverrides()
}

func (c *physicalTaskQueueManagerImpl) MakePollerScalingDecision(
	ctx context.Context,
	pollStartTime time.Time,
	task *internalTask,
) *taskqueuepb.PollerScalingDecision {
	return c.makePollerScalingDecisionImpl(pollStartTime, task, func() *taskqueuepb.TaskQueueStats {
		return c.partitionMgr.GetPhysicalQueueAdjustedStats(ctx, c)
	})
}

func (c *physicalTaskQueueManagerImpl) makePollerScalingDecisionImpl(
	pollStartTime time.Time,
	task *internalTask,
	statsFn func() *taskqueuepb.TaskQueueStats,
) *taskqueuepb.PollerScalingDecision {
	pollWaitTime := c.partitionMgr.engine.timeSource.Since(pollStartTime)
	// Only suggest scaling down for non-backlog tasks. Sync-matched tasks typically have
	// tens of milliseconds latency, so a long wait means the poller was genuinely
	// idle — there are more pollers than needed. For backlog tasks, the wait most likely
	// comes from the DB read path (write → reader → matcher), not excess pollers. Skip
	// the scale-down and fall through to the scale-up checks below.
	if pollWaitTime >= c.partitionMgr.config.PollerScalingWaitTime() && task.source != enumsspb.TASK_SOURCE_DB_BACKLOG {
		c.recordPollerScaleDecision(metrics.PollerScaleDecisionDown, metrics.PollerScaleReasonIdle)
		return &taskqueuepb.PollerScalingDecision{
			PollRequestDeltaSuggestion: -1,
		}
	}

	// Avoid spiking pollers crazy fast by limiting how frequently change decisions are issued. Be more permissive when
	// there are more recent pollers.
	numPollers := c.pollerHistory.history.Size()
	if numPollers == 0 {
		numPollers = 1
	}
	if !c.pollerScalingRateLimiter.AllowN(time.Now(), 1e6/numPollers) {
		c.recordPollerScaleDecision(metrics.PollerScaleDecisionHold, metrics.PollerScaleReasonRateLimited)
		return nil
	}

	delta := int32(0)
	var reason metrics.ReasonString
	stats := statsFn()
	// If dispatch is bottlenecked by a task queue rate limit, adding pollers won't help.
	if stats.GetRateLimitingActive() {
		c.recordPollerScaleDecision(metrics.PollerScaleDecisionHold, metrics.PollerScaleReasonTaskQueueRateLimited)
		return nil
	}

	if c.delaySignalFiring(stats, task) {
		delta = 1
		reason = metrics.PollerScaleReasonDelay
	} else if c.queue.Partition().SupportsPartitions() && !c.queue.Partition().IsRoot() {
		// Only the root has a complete view when multiple partitions exist, so skip ratio-based scaling
		// for non-root partitions. Queues without partition support have one partition and remain eligible.
		return nil
	} else if c.ratioSignalFiring(stats) {
		delta = 1
		reason = metrics.PollerScaleReasonRatio
	}

	if delta == 0 {
		return nil
	}
	// Both scale-up branches above set delta = 1, so the decision here is always a scale-up.
	c.recordPollerScaleDecision(metrics.PollerScaleDecisionUp, reason)
	return &taskqueuepb.PollerScalingDecision{
		PollRequestDeltaSuggestion: delta,
	}
}

// recordPollerScaleDecision emits the poller_scale_decision metric describing the direction of a
// poller scaling decision (scale up, down, or hold) and the reason for it. It is a no-op when the
// dynamic config matching.enablePollerScalingDecisionMetrics is disabled for this namespace/task queue.
func (c *physicalTaskQueueManagerImpl) recordPollerScaleDecision(decision string, reason metrics.ReasonString) {
	if !c.partitionMgr.config.EnablePollerScalingDecisionMetrics() {
		return
	}
	c.metricsHandler.Counter(metrics.PollerScaleDecisionCounter.Name()).
		Record(1, metrics.PollerScaleDecisionTag(decision), metrics.ReasonTag(reason))
}

// delaySignalFiring reports whether tasks are taking too long to reach a worker, which warrants
// scaling pollers up. Under UseSignalsV2ForPollerScaling, this measures task dispatch latency,
// which is wider than backlog delay alone.
func (c *physicalTaskQueueManagerImpl) delaySignalFiring(stats *taskqueuepb.TaskQueueStats, task *internalTask) bool {
	maxAge := c.partitionMgr.config.PollerScalingBacklogAgeScaleUp()

	if c.partitionMgr.config.UseSignalsV2ForPollerScaling() {
		return c.partitionMgr.engine.timeSource.Since(task.getCreateTime().AsTime()) > maxAge
	}

	return stats.GetApproximateBacklogCount() > 0 && stats.GetApproximateBacklogAge().AsDuration() > maxAge
}

// ratioSignalFiring reports whether we're adding tasks faster than we're dispatching them, which
// warrants scaling pollers up. Under UseSignalsV2ForPollerScaling, this measures if we are adding
// tasks faster than we can sync match them.
// Particularly useful for Nexus tasks, since those (currently) don't get backlogged.
func (c *physicalTaskQueueManagerImpl) ratioSignalFiring(stats *taskqueuepb.TaskQueueStats) bool {
	maxRatio := c.partitionMgr.config.PollerScalingTaskAddToDispatchRatio()

	if c.partitionMgr.config.UseSignalsV2ForPollerScaling() {
		// If the syncMatch rate is 0 while tasks are being added, the division is +Inf and this
		// always fires -- intentional. Note that when neither tracker has recorded anything the
		// division is 0/0 = NaN instead, and NaN > maxRatio is false, so it does not fire.
		addRate, syncMatchRate := c.getAggregateRates()
		return float64(addRate)/float64(syncMatchRate) > maxRatio
	}

	return float64(stats.GetTasksAddRate())/float64(stats.GetTasksDispatchRate()) > maxRatio
}

// getAggregateRates returns the task add and sync match rates, each summed across all priorities.
// Both are read under one lock so they form a consistent snapshot: incTaskTracker takes the same
// lock on every add and every dispatch, so reading them separately could mix two instants.
func (c *physicalTaskQueueManagerImpl) getAggregateRates() (addRate, syncMatchRate float32) {
	c.taskTrackerLock.Lock()
	defer c.taskTrackerLock.Unlock()

	for _, tt := range c.tasksAdded {
		addRate += tt.rate()
	}
	for _, tt := range c.tasksSyncMatched {
		syncMatchRate += tt.rate()
	}
	return addRate, syncMatchRate
}

func (c *physicalTaskQueueManagerImpl) UpdateRemotePriorityBacklogs(backlogs remotePriorityBacklogSet) {
	c.matcher.UpdateRemotePriorityBacklogs(backlogs)
}

func (c *physicalTaskQueueManagerImpl) incTaskTracker(
	intervals map[priorityKey]*taskTracker,
	priorityKey priorityKey,
	n int,
) {
	// priorityKey could be zero here if we're tracking dispatched tasks (i.e. called from PollTask)
	// and the poll was forwarded so we have a "started" task. We don't return the priority with the
	// started task info so it's not available here. Use the default priority to avoid confusion
	// even though it may not be accurate.
	// TODO: either return priority with the started task, or do this tracking on the node where the
	// match happened, so we have the right value here.
	if priorityKey == 0 {
		priorityKey = c.config.DefaultPriorityKey
	}

	c.taskTrackerLock.Lock()
	defer c.taskTrackerLock.Unlock()

	tracker, ok := intervals[priorityKey]
	if !ok {
		// Initialize all task trackers together; or the timeframes won't line up.
		c.tasksAdded[priorityKey] = c.partitionMgr.engine.newTaskTracker()
		c.tasksDispatched[priorityKey] = c.partitionMgr.engine.newTaskTracker()
		c.tasksSyncMatched[priorityKey] = c.partitionMgr.engine.newTaskTracker()
		tracker = intervals[priorityKey]
	}
	tracker.inc(n)
}

func aggregateStats(stats map[int32]*taskqueuepb.TaskQueueStats) *taskqueuepb.TaskQueueStats {
	result := &taskqueuepb.TaskQueueStats{ApproximateBacklogAge: durationpb.New(0)}
	for _, s := range stats {
		taskqueue.MergeStats(result, s)
	}
	return result
}

func (c *physicalTaskQueueManagerImpl) ExclusiveWorkerWorkflowID() string {
	return c.backlogMgr.getDB().ExclusiveWorkerWorkflowID()
}

func (c *physicalTaskQueueManagerImpl) AssignExclusiveWorker(workflowID string) error {
	if inject, ok := testhooks.Get(c.partitionMgr.engine.testHooks, testhooks.MatchingSingleSessionAssignmentError, c.partitionMgr.ns.ID()); ok {
		if err := inject(workflowID); err != nil {
			return err
		}
	}
	return c.backlogMgr.AssignExclusiveWorker(workflowID)
}
