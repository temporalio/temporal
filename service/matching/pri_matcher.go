package matching

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/goro"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// priTaskMatcher matches a task producer with a task consumer
// Producers are usually rpc calls from history or taskReader
// that drains backlog from db. Consumers are the task queue pollers
type priTaskMatcher struct {
	config *taskQueueConfig

	// holds waiting polls and tasks
	data matcherData

	// Background context used for forwarding tasks. Closed when task queue is closed.
	tqCtx context.Context

	partition                 tqid.Partition
	fwdr                      *priForwarder
	client                    matchingservice.MatchingServiceClient
	validator                 taskValidator
	metricsHandler            metrics.Handler // namespace metric scope
	logger                    log.Logger
	markAlive                 func() // function to mark the physical task queue alive
	exclusiveWorkerWorkflowID func() string
	assignExclusiveWorker     func(workflowID string) error

	// Single Session Acquisition knobs
	singleSessionAcquisitionMutex      sync.Mutex
	singleSessionAcquisitionInProgress bool
	singleSessionAcquisitionCV         *locks.ConditionVariableImpl

	priorityBacklogForwarders *goro.KeyedSet[remotePriorityBacklog]
}

type waitingPoller struct {
	waitableMatchResult
	prev, next        *waitingPoller // intrusive links for pollerList; nil when not queued
	startTime         time.Time
	forwardCtx        context.Context   // non-nil iff poll can be forwarded
	pollMetadata      *pollMetadata     // non-nil iff poll can be forwarded
	queryOnly         bool              // if true, poller can be given only query task, otherwise any task
	queued            bool              // true while in matcherData.pollers
	taskForwarderType taskForwarderType // type of task forwarder (if any)
}

type matchResult struct {
	task      *internalTask
	poller    *waitingPoller
	ctxErr    error // set if context timed out/canceled or reprocess task
	ctxErrIdx int   // index of context that closed first
}

// remotePriorityBacklog represents the fact that a specific normal partition has a significant
// backlog at a specific priority level. This is used to forward polls to partitions that have
// higher priority backlogs than the partition they arrived at.
type remotePriorityBacklog struct {
	partition int32
	priority  priorityKey
}

type remotePriorityBacklogSet = map[remotePriorityBacklog]struct{}

var (
	errNoRecentPoller = status.Error(codes.FailedPrecondition, "no poller seen for task queue recently, worker may be down")

	// This is a fake error used to force reprocessing of task redirection as used by versioning.
	// Situations where we do this:
	// - after validateTasks maybe-validates a task (only local backlog)
	// - when userdata changes, on in-mem tasks (may be either sync or local backlog)
	// This must be an error type that taskReader will treat as transient and re-enqueue the task.
	errReprocessTask      = serviceerror.NewCanceled("reprocess task")
	errMatcherStopped     = serviceerror.NewCanceled("matcher stopped")
	errInternalMatchError = serviceerror.NewInternal("internal matcher error")
)

// newPriTaskMatcher returns a task matcher instance
func newPriTaskMatcher(
	tqCtx context.Context,
	config *taskQueueConfig,
	partition tqid.Partition,
	fwdr *priForwarder,
	client matchingservice.MatchingServiceClient,
	validator taskValidator,
	logger log.Logger,
	metricsHandler metrics.Handler,
	fcManager *fcManager,
	onBlocked func(syncMatchOutcome),
	markAlive func(),
	exclusiveWorkerWorkflowID func() string,
	assignExclusiveWorker func(workflowID string) error,
) *priTaskMatcher {
	tm := &priTaskMatcher{
		config: config,
		data: newMatcherData(
			config,
			logger,
			clock.NewRealTimeSource(),
			fwdr != nil,
			fcManager,
			onBlocked,
		),
		tqCtx:                     tqCtx,
		logger:                    logger,
		metricsHandler:            metricsHandler,
		partition:                 partition,
		fwdr:                      fwdr,
		client:                    client,
		validator:                 validator,
		markAlive:                 markAlive,
		exclusiveWorkerWorkflowID: exclusiveWorkerWorkflowID,
		assignExclusiveWorker:     assignExclusiveWorker,
		priorityBacklogForwarders: goro.NewKeyedSet[remotePriorityBacklog](tqCtx),
	}

	return tm
}

// newBacklogTaskRetrier backs off between attempts to process a backlog task, up to BacklogTaskForwardTimeout.
func (tm *priTaskMatcher) newBacklogTaskRetrier() backoff.Retrier {
	policy := backoff.NewExponentialRetryPolicy(time.Second).
		WithMaximumInterval(tm.config.BacklogTaskForwardTimeout()).
		WithExpirationInterval(backoff.NoInterval)
	return backoff.NewRetrier(policy, clock.NewRealTimeSource())
}

func (tm *priTaskMatcher) Start() {
	go tm.validateTasks(tm.newBacklogTaskRetrier())

	if tm.fwdr == nil {
		return
	}

	lim := quotas.NewDefaultOutgoingRateLimiter(tm.config.ForwarderMaxRatePerSecond)

	// Forwarders share a synchronized per-task validation cache. Each worker owns
	// its retrier so one worker's success cannot reset another worker's backoff.
	for range tm.config.ForwarderMaxOutstandingTasks() {
		go tm.forwardTasks(lim, tm.newBacklogTaskRetrier())
	}

	if normal, ok := tm.partition.(*tqid.NormalPartition); ok { // always true here, sticky has nil tm.fwdr
		degree := tm.config.ForwarderMaxChildrenPerNode()
		if parent, err := normal.ParentPartition(degree); err == nil {
			for range tm.config.ForwarderMaxOutstandingPolls() {
				go tm.forwardPolls(tm.tqCtx, 0, pollForwarderPriority, parentPollForwarder, parent)
			}
		}
	}
}

func (tm *priTaskMatcher) Stop() {
	tm.data.Stop()

	tm.priorityBacklogForwarders.Sync(nil, nil)

	// When we're stopping, sync tasks and pollers will be cancelled by tqCtx being canceled.
	// Backlog tasks held in this matcher will be dropped. That's okay if we're stopping the
	// whole partition, or for tasks that came from this partition's readers. The exception is
	// backlog tasks that were redirected from another versioned queue (or the default). To
	// handle those, the caller of Stop should also call ReprocessRedirectedTasksAfterStop
	// when applicable.
}

func (tm *priTaskMatcher) forwardTasks(lim quotas.RateLimiter, retrier backoff.Retrier) {
	ctxs := []context.Context{tm.tqCtx}
	poller := waitingPoller{taskForwarderType: parentTaskForwarder}
	skipLimiter := false
	var err error
	for {
		if !skipLimiter && lim.Wait(tm.tqCtx) != nil {
			return
		}

		res := tm.data.EnqueuePollerAndWait(ctxs, &poller)
		if res.ctxErr != nil {
			return // task queue closing
		}
		if !softassert.That(tm.logger, res.task != nil, "expected a task from match") {
			continue
		}

		skipLimiter, err = tm.forwardTask(res.task)

		// backoff on resource exhausted errors
		if common.IsResourceExhausted(err) {
			util.InterruptibleSleep(tm.tqCtx, retrier.NextBackOff(err))
		} else {
			retrier.Reset()
		}
	}
}

func (tm *priTaskMatcher) forwardTask(task *internalTask) (bool, error) {
	var ctx context.Context
	var cancel context.CancelFunc
	if task.forwardCtx != nil {
		// Use sync match context if we have it (for deadline, headers, etc.)
		// TODO(pri): does it make sense to subtract 1s from the context deadline here?
		// Also arrange for this to be canceled on tqCtx closing.
		ctx, cancel = context.WithCancel(task.forwardCtx)
		stop := context.AfterFunc(tm.tqCtx, cancel)
		defer cancel()
		defer stop()
	} else {
		// Task is from local backlog.

		// Before we forward, ask task validator. This will happen every BacklogTaskForwardTimeout
		// to the head of the backlog, which is what taskValidator expects.
		maybeValid := tm.validator.maybeValidate(task.event.AllocatedTaskInfo, tm.fwdr.partition.TaskType())
		if !maybeValid {
			// consider this task expired while processing.
			task.finish(getDroppedTaskExpiryReason(task))

			// Stay alive as long as we're invalidating tasks
			tm.markAlive()

			return true, nil
		}

		// Add a timeout for forwarding.
		// Note that this does not block local match of other local backlog tasks.
		ctx, cancel = context.WithTimeout(tm.tqCtx, tm.config.BacklogTaskForwardTimeout())
		defer cancel()
	}

	// Flow control Check was done on this partition when the task matched the forwarder. The
	// parent does Reserve and Commit (if it dispatches the task), and returns hints so we can
	// update our cache. If forwarding fails, we return our check tokens.
	// TODO(fc): for query and nexus tasks, ForwardQueryTask/ForwardNexusTask should return hints
	// from the trailer (and DispatchQueryTask/DispatchNexusTask on the parent should send them),
	// and we should apply them here, as for workflow/activity tasks.
	if task.isQuery() {
		res, err := tm.fwdr.ForwardQueryTask(ctx, task)
		task.finishForward(res, err)
		return false, err
	}

	if task.isNexus() {
		res, err := tm.fwdr.ForwardNexusTask(ctx, task)
		task.finishForward(res, err)
		return false, err
	}

	// normal wf/activity task
	hints, err := tm.fwdr.ForwardTask(ctx, task)
	// apply hints before rollback, so we don't return a check token on top of fresh state
	task.fcTx.ApplyHints(hints)
	task.finishForward(nil, err)

	return false, err
}

func (tm *priTaskMatcher) takeValidatorBatch(ctxs []context.Context, n int) ([]*internalTask, error) {
	res := tm.data.EnqueuePollerAndWait(ctxs, &waitingPoller{taskForwarderType: validatorTaskForwarder})
	if res.ctxErr != nil {
		return nil, res.ctxErr
	}
	tasks := []*internalTask{res.task}
	for len(tasks) < n {
		more := tm.data.MatchPollerImmediately(&waitingPoller{taskForwarderType: validatorTaskForwarder})
		if more == nil || more.task == nil {
			break
		}
		tasks = append(tasks, more.task)
	}
	return tasks, nil
}

func (tm *priTaskMatcher) validateTasks(retrier backoff.Retrier) {
	ctxs := []context.Context{tm.tqCtx}
	for {
		// Avoid evicting validation history because a batch exceeds the cache capacity.
		n := min(taskValidatorCacheMaxSize, max(1, tm.config.ValidatorBatchSize()))
		tasks, err := tm.takeValidatorBatch(ctxs, n)
		if err != nil {
			return // task queue closing
		}
		if len(tasks) == 0 {
			continue
		}

		var anyInvalid atomic.Bool
		var wg sync.WaitGroup
		for _, task := range tasks {
			if !softassert.That(tm.logger, task.forwardCtx == nil, "expected non-forwarded task") ||
				!softassert.That(tm.logger, !task.isSyncMatchTask(), "expected non-sync match task") ||
				!softassert.That(tm.logger, task.source == enumsspb.TASK_SOURCE_DB_BACKLOG, "expected backlog task") {
				continue
			}
			wg.Go(func() {
				maybeValid := tm.validator == nil || tm.validator.maybeValidate(task.event.AllocatedTaskInfo, tm.partition.TaskType())
				if !maybeValid {
					// We found an invalid one, complete it and go back for another batch immediately.
					task.finish(getDroppedTaskExpiryReason(task))

					// Stay alive as long as we're invalidating tasks
					tm.markAlive()
					anyInvalid.Store(true)
				} else {
					// Task was valid, put it back and slow down checking if the whole batch is valid.
					task.finish(errReprocessTask)
				}
			})
		}
		wg.Wait()

		if anyInvalid.Load() {
			retrier.Reset()
			continue
		}
		// retrier's max interval is BacklogTaskForwardTimeout, so for just valid tasks,
		// this loop will essentially be limited to that interval.
		_ = util.InterruptibleSleep(tm.tqCtx, retrier.NextBackOff(nil))
	}
}

// sessionWorkerQueueDrainResult is how a session worker queue drain ended.
type sessionWorkerQueueDrainResult int

const (
	// sessionWorkerQueueDrainResultDrained: the backlog is empty.
	sessionWorkerQueueDrainResultDrained sessionWorkerQueueDrainResult = iota
	// sessionWorkerQueueDrainResultStopped: the drain gave up early, and the queue takes tasks again.
	sessionWorkerQueueDrainResultStopped
	// sessionWorkerQueueDrainResultInterrupted: the queue closed part-way, so the drain resumes when it is loaded again.
	sessionWorkerQueueDrainResultInterrupted
)

// drainSessionWorkerQueue unbinds each backlog task's workflow from this dead worker in History and drops the task. It
// calls done once the backlog is empty, the queue closes, or the drain stops early because History will not release a
// workflow here (see unbindStopsDrain) or the drain rate is 0.
func (tm *priTaskMatcher) drainSessionWorkerQueue(
	unbind func(context.Context, *persistencespb.AllocatedTaskInfo) error,
	isDrained func() bool,
	done func(sessionWorkerQueueDrainResult),
) {
	retrier := tm.newBacklogTaskRetrier()
	lim := quotas.NewDefaultOutgoingRateLimiter(tm.config.SessionWorkerQueueDrainMaxRatePerSecond)
	for {
		// A draining queue has no pollers and refuses new tasks, so it would otherwise be unloaded as idle.
		tm.markAlive()
		if lim.Wait(tm.tqCtx) != nil {
			if tm.tqCtx.Err() != nil {
				done(sessionWorkerQueueDrainResultInterrupted)
			} else {
				done(sessionWorkerQueueDrainResultStopped)
			}
			return
		}
		// Wake up periodically without a task to check whether the backlog is empty.
		waitCtx, cancel := context.WithTimeout(tm.tqCtx, time.Second)
		res := tm.data.EnqueuePollerAndWait([]context.Context{tm.tqCtx, waitCtx}, &waitingPoller{taskForwarderType: sessionWorkerQueueDrainTaskForwarder})
		cancel()
		if res.ctxErr != nil {
			if res.ctxErrIdx == 0 {
				done(sessionWorkerQueueDrainResultInterrupted)
				return
			}
			if isDrained() {
				done(sessionWorkerQueueDrainResultDrained)
				return
			}
			continue
		}

		task := res.task
		err := unbind(tm.tqCtx, task.event.AllocatedTaskInfo)
		switch {
		case unbindDropsTask(err):
			task.finish(dropReasonSessionWorkerQueueDraining)
			retrier.Reset()
		case unbindStopsDrain(err):
			// Retrying would not change History's answer, and the drain keeps the partition loaded, so it would retry
			// indefinitely. Keep the task and stop; the queue takes tasks again.
			task.finish(err)
			done(sessionWorkerQueueDrainResultStopped)
			return
		default:
			// The task reader retries transient errors in memory and re-spools the task on other errors.
			task.finish(err)
			_ = util.InterruptibleSleep(tm.tqCtx, retrier.NextBackOff(err))
		}
	}
}

// unbindDropsTask reports whether a drained task can be dropped after History's answer: History moved the workflow's
// tasks to the normal queue, or the workflow or its namespace is gone.
func unbindDropsTask(err error) bool {
	_, namespaceGone := errors.AsType[*serviceerror.NamespaceNotFound](err)
	return err == nil || common.IsNotFoundError(err) || namespaceGone
}

// unbindStopsDrain reports whether History will not release the task's workflow here: this cluster is standby for it.
func unbindStopsDrain(err error) bool {
	_, notActive := errors.AsType[*serviceerror.NamespaceNotActive](err)
	return notActive
}

func (tm *priTaskMatcher) forwardPolls(
	ctx context.Context,
	targetPriority, effectivePriority priorityKey,
	ft pollForwarderType,
	target *tqid.NormalPartition,
) {
	policy := backoff.NewExponentialRetryPolicy(time.Second).
		WithMaximumInterval(tm.config.ForwardPollRetryMaxInterval()).
		WithExpirationInterval(backoff.NoInterval)
	retrier := backoff.NewRetrier(policy, clock.NewRealTimeSource())
	forwarderTask := newPollForwarderTask(effectivePriority, ft)
	ctxs := []context.Context{ctx} // ctx should be equal to or child of tm.tqCtx
	for ctx.Err() == nil {
		if ft == priorityBacklogPollForwarder && !tm.config.PriorityBacklogForwarding() {
			// if this feature has been disabled, just wait
			_ = util.InterruptibleSleep(ctx, time.Minute)
			continue
		}

		res := tm.data.EnqueueTaskAndWait(ctxs, forwarderTask)
		if res.ctxErr != nil {
			return // task queue closing
		}
		if !softassert.That(tm.logger, res.poller != nil, "expected a poller from match") {
			continue
		}

		poller := res.poller
		meta := poller.pollMetadata
		if ft == priorityBacklogPollForwarder {
			// This is a forwarder for high-priority backlog on another partition. Override the min
			// priority so we get only that backlog and not any other tasks.
			pmCopy := *meta
			pmCopy.conditions = &matchingservice.PollConditions{
				MinPriority: int32(targetPriority),
				NoWait:      true,
			}
			meta = &pmCopy
		}
		// We need to use the real source poller context since it has the poller id and
		// identity, plus the right deadline. But we also want to cancel this if our ctx
		// closes, so use AfterFunc to join them.
		callCtx, cancel := context.WithCancel(poller.forwardCtx)
		stop := context.AfterFunc(ctx, cancel)
		task, err := ForwardPollWithTarget(callCtx, meta, tm.client, tm.partition, target)
		cancel()
		_ = stop()
		if err == nil {
			tm.data.FinishMatchAfterPollForward(poller, task)
			retrier.Reset()
			if ft == priorityBacklogPollForwarder {
				metrics.PriorityBacklogForwardedPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
			}
		} else if ft == priorityBacklogPollForwarder && errors.Is(err, errNoTasks) {
			// There are no tasks of the priority we're looking for on the target. This goroutine
			// will probably get canceled as soon as ephemeral data updates. In the meantime, wait.
			// Re-enqueue but don't disable other forwarders for this poll.
			tm.data.ReenqueuePollerIfNotMatched(poller)
			// 4× to allow for a few rounds plus propagation.
			interval := cmp.Or(tm.config.EphemeralDataUpdateInterval(), time.Minute)
			_ = util.InterruptibleSleep(ctx, 4*interval)
		} else if common.IsResourceExhausted(err) {
			// Rate limited: re-enqueue with forwarding still enabled so it retries.
			tm.data.ReenqueuePollerIfNotMatched(poller)
			_ = util.InterruptibleSleep(ctx, retrier.NextBackOff(err))
		} else {
			// Re-enqueue to let it match again, if it hasn't gotten a context timeout already.
			poller.forwardCtx = nil // disable forwarding next time
			tm.data.ReenqueuePollerIfNotMatched(poller)
		}
	}
}

// Offer offers a task to a potential consumer (poller)
// If the task is successfully matched with a consumer, this
// method will return true and no error. If the task is matched
// but consumer returned error, then this method will return
// true and error message. This method should not be used for query
// task. This method should ONLY be used for sync match.
//
// When a local poller is not available and forwarding to a parent
// task queue partition is possible, this method will attempt forwarding
// to the parent partition.
//
// Cases when this method will block:
//
// Ratelimit:
// When a ratelimit token is not available, this method might block
// waiting for a token until the provided context timeout. Rate limits are
// not enforced for forwarded tasks from child partition.
//
// Forwarded tasks that originated from db backlog:
// When this method is called with a task that is forwarded from a
// remote partition and if (1) this task queue is root (2) task
// was from db backlog - this method will block until context timeout
// trying to match with a poller. The caller is expected to set the
// correct context timeout.
//
// returns error when:
//   - ratelimit is exceeded (does not apply to query task)
//   - context deadline is exceeded
//   - task is matched and consumer returns error in response channel
//
// The returned bool reports whether the task was forwarded to another partition, regardless of
// whether it matched there.
func (tm *priTaskMatcher) Offer(ctx context.Context, task *internalTask) (syncMatchOutcome, bool, error) {
	finish := func() (syncMatchOutcome, bool, error) {
		res, ok := task.getResponse()
		if !softassert.That(tm.logger, ok, "expected a sync match task") {
			return syncMatchUnspecified, false, nil
		}
		if res.forwarded {
			if res.forwardErr == nil {
				// task was remotely sync matched on the parent partition
				tm.emitDispatchLatency(task, true)
				return syncMatchSuccess, true, nil
			}
			return syncMatchNoPoller, true, nil // forward error, give up here
		}
		// TODO(pri): can we just always do this on the parent and simplify this to:
		// if res.startErr == nil { tm.emitDispatchLatency(task, task.isForwarded) }
		// and get rid of the call above so there's only one?
		if res.startErr == nil && !task.isForwarded() {
			tm.emitDispatchLatency(task, false)
		}
		// A dropped task is reported as a successful match so that it isn't spooled, and the
		// caller records it as added (or, if it's a forwarded backlog task, the child partition
		// completes it without a drop), so record the drop here.
		recordDroppedTask(tm.metricsHandler, res.dropReason)
		// TODO: when startErr is non-nil (e.g. busy workflow), the task was not actually
		// dispatched. This should return a failure outcome instead of syncMatchSuccess.
		return syncMatchSuccess, false, res.startErr
	}

	// Fast path if we have a waiting poller (or forwarder).
	// Forwarding happens here if we match with the task forwarding poller.
	task.forwardCtx = ctx
	outcome := tm.data.MatchTaskImmediately(task)
	switch outcome {
	case syncMatchSuccess:
		return finish()
	case syncMatchBacklogPresent:
		return outcome, false, nil
	default:
		// We only block if we are the root and the task is forwarded from a backlog.
		// Otherwise, stop here.
		if tm.isForwardingAllowed() ||
			task.source != enumsspb.TASK_SOURCE_DB_BACKLOG ||
			!task.isForwarded() {
			return outcome, false, nil
		}
	}

	res := tm.data.EnqueueTaskAndWait([]context.Context{ctx, tm.tqCtx}, task)
	if res.ctxErr != nil {
		return syncMatchNoPoller, false, res.ctxErr
	}
	if !softassert.That(tm.logger, res.poller != nil, "expeced poller from match") {
		return syncMatchNoPoller, false, nil
	}

	return finish()
}

func (tm *priTaskMatcher) syncOfferTask(
	ctx context.Context,
	task *internalTask,
	returnNoPollerErr bool,
) (any, error) {
	ctxs := []context.Context{ctx, tm.tqCtx}

	if returnNoPollerErr {
		if deadline, ok := ctx.Deadline(); ok && tm.fwdr == nil {
			// Reserving 1sec to customize the timeout error if user is querying a workflow
			// without having started the workers.
			noPollerDeadline := deadline.Add(-returnEmptyTaskTimeBudget)
			noPollerCtx, cancel := context.WithDeadline(context.Background(), noPollerDeadline)
			defer cancel()
			ctxs = append(ctxs, noPollerCtx)
		}
	}

	task.forwardCtx = ctx
again:
	res := tm.data.EnqueueTaskAndWait(ctxs, task)

	if res.ctxErr != nil {
		if res.ctxErrIdx == 2 {
			// Index 2 is the noPollerCtx. Only error if there has not been a recent poller.
			// Otherwise, let it wait for the remaining time hopping for a match, or ultimately
			// returning the default CDE error.
			if tm.data.TimeSinceLastPoll() > tm.config.QueryPollerUnavailableWindow() {
				return nil, errNoRecentPoller
			}
			ctxs = ctxs[:2] // remove noPollerCtx otherwise we'll fail immediately again
			goto again
		}
		return nil, res.ctxErr
	}
	if !softassert.That(tm.logger, res.poller != nil, "expected poller from match") {
		return nil, errInternalMatchError
	}
	response, ok := task.getResponse()
	if !softassert.That(tm.logger, ok, "expected a sync match task") {
		return nil, errInternalMatchError
	}
	// Note: if task was not forwarded, this will just be the zero value and nil.
	// That's intended: the query/nexus handler in matchingEngine will wait for the real
	// result separately.
	return response.forwardRes, response.forwardErr
}

// OfferQuery will either match task to local poller or will forward query task.
// Local match is always attempted before forwarding is attempted. If local match occurs
// response and error are both nil, if forwarding occurs then response or error is returned.
func (tm *priTaskMatcher) OfferQuery(ctx context.Context, task *internalTask) (*matchingservice.QueryWorkflowResponse, error) {
	res, err := tm.syncOfferTask(ctx, task, true)
	if res != nil { // note res may be non-nil "any" containing nil pointer
		return res.(*matchingservice.QueryWorkflowResponse), err // nolint:revive
	}
	return nil, err
}

// OfferNexusTask either matchs a task to a local poller or forwards it if no local pollers available.
// Local match is always attempted before forwarding. If local match occurs response and error are both nil, if
// forwarding occurs then response or error is returned.
func (tm *priTaskMatcher) OfferNexusTask(ctx context.Context, task *internalTask) (*matchingservice.DispatchNexusTaskResponse, error) {
	res, err := tm.syncOfferTask(ctx, task, false)
	if res != nil { // note res may be non-nil "any" containing nil pointer
		return res.(*matchingservice.DispatchNexusTaskResponse), err // nolint:revive
	}
	return nil, err
}

func (tm *priTaskMatcher) AddTask(task *internalTask) error {
	if !task.setRemoveFunc(func() { tm.data.RemoveTask(task) }) {
		return nil // handle race where task is evicted from reader before being added
	}
	return tm.data.EnqueueTaskNoWait(task)
}

func (tm *priTaskMatcher) emitDispatchLatency(task *internalTask, forwarded bool) {
	if tm.config.EmitTaskDispatchLatencyAtPoll() {
		return // metric will be emitted at poll response
	}
	if task.event.Data.CreateTime == nil {
		return // should not happen but for safety
	}

	metrics.TaskDispatchLatencyPerTaskQueue.With(tm.metricsHandler).Record(
		time.Since(timestamp.TimeValue(task.event.Data.CreateTime)),
		metrics.StringTag("source", task.source.String()),
		metrics.ForwardedTag(forwarded),
		metrics.MatchingTaskPriorityTag(task.getPriority().GetPriorityKey()),
	)
}

// Poll blocks until a task is found or context deadline is exceeded
// On success, the returned task could be a query task or a regular task
// Returns errNoTasks when context deadline is exceeded
func (tm *priTaskMatcher) Poll(ctx context.Context, pollMetadata *pollMetadata) (*internalTask, error) {
	// Assuming that session acquisition (ie for the very first time) via a WFT only. Might change this in the future.
	if tm.partition.Kind() == enumspb.TASK_QUEUE_KIND_STICKY &&
		tm.partition.TaskType() == enumspb.TASK_QUEUE_TYPE_WORKFLOW &&
		pollMetadata.sessionOptions.GetSingleSession() != nil {
		return tm.pollForSingleSessionWorker(ctx, pollMetadata)
	}
	return tm.poll(ctx, pollMetadata, false)
}

func (tm *priTaskMatcher) pollForSingleSessionWorker(ctx context.Context, pollMetadata *pollMetadata) (*internalTask, error) {
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(tm.tqCtx, cancel)
	defer stop()
	if err := tm.tqCtx.Err(); err != nil {
		return nil, err
	}
	ctx = callCtx

	shouldAcquire, err := tm.beginSingleSessionAcquisition(ctx, pollMetadata.conditions.GetNoWait())
	if err != nil {
		return nil, err
	}
	if !shouldAcquire {
		return tm.poll(ctx, pollMetadata, false)
	}

	// TODO(Shivam): Reconcile uncertain starts after errors, cancellation, or timeouts
	// before allowing another acquisition. Failure handling is deferred for now.
	defer tm.finishSingleSessionAcquisition()
	acquisitionMetadata := *pollMetadata
	acquisitionMetadata.singleSessionAcquisitionInProgress = true
	// This poll, with stable identity set, now has the opportunity to be forwarded to the normal task queue for matching with a task.
	// Once matched, no more polls with a stable identity are forwarded to the normal task queue.
	task, err := ForwardPollWithTarget(ctx, &acquisitionMetadata, tm.client, tm.partition, tm.partition.TaskQueue().RootPartition())
	if err != nil {
		return nil, err
	}
	if err := tm.assignExclusiveWorker(task.workflowExecution().GetWorkflowId()); err != nil {
		// The worker is only handed a workflow persisted as its assignment. History started this task, so it times out
		// and its retry, added to this queue, assigns the worker to the workflow unless the worker acquired another.
		tm.logger.Warn("Failed to persist the exclusive worker assignment; dropping the acquired workflow task",
			tag.Error(err))
		return nil, err
	}
	return task, nil
}

func (tm *priTaskMatcher) beginSingleSessionAcquisition(ctx context.Context, noWait bool) (bool, error) {
	// The main idea here is to have a sequential allowance of pollers that are polling with the
	// same stable identity so that we do not have multiple pollers with the same identity acquiring tasks
	// from different workflows at the same time.
	if tm.partition.TaskQueue().Name() == "" {
		return false, serviceerror.NewInvalidArgument("single-session workflow polls require a normal task queue name")
	}
	tm.singleSessionAcquisitionMutex.Lock()
	defer tm.singleSessionAcquisitionMutex.Unlock()

	for {
		if tm.exclusiveWorkerWorkflowID() != "" {
			// An exclusive worker has already acquired the workflow that is on this sticky task queue.
			// No new acquisitions are allowed and this poller should only poll the sticky task queue.
			return false, nil
		}
		if ctx.Err() != nil {
			return false, errNoTasks
		}
		if !tm.singleSessionAcquisitionInProgress {
			break
		}
		if noWait {
			return false, errNoTasks
		}
		tm.markAlive()
		if tm.singleSessionAcquisitionCV == nil {
			tm.singleSessionAcquisitionCV = locks.NewConditionVariable(&tm.singleSessionAcquisitionMutex)
		}
		// This poller shall wait until a previous poller completes its acquisition or returns with an empty poll.
		// Note: Calling Wait here shall release singleSessionAcquisitionMutex so that some other poller can enter
		// this method
		tm.singleSessionAcquisitionCV.Wait(ctx.Done())
	}
	tm.singleSessionAcquisitionInProgress = true
	return true, nil
}

func (tm *priTaskMatcher) finishSingleSessionAcquisition() {
	tm.singleSessionAcquisitionMutex.Lock()
	defer tm.singleSessionAcquisitionMutex.Unlock()
	tm.singleSessionAcquisitionInProgress = false
	if tm.singleSessionAcquisitionCV != nil {
		// Wake up all pollers that are waiting for this acquisition to complete
		tm.singleSessionAcquisitionCV.Broadcast()
	}
}

// PollForQuery blocks until a *query* task is found or context deadline is exceeded
// Returns errNoTasks when context deadline is exceeded
func (tm *priTaskMatcher) PollForQuery(ctx context.Context, pollMetadata *pollMetadata) (*internalTask, error) {
	return tm.poll(ctx, pollMetadata, true)
}

func (tm *priTaskMatcher) ReprocessAllTasks() {
	tasks := tm.data.ReprocessTasks(func(task *internalTask) (shouldRemove bool) {
		// TODO(pri): do we have to reprocess _all_ backlog tasks or can we determine
		// somehow which are potentially redirected?
		return true
	})
	// ReprocessTasks will have woken sync tasks, but for backlog we also need to call finish.
	for _, task := range tasks {
		if !task.isSyncMatchTask() {
			task.finish(errReprocessTask)
		}
	}
}

// ReprocessRedirectedTasksAfterStop can be called after Stop to send back tasks that were
// redirected to this matcher from another backlog.
func (tm *priTaskMatcher) ReprocessRedirectedTasksAfterStop() {
	tasks := tm.data.ReprocessTasks(func(task *internalTask) (shouldRemove bool) {
		return task.redirectedFromBacklog
	})
	if len(tasks) > 0 {
		// we can do this async, don't need to block whatever wanted to unload
		go func() {
			for _, task := range tasks {
				// these should all be from backlog (not sync-match) but check again to be sure
				if !task.isSyncMatchTask() {
					task.finish(errReprocessTask)
				}
			}
		}()
	}
}

func (tm *priTaskMatcher) UpdateRemotePriorityBacklogs(backlogs remotePriorityBacklogSet) {
	if !tm.config.PriorityBacklogForwarding() {
		// if this feature is disabled, stop all forwarders
		backlogs = nil
	}

	// note that only sticky queues get here (for now).
	// we want to set up poll forwarders for these levels to send polls to normal partitions
	// if they have backlog at higher priority than our backlog.
	tm.priorityBacklogForwarders.Sync(backlogs, func(ctx context.Context, key remotePriorityBacklog) {
		// +1 to make it match only after local backlog tasks at that priority
		effectivePriority := effectivePriorityFactor*key.priority + 1
		target := tm.partition.TaskQueue().NormalPartition(int(key.partition))
		tm.forwardPolls(ctx, key.priority, effectivePriority, priorityBacklogPollForwarder, target)
	})
}

func (tm *priTaskMatcher) poll(
	ctx context.Context, pollMetadata *pollMetadata, queryOnly bool,
) (*internalTask, error) {
	start := time.Now()
	pollWasForwarded := false
	var priority int32
	pollResult := "failed"

	defer func() {
		// TODO(pri): can we consolidate all the metrics code below?
		if pollMetadata.forwardedFrom == "" {
			// Only recording for original polls (i.e. on child if forwarded)
			metrics.PollLatencyPerTaskQueue.With(tm.metricsHandler).Record(
				time.Since(start),
				metrics.ForwardedTag(pollWasForwarded),
				metrics.MatchingTaskPriorityTag(priority),
				metrics.PollResultTag(pollResult),
			)
		}
	}()

	poller := &waitingPoller{
		startTime:    start,
		queryOnly:    queryOnly,
		forwardCtx:   ctx,
		pollMetadata: pollMetadata,
	}

	if pollMetadata.sessionOptions.GetSingleSession() != nil &&
		(pollMetadata.conditions.GetNoWait() || tm.partition.Kind() == enumspb.TASK_QUEUE_KIND_STICKY) {
		// Only an acquisition owner may forward. NoWait cannot await an asynchronous forward. In other words,
		// if the poller is not the acquisition owner, it will not forward the poll, preventing multiple pollers
		// from acquiring different workflow tasks at the same time for the same stable identity.
		poller.forwardCtx = nil
	}

	var res *matchResult
	if pollMetadata.conditions.GetNoWait() {
		res = tm.data.MatchPollerImmediately(poller)
	} else {
		ctxs := []context.Context{ctx, tm.tqCtx}
		res = tm.data.EnqueuePollerAndWait(ctxs, poller)
	}

	if res == nil {
		pollResult = "timeout"
		return nil, errNoTasks // only possible for MatchPollerImmediately
	} else if res.ctxErr != nil {
		if res.ctxErrIdx == 0 {
			metrics.PollTimeoutPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
		}
		pollResult = "timeout"
		return nil, errNoTasks
	}

	if !softassert.That(tm.logger, res.task != nil, "expected task from match") {
		return nil, errInternalMatchError
	}

	task := res.task
	pollWasForwarded = task.isStarted() // true if this poll was forwarded _from_ this matcher
	priority = task.getPriority().GetPriorityKey()
	pollResult = "dispatch"

	if !pollWasForwarded {
		// Only record these metrics on the parent for forwarded polls
		// The task may still fail to start or be dropped, so poll_success is recorded by
		// internalTask.finish once the dispatch succeeds.
		task.pollSuccessMatcher = tm
		tm.emitForwardedSourceStats(task.isForwarded(), pollMetadata.forwardedFrom)
	}

	return task, nil
}

// recordPollSuccess is called by internalTask.finish when a task this matcher handed to a poller
// was dispatched successfully.
func (tm *priTaskMatcher) recordPollSuccess(task *internalTask) {
	// A task never sat in a backlog if it came straight from history. Backlog tasks
	// forwarded from a child are sync-match tasks here but keep their DB_BACKLOG source.
	if task.isSyncMatchTask() && task.source == enumsspb.TASK_SOURCE_HISTORY {
		metrics.PollSuccessWithSyncPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
	}
	metrics.PollSuccessPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
}

func (tm *priTaskMatcher) HasWaitingPoller() bool {
	return tm.data.HasWaitingPoller()
}

func (tm *priTaskMatcher) isForwardingAllowed() bool {
	return tm.fwdr != nil
}

func (tm *priTaskMatcher) emitForwardedSourceStats(
	isTaskForwarded bool,
	pollForwardedSource string,
) {
	isPollForwarded := len(pollForwardedSource) > 0
	switch {
	case isTaskForwarded && isPollForwarded:
		metrics.RemoteToRemoteMatchPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
	case isTaskForwarded:
		metrics.RemoteToLocalMatchPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
	case isPollForwarded:
		metrics.LocalToRemoteMatchPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
	default:
		metrics.LocalToLocalMatchPerTaskQueueCounter.With(tm.metricsHandler).Record(1)
	}
}

func (p *waitingPoller) minPriority() priorityKey {
	if p.pollMetadata == nil || p.pollMetadata.conditions == nil {
		return 0
	}
	return priorityKey(p.pollMetadata.conditions.MinPriority)
}
