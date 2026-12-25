package matching

import (
	"context"
	"math"
	"sync"
	"time"
	"unsafe"

	"github.com/tidwall/btree"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/common/util"
)

const (
	maxPriorityLevels       = 60      // maximum value for priority levels (fits in a bitfield with a few bits reserved)
	effectivePriorityFactor = 10      // multiply priority level by this to leave room for intermediate levels
	pollForwarderPriority   = 1000000 // lower than any other priority. must be > maxPriorityLevels*effectivePriorityFactor.
)

type pollForwarderType int8

const (
	notPollForwarder pollForwarderType = iota
	parentPollForwarder
	priorityBacklogPollForwarder
)

// syncMatchOutcome describes the outcome of a sync match attempt.
type syncMatchOutcome int

const (
	// Default zero value; should not be used explicitly.
	syncMatchUnspecified syncMatchOutcome = iota
	// The task was sync-matched successfully.
	syncMatchSuccess
	// Sync match was not attempted because the backlog is too deep.
	syncMatchBacklogPresent
	// Sync match was attempted but no poller was available.
	syncMatchNoPoller
	// A poller was available but rate limiting blocked the match.
	syncMatchRateLimited
	// A poller was available but all tasks were blocked by concurrency limits.
	syncMatchConcurrencyLimited
)

type taskForwarderType int32

const (
	notTaskForwarder                     taskForwarderType = iota
	parentTaskForwarder                                    // forwards tasks to parent partition
	sessionWorkerQueueDrainTaskForwarder                   // moves a dead multi-session worker's backlog to the normal queue
	validatorTaskForwarder                                 // validates local backlog tasks
)

// maxTokens is the maximum number of tokens we might consume at a time for simpleLimiter. This
// is used to update ready times after a rate is changed from very low (or zero) to higher: we
// may have set a ready time far in the future and need to clip it to something reasonable so
// we can dispatch again.
//
// Currently we only use 1 token at a time.
const maxTokens = 1

// pollerList is an intrusive doubly-linked list of waiting pollers. Pollers are matched
// by walking from the head, so the list is kept in the order we want to match them:
// local pollers, parent forwarders, the session worker queue drainer, then validators. Within each type, earlier
// poll start times come first; ties retain insertion order.
//
// It's intrusive (next/prev live in waitingPoller) so there's no per-poller allocation
// and removal is O(1) given the poller.
type pollerList struct {
	logger     log.Logger
	head, tail *waitingPoller
	count      int
}

// comesBefore orders pollers by forwarder type, then by poll start time.
func (p *waitingPoller) comesBefore(other *waitingPoller) bool {
	if p.taskForwarderType != other.taskForwarderType {
		return p.taskForwarderType < other.taskForwarderType
	}
	return p.startTime.Before(other.startTime)
}

func (p *pollerList) Len() int {
	return p.count
}

func (p *pollerList) Add(poller *waitingPoller) {
	softassert.That(p.logger, !poller.queued, "adding poller that is already queued")
	poller.queued = true

	// Match order is head→tail: local pollers, parentTaskForwarder, then
	// validatorTaskForwarder. Locals must win over both. On child partitions
	// the task forwarder must take the head before the batch validator.
	at := p.tail
	for at != nil && poller.comesBefore(at) {
		at = at.prev
	}

	next := p.head
	if at != nil {
		next = at.next
		at.next = poller
	} else {
		p.head = poller
	}
	poller.prev, poller.next = at, next
	if next != nil {
		next.prev = poller
	} else {
		p.tail = poller
	}
	p.count++
}

func (p *pollerList) Remove(poller *waitingPoller) {
	softassert.That(p.logger, poller.queued, "removing poller that is not queued")
	if poller.prev != nil {
		poller.prev.next = poller.next
	} else {
		p.head = poller.next
	}
	if poller.next != nil {
		poller.next.prev = poller.prev
	} else {
		p.tail = poller.prev
	}
	poller.prev, poller.next = nil, nil
	poller.queued = false
	p.count--
}

// taskBTree is a priority-ordered collection of tasks backed by a B-tree.
type taskBTree struct {
	tree btree.BTreeG[*internalTask]

	// ages holds task create time for tasks from merged local backlogs (not forwarded).
	// note that matcherData may get tasks from multiple versioned backlogs due to
	// versioning redirection.
	ages backlogAgeTracker
}

func taskBTreeLess(a, b *internalTask) bool {
	if a.effectivePriority != b.effectivePriority {
		return a.effectivePriority < b.effectivePriority
	}
	afl := taskFairLevel(a)
	bfl := taskFairLevel(b)
	if afl != bfl {
		return afl.less(bfl)
	}
	// effectivePriority and fairLevel can tie: e.g. multiple query, nexus, or poll-forwarder
	// tasks all carry the zero fairLevel. The pointer is unique per live allocation (Go's heap
	// is non-moving), so it gives the comparator a strict total order. Without it btree.Set
	// would treat colliding tasks as one key and overwrite (losing a task), and btree.Delete
	// could not identify which task to remove. See TestTaskBTreeNeedsPointerTiebreaker.
	return uintptr(unsafe.Pointer(a)) < uintptr(unsafe.Pointer(b))
}

// taskFairLevel returns the fair level for a task, or the zero fairLevel for tasks with no
// event (query, nexus, and poll-forwarder tasks).
func taskFairLevel(task *internalTask) fairLevel {
	if task.event == nil {
		return fairLevel{}
	}
	return fairLevelFromAllocatedTask(task.event.AllocatedTaskInfo)
}

func newTaskBTree() taskBTree {
	return taskBTree{
		// NoLocks: matcherData does its own synchronization via matcherData.lock.
		tree: *btree.NewBTreeGOptions(taskBTreeLess, btree.Options{NoLocks: true}),
		ages: newBacklogAgeTracker(),
	}
}

func (b *taskBTree) Add(task *internalTask) {
	task.queued = true
	b.tree.Set(task)
	if task.source == enumsspb.TASK_SOURCE_DB_BACKLOG && task.forwardInfo == nil {
		b.ages.record(task.event.Data.CreateTime, 1)
	}
}

func (b *taskBTree) Remove(task *internalTask) {
	b.tree.Delete(task)
	task.queued = false
	if task.source == enumsspb.TASK_SOURCE_DB_BACKLOG && task.forwardInfo == nil {
		b.ages.record(task.event.Data.CreateTime, -1)
	}
}

func (b *taskBTree) Len() int {
	return b.tree.Len()
}

// ForEachTask calls pred on each non-forwarder task. If pred returns true, calls post
// and removes the task. pred and post must not call back into taskBTree.
func (b *taskBTree) ForEachTask(pred func(*internalTask) bool, post func(*internalTask)) {
	// Collect first, then delete: we must not mutate the tree mid-iteration.
	var toRemove []*internalTask
	b.tree.Scan(func(task *internalTask) bool {
		if !task.isPollForwarder() && pred(task) {
			toRemove = append(toRemove, task)
		}
		return true
	})
	for _, task := range toRemove {
		b.tree.Delete(task)
		task.queued = false
		if task.source == enumsspb.TASK_SOURCE_DB_BACKLOG && task.forwardInfo == nil {
			b.ages.record(task.event.Data.CreateTime, -1)
		}
		post(task)
	}
}

type matcherData struct {
	config     *taskQueueConfig
	logger     log.Logger
	timeSource clock.TimeSource
	canForward bool
	fcManager  *fcManager
	// onBlocked is called when a dispatch is blocked by flow control
	onBlocked func(syncMatchOutcome)

	lock sync.Mutex // covers everything below, and all fields in any waitableMatchResult

	reconsiderForwardTimer resettableTimer

	// waiting pollers and tasks
	// invariant: all pollers and tasks in these data structures have matchResult == nil and queued == true
	pollers pollerList
	tasks   taskBTree

	lastPoller time.Time // most recent poll start time

	stopped bool // if true, reject new tasks
}

// newMatcherData creates a new matcherData. onBlocked is called when a dispatch
// is blocked by a rate or concurrency limit.
func newMatcherData(
	config *taskQueueConfig,
	logger log.Logger,
	timeSource clock.TimeSource,
	canForward bool,
	fcManager *fcManager,
	onBlocked func(syncMatchOutcome),
) matcherData {
	return matcherData{
		config:     config,
		logger:     logger,
		timeSource: timeSource,
		canForward: canForward,
		fcManager:  fcManager,
		onBlocked:  onBlocked,
		pollers:    pollerList{logger: logger},
		tasks:      newTaskBTree(),
	}
}

func (d *matcherData) Stop() {
	d.lock.Lock()
	defer d.lock.Unlock()

	d.fcManager.CancelAllCallbacks(d)
	// CancelAllCallbacks isn't synchronous, so we may get a callback after it returns. But
	// OnReady checks d.stopped, so the callback will be a safe no-op.
	d.stopped = true
}

func (d *matcherData) EnqueueTaskNoWait(task *internalTask) error {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return errMatcherStopped
	}

	task.initMatch(d)
	_ = task.updateLimitersFromConfig(d.fcManager)
	d.tasks.Add(task)
	d.findAndWakeMatches()
	return nil
}

func (d *matcherData) RemoveTask(task *internalTask) {
	d.lock.Lock()
	defer d.lock.Unlock()

	if task.queued {
		d.tasks.Remove(task)
	}
}

func (d *matcherData) EnqueueTaskAndWait(ctxs []context.Context, task *internalTask) *matchResult {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return &matchResult{ctxErr: errMatcherStopped, ctxErrIdx: -1}
	}

	// add and look for match
	task.initMatch(d)
	_ = task.updateLimitersFromConfig(d.fcManager)
	d.tasks.Add(task)
	d.findAndWakeMatches()

	// if already matched, return
	if task.matchResult != nil {
		return task.matchResult
	}

	// arrange to wake up on context close
	for i, ctx := range ctxs {
		stop := context.AfterFunc(ctx, func() {
			d.lock.Lock()
			defer d.lock.Unlock()

			if task.matchResult == nil {
				d.tasks.Remove(task)
				task.wake(d.logger, &matchResult{ctxErr: ctx.Err(), ctxErrIdx: i})
			}
		})
		defer stop() // nolint:revive // there's only ever a small number of contexts
	}

	return task.waitForMatch()
}

func (d *matcherData) ReenqueuePollerIfNotMatched(poller *waitingPoller) {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return
	}

	if poller.matchResult == nil {
		d.pollers.Add(poller)
		d.findAndWakeMatches()
	}
}

func (d *matcherData) EnqueuePollerAndWait(ctxs []context.Context, poller *waitingPoller) *matchResult {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return &matchResult{ctxErr: errMatcherStopped, ctxErrIdx: -1}
	}

	// update this for timeSinceLastPoll
	d.lastPoller = util.MaxTime(d.lastPoller, poller.startTime)

	// add and look for match
	poller.initMatch(d)
	d.pollers.Add(poller)
	d.findAndWakeMatches()

	// if already matched, return
	if poller.matchResult != nil {
		return poller.matchResult
	}

	// arrange to wake up on context close
	for i, ctx := range ctxs {
		stop := context.AfterFunc(ctx, func() {
			d.lock.Lock()
			defer d.lock.Unlock()

			if poller.matchResult == nil {
				// if poll was being forwarded, it would be absent from the queue even
				// though matchResult == nil
				if poller.queued {
					d.pollers.Remove(poller)
				}
				poller.wake(d.logger, &matchResult{ctxErr: ctx.Err(), ctxErrIdx: i})
			}
		})
		defer stop() // nolint:revive // there's only ever a small number of contexts
	}

	return poller.waitForMatch()
}

// MatchTaskImmediately attempts a non-blocking sync match.
func (d *matcherData) MatchTaskImmediately(task *internalTask) syncMatchOutcome {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return syncMatchNoPoller
	}

	if !d.isBacklogNegligible() {
		// To ensure better dispatch ordering, we block sync match when a significant backlog is present.
		// Note that this check does not make a noticeable difference for history tasks, as they do not wait for a
		// poller to become available. In presence of a backlog the chance of a poller being available when sync match
		// request comes is almost zero.
		// This check is mostly effective for the sync match requests that come from child partitions for spooled tasks.
		return syncMatchBacklogPresent
	}

	task.initMatch(d)
	_ = task.updateLimitersFromConfig(d.fcManager)
	d.tasks.Add(task)
	outcome := d.findAndWakeMatches()
	// don't wait, check if match() picked this one already
	if task.matchResult != nil {
		return syncMatchSuccess
	}
	d.tasks.Remove(task)
	return outcome
}

func (d *matcherData) MatchPollerImmediately(poller *waitingPoller) *matchResult {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return &matchResult{ctxErr: errMatcherStopped, ctxErrIdx: -1}
	}

	poller.initMatch(d)
	d.pollers.Add(poller)
	d.findAndWakeMatches()
	// don't wait, check if match() picked this one already
	if poller.matchResult != nil {
		return poller.matchResult
	}
	d.pollers.Remove(poller)
	return nil
}

// RefreshLimiters applies rate limit changes to tasks already in the matcher. Both the whole-queue
// and per-key limits can change without a user data change (e.g. when the partition count changes),
// so both are refreshed.
func (d *matcherData) RefreshLimiters() {
	d.lock.Lock()
	defer d.lock.Unlock()

	if d.stopped {
		return
	}

	wholeQueueLimit := d.fcManager.rateLimitManager.GetWholeQueueLimit()
	d.tasks.tree.Scan(func(task *internalTask) bool {
		if !task.isPollForwarder() {
			task.limiters = d.fcManager.updateLocalRateLimiter(task.limiters, wholeQueueLimit)
			task.limiters = d.fcManager.updateFairnessRateLimiter(task.limiters, task.getPriority())
		}
		return true
	})
	// Rebuild readiness registrations as matching rechecks the updated limiters.
	d.fcManager.CancelAllCallbacks(d)
	d.findAndWakeMatches()
}

func (d *matcherData) ReprocessTasks(pred func(*internalTask) bool) []*internalTask {
	d.lock.Lock()
	defer d.lock.Unlock()

	reprocess := make([]*internalTask, 0, d.tasks.Len())
	d.tasks.ForEachTask(
		pred,
		func(task *internalTask) {
			// for sync tasks: wake up waiters with a fake context error
			// for backlog tasks: the caller should call finish()
			task.wake(d.logger, &matchResult{ctxErr: errReprocessTask, ctxErrIdx: -1})
			reprocess = append(reprocess, task)
		},
	)
	return reprocess
}

// findMatch returns the highest-priority task+poller pair that is not rate-limited or
// concurrency-limited, or if none, a reason that some task was blocked by. (Different tasks
// may be blocked for different reasons.)
// call with lock held
// nolint:revive // will improve later
func (d *matcherData) findMatch(allowForwarding bool) (
	matchedTask *internalTask,
	matchedPoller *waitingPoller,
	blockedBy syncMatchOutcome,
) {
	// The previous match may have removed the last poller. Skip scanning the task queue.
	if d.pollers.head == nil {
		return nil, nil, syncMatchNoPoller
	}

	// default if no potential matches
	blockedBy = syncMatchNoPoller

	// TODO(fc): optimize this with different data structures
	ignorePriorityBelow := priorityKey(math.MinInt32)
	d.tasks.tree.Scan(func(task *internalTask) bool {
		if task.effectivePriority < ignorePriorityBelow {
			return true
		}
		// disallow normal poll forwarding when allowForwarding is false, but allow the
		// "priority backlog poll forwarders".
		if !allowForwarding && task.pollForwarderType == parentPollForwarder {
			return true
		}

		var poller *waitingPoller
		for poller = d.pollers.head; poller != nil; poller = poller.next {
			// Queries that are dispatched directly via matching do not call RecordWorkflowTaskStarted.
			// For single session workflows, this would mean that we are not attaching an exclusive worker to the workflow
			// on the history side in this code path.
			// Accepting one would mark the destination assigned in Matching without establishing History's
			// destination binding, so subsequent workflow tasks would not be routed to this session.
			// For now, we skip this. Queries should be seen here only when a user mixes single-session workers with
			// workers without sessions on the same task queue, which lets non-first tasks go to the normal queue.
			if task.isQuery() && poller.pollMetadata.isSingleSessionAcquisitionInProgress() {
				continue
			}
			// can't match cases:
			if poller.queryOnly && !task.isQuery() && !task.isPollForwarder() {
				// query-only poll only matches with query (but can match poll forwarder)
				continue
			} else if task.isPollForwarder() && poller.forwardCtx == nil {
				// poll forwarder only matches polls that have a forwardCtx
				continue
			} else if poller.taskForwarderType == parentTaskForwarder && !allowForwarding {
				// task forwarder only matches when forwarding is allowed
				continue
			} else if (poller.taskForwarderType == validatorTaskForwarder || poller.taskForwarderType == sessionWorkerQueueDrainTaskForwarder) &&
				task.forwardCtx != nil {
				// validator and drainer only match local backlog tasks
				continue
			} else if mp := poller.minPriority(); mp > 0 && task.effectivePriority > effectivePriorityFactor*mp {
				// Note the ">" above: "min" priority is a numeric max.
				// Also note: this condition will be false for draining tasks since we artifically boost
				// their priority above "1". that's inaccurate but it's just a temporary situation.
				continue
			}
			break // use this poller
		}
		if poller == nil {
			// no compatible poller for this task; keep scanning later tasks
			return true
		}

		// We have a possible match, check limiters. Note that fcManager.TaskReady sets
		// task.fcTx, so if we don't call it, we just ensure task.fcTx is nil.
		if task.isPollForwarder() ||
			poller.taskForwarderType == validatorTaskForwarder ||
			poller.taskForwarderType == sessionWorkerQueueDrainTaskForwarder {
			// Poll forwarders aren't real tasks: flow control applies to whatever task the
			// forwarded poll matches on the other partition. The validator and drainer don't
			// dispatch the task. Note that parentTaskForwarder is not exempt: forwarded tasks
			// are checked here, on the partition that forwards them.
			task.fcTx = nil
		} else if blockErr := d.fcManager.TaskReady(task, d); blockErr != nil {
			// set blockedBy to first blocked reason
			if blockedBy == syncMatchNoPoller {
				blockedBy = limiterErrorToSyncMatchOutcome(blockErr)
			}
			// ignore rest of this priority level, but allow lower priority.
			// TODO(fc): after per-task priority, remove this and allow any.
			ignorePriorityBelow = task.effectivePriority + 1
			return true
		}

		// no limiters apply, we can match
		matchedTask, matchedPoller, blockedBy = task, poller, syncMatchSuccess
		return false
	})

	return
}

// call with lock held
func (d *matcherData) allowForwarding() (allowForwarding bool) {
	// If there is a non-negligible backlog, we pause forwarding to make sure
	// root and leaf partitions are treated equally and can process their
	// backlog at the same rate. Stopping task forwarding, prevent poll
	// forwarding as well (in presence of a backlog). This ensures all partitions
	// receive polls and tasks at the same rate.
	//
	// Exception: we allow forward if this partition has not got any polls
	// recently. This is helpful when there are very few pollers and they
	// and they are all stuck in the wrong (root) partition. (Note that since
	// frontend balanced the number of pending pollers per partition this only
	// becomes an issue when the pollers are fewer than the partitions)
	//
	// If allowForwarding was false and changes to true due solely to the passage
	// of time, then we should ensure that match() is called again so that
	// pending tasks/polls can now be forwarded. When does that happen? if
	// isBacklogNegligible changes from false to true, or if we no longer have
	// recent polls.
	//
	// With time, backlog age gets larger, so isBacklogNegligible can go from
	// true to false and not the other way, so that's safe. But it is possible
	// that we no longer have recent polls. So we need to ensure that match() is
	// called again in that case, using reconsiderForwardTimer.
	if d.isBacklogNegligible() {
		d.reconsiderForwardTimer.unset()
		return true
	}
	delayToForwardingAllowed := d.config.MaxWaitForPollerBeforeFwd() - time.Since(d.lastPoller)
	d.reconsiderForwardTimer.set(d.timeSource, d.OnReady, delayToForwardingAllowed)
	return delayToForwardingAllowed <= 0
}

// findAndWakeMatches tries to match and wake all matches that are possible and not blocked.
// After matching as many as possible, it returns a possible reason why the next match didn't
// happen.
// call with lock held
func (d *matcherData) findAndWakeMatches() syncMatchOutcome {
	allowForwarding := d.canForward && d.allowForwarding()

	for {
		// find one match. findMatch does not return matches that are blocked by flow control.
		task, poller, blockedBy := d.findMatch(allowForwarding)
		if task == nil || poller == nil {
			if blockedBy != syncMatchNoPoller {
				d.onBlocked(blockedBy)
			}
			return blockedBy
		}

		// ready to signal match
		d.tasks.Remove(task)
		d.pollers.Remove(poller)

		res := &matchResult{task: task, poller: poller}
		task.wake(d.logger, res)
		// for poll forwarder: skip waking poller, forwarder will call finishMatchAfterPollForward
		if !task.isPollForwarder() {
			poller.wake(d.logger, res)
		}
		// TODO(pri): consider having task forwarding work the same way, with a half-match,
		// instead of full match and then pass forward result on response channel?
		// TODO(pri): maybe consider leaving tasks and polls in the heap while forwarding and
		// allow them to be matched locally while forwarded (and then cancel the forward)?
	}
}

// called from flow control; implements fc.ReadinessCallback
func (d *matcherData) OnReady() {
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.stopped {
		return
	}
	d.findAndWakeMatches()
}

func (d *matcherData) FinishMatchAfterPollForward(poller *waitingPoller, task *internalTask) {
	d.lock.Lock()
	defer d.lock.Unlock()

	if poller.matchResult == nil {
		poller.wake(d.logger, &matchResult{task: task, poller: poller})
	}
}

// isBacklogNegligible returns true if the age of the task backlog is less than the threshold.
// call with lock held.
func (d *matcherData) isBacklogNegligible() bool {
	t := d.tasks.ages.oldestTime()
	return t.IsZero() || time.Since(t) < d.config.BacklogNegligibleAge()
}

func (d *matcherData) TimeSinceLastPoll() time.Duration {
	d.lock.Lock()
	defer d.lock.Unlock()
	return time.Since(d.lastPoller)
}

// HasWaitingPoller returns if there's a normal (non forwarder)
// poller waiting for a task. This is intended mostly for use in
// testing to ensure test setup.
func (d *matcherData) HasWaitingPoller() bool {
	d.lock.Lock()
	defer d.lock.Unlock()
	for p := d.pollers.head; p != nil; p = p.next {
		if p.taskForwarderType == notTaskForwarder {
			return true
		}
	}
	return false
}

// waitable match result:

type waitableMatchResult struct {
	// these fields are under matcherData.lock even though they're embedded in other structs
	matchCond   sync.Cond
	matchResult *matchResult
}

func (w *waitableMatchResult) initMatch(d *matcherData) {
	w.matchCond.L = &d.lock
	w.matchResult = nil
}

// call with matcherData.lock held.
// w.matchResult must be nil (can't call wake twice).
// w must not be queued anymore. We don't assert that here: queued lives on the outer
// struct now, not w, and callers always Remove (which asserts it) before waking.
func (w *waitableMatchResult) wake(logger log.Logger, res *matchResult) {
	softassert.That(logger, w.matchResult == nil, "wake called twice")
	w.matchResult = res
	w.matchCond.Signal()
}

// call with matcherData.lock held
func (w *waitableMatchResult) waitForMatch() *matchResult {
	for w.matchResult == nil {
		w.matchCond.Wait()
	}
	return w.matchResult
}

// resettable timer:

type resettableTimer struct {
	timer clock.Timer // AfterFunc timer
}

// set sets rt to call f after delay. set to <= 0 stops the timer.
func (rt *resettableTimer) set(ts clock.TimeSource, f func(), delay time.Duration) {
	if delay <= 0 {
		rt.unset()
	} else if rt.timer == nil {
		rt.timer = ts.AfterFunc(delay, f)
	} else {
		rt.timer.Reset(delay)
	}
}

// unset stops the timer.
func (rt *resettableTimer) unset() {
	if rt.timer != nil {
		rt.timer.Stop()
		rt.timer = nil
	}
}
