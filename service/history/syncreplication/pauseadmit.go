package syncreplication

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// pauseAdmit + fifoAdmit (TLA signals model; SURF-W-PAUSEADMIT).
//
// Without it, a continuous stream of replicated signals keeps moving the run's merged `signal` barrier to a newer
// transition while the workflow task that would deliver them is scheduled and held by that barrier. Each confirmation
// round then only releases the task if no new signal arrived within one RTT (probability ~e^(-λ·RTT)), so delivery is
// probabilistic and a sender can starve. The rule: a REPLICATED signal that finds the run's scheduled workflow task
// held by the signal barrier waits, before commit and without the workflow lock, in a per-workflow FIFO. It is
// admitted when that task is dispatched (RecordWorkflowTaskStarted) or the hold is released otherwise (async deadline,
// demotion, feature off), in arrival order and ahead of newer arrivals. The wait is bounded by the signal's own
// timeout; on expiry the signal is rejected before commit with ReplicationBusy (not written; safe to retry).
// Async signals (no barrier) never pause; a retry whose request id is already recorded bypasses the queue (dedupe).
//
// Global FIFO (requirement 2): EVERY replicated arrival takes a ticket and only the head of the queue is considered,
// so while anything is queued a new arrival waits behind it even if the pause has already lifted (e.g. the held
// workflow task is now in flight). An arrival that finds the queue empty and no pause is admitted at once.

// pausePoll bounds how long a waiter sleeps without a notification (covers async-deadline and demotion releases,
// which have no notification hook, and lost wake-ups on shard movement).
const pausePoll = 100 * time.Millisecond

type admitQueue struct {
	tickets []uint64
	changed chan struct{} // closed and replaced on every change
}

var admitQueues = struct {
	sync.Mutex
	next uint64
	m    map[string]*admitQueue
}{m: map[string]*admitQueue{}}

// admitKey: per cluster (in-process test clusters share this package), namespace and workflow id.
func admitKey(cluster, namespaceID, workflowID string) string {
	return cluster + "/" + namespaceID + "/" + workflowID
}

func admitEnqueue(k string) uint64 {
	admitQueues.Lock()
	defer admitQueues.Unlock()
	q := admitQueues.m[k]
	if q == nil {
		q = &admitQueue{changed: make(chan struct{})}
		admitQueues.m[k] = q
	}
	admitQueues.next++
	q.tickets = append(q.tickets, admitQueues.next)
	return admitQueues.next
}

// admitHead reports whether ticket is at the head of k's queue, and returns the channel closed on the next change.
func admitHead(k string, ticket uint64) (bool, <-chan struct{}) {
	admitQueues.Lock()
	defer admitQueues.Unlock()
	q := admitQueues.m[k]
	if q == nil {
		return false, nil
	}
	return len(q.tickets) > 0 && q.tickets[0] == ticket, q.changed
}

func admitRemove(k string, ticket uint64) {
	admitQueues.Lock()
	defer admitQueues.Unlock()
	q := admitQueues.m[k]
	if q == nil {
		return
	}
	for i, t := range q.tickets {
		if t == ticket {
			q.tickets = append(q.tickets[:i], q.tickets[i+1:]...)
			break
		}
	}
	close(q.changed)
	q.changed = make(chan struct{})
	if len(q.tickets) == 0 {
		delete(admitQueues.m, k)
	}
}

// NotifyAdmit wakes the pauseAdmit waiters of a workflow (the held workflow task may have been dispatched).
// Spurious wake-ups are harmless: waiters re-check under the workflow lock.
func NotifyAdmit(cluster, namespaceID, workflowID string) {
	admitQueues.Lock()
	defer admitQueues.Unlock()
	if q := admitQueues.m[admitKey(cluster, namespaceID, workflowID)]; q != nil {
		close(q.changed)
		q.changed = make(chan struct{})
	}
}

// AdmitQueueLen is the number of queued replicated signals of a workflow (tests, metrics).
func AdmitQueueLen(cluster, namespaceID, workflowID string) int {
	admitQueues.Lock()
	defer admitQueues.Unlock()
	if q := admitQueues.m[admitKey(cluster, namespaceID, workflowID)]; q != nil {
		return len(q.tickets)
	}
	return 0
}

// NewPauseBusyError is the pre-commit rejection of a replicated signal that was not admitted within its timeout.
// It is the typed SRV-ERR busy error (ResourceExhausted/BUSY_WORKFLOW + SyncReplicationBusyFailure detail), so
// IsBusyError recognizes it in-process and across RPCs (INV-SIG4-1: it used to be a bare ResourceExhausted that
// only a message match recognized).
func NewPauseBusyError() error {
	return serviceerrors.NewSyncReplicationBusy("the run's next workflow task is held waiting for the passive to confirm earlier replicated signals; this replicated signal was not admitted within its timeout and was NOT written, retry")
}

// PauseAdmit waits, before a replicated signal's transaction, until the signal may be admitted (pauseAdmit +
// fifoAdmit). It returns a release func the caller MUST call after its transaction (committed or not); the next
// queued signal is then considered. Returns NewPauseBusyError when the signal's timeout (or ctx) expires first.
// No-op (nil error, no-op release) for async/degraded signals, when the feature is off, and for dedupe retries.
func PauseAdmit(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	call *SignalCall,
	workflowID, runID, requestID string,
) (func(), error) {
	noop := func() {}
	if call == nil || call.Spec == nil || !shard.GetConfig().SyncReplicationSignalPauseAdmit(nsEntry.Name().String()) {
		return noop, nil
	}
	k := admitKey(shard.GetClusterMetadata().GetCurrentClusterName(), nsEntry.ID().String(), workflowID)
	ticket := admitEnqueue(k)
	release := func() { admitRemove(k, ticket) }
	deadline := time.Now().Add(call.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-50 * time.Millisecond)
	}
	waitedFrom := time.Now()
	paused := false
	for {
		head, changed := admitHead(k, ticket)
		if head {
			pause, dedupe, err := pauseCondition(ctx, shard, wcc, nsEntry, workflowID, runID, requestID)
			if err != nil {
				release()
				return noop, err
			}
			if dedupe || !pause {
				if paused {
					metrics.SyncReplicationSignalPauseLatency.With(shard.GetMetricsHandler()).Record(time.Since(waitedFrom),
						metrics.NamespaceTag(nsEntry.Name().String()))
					if err := fault(ctx, shard.GetClusterMetadata().GetCurrentClusterName(), SignalAdmitted, nsEntry.ID().String(), workflowID); err != nil {
						release()
						return noop, err
					}
				}
				return release, nil
			}
			if !paused {
				paused = true
				logDecision(shard.GetLogger(), decision{event: "signal.pause", key: definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID),
					purpose: commonsr.KeySignal, result: "paused", detail: "the run's next workflow task is held by the signal barrier"})
			}
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			release()
			metrics.SyncReplicationRejected.With(shard.GetMetricsHandler()).Record(1, metrics.NamespaceTag(nsEntry.Name().String()))
			logDecision(shard.GetLogger(), decision{event: "signal.outcome", key: definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID),
				purpose: commonsr.KeySignal, result: "busy", detail: "not admitted within the signal's timeout (pauseAdmit); not committed"})
			return noop, NewPauseBusyError()
		}
		select {
		case <-ctx.Done():
			release()
			return noop, NewPauseBusyError()
		case <-changed:
		case <-time.After(min(wait, pausePoll)):
		}
	}
}

// pauseCondition reads the run under its lock (released before returning): pause = the run's scheduled, not yet
// started workflow task is held by the signal barrier; dedupe = the request id is already recorded.
func pauseCondition(
	ctx context.Context,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	nsEntry *namespace.Namespace,
	workflowID, runID, requestID string,
) (pause bool, dedupe bool, err error) {
	if runID == "" {
		if runID, err = currentRunID(ctx, wcc, nsEntry.ID().String(), workflowID); err != nil || runID == "" {
			return false, false, err
		}
	}
	key := definition.NewWorkflowKey(nsEntry.ID().String(), workflowID, runID)
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityHigh)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return false, false, nil // the signal call reports it
		}
		return false, false, err
	}
	defer lease.GetReleaseFn()(nil)
	ms := lease.GetMutableState()
	if requestID != "" && ms.IsSignalRequested(requestID) {
		return false, true, nil
	}
	if !ms.IsWorkflowExecutionRunning() || !ms.HasPendingWorkflowTask() || ms.HasStartedWorkflowTask() {
		return false, false, nil
	}
	info := ms.GetExecutionInfo()
	b, ok := info.GetReplicationBarriers()[commonsr.KeySignal]
	if !ok {
		return false, false, nil
	}
	held := Unreleased(shard, ms.GetNamespaceEntry(), key, info, []Pending{{Key: commonsr.KeySignal, Barrier: b}}, shard.GetTimeSource().Now())
	return len(held) > 0, false, nil
}

// SURF-W-PAUSE-PERF: when a barrier of a workflow that has replicated signals waiting in its pauseAdmit FIFO is
// confirmed, re-drive the namespace's held tasks at once instead of waiting for the 1s-debounced namespace
// rescheduler. The held workflow task is then dispatched within milliseconds of confirmation, which is what admits
// the queue. Bounded: only workflows with waiters trigger it, and at most once per admitRescheduleMinGap per
// namespace. Uses the shared rescheduler's registered functions (reschedule.go is not modified).
const admitRescheduleMinGap = 25 * time.Millisecond

var admitReschedule = struct {
	sync.Mutex
	last map[string]time.Time
}{last: map[string]time.Time{}}

func rescheduleForAdmitWaiters(cluster, namespaceID, workflowID string) {
	if AdmitQueueLen(cluster, namespaceID, workflowID) == 0 {
		return
	}
	now := time.Now()
	admitReschedule.Lock()
	if last, ok := admitReschedule.last[namespaceID]; ok && now.Sub(last) < admitRescheduleMinGap {
		admitReschedule.Unlock()
		return
	}
	admitReschedule.last[namespaceID] = now
	admitReschedule.Unlock()
	rescheduler.mu.Lock()
	fns := make([]func(string), 0, len(rescheduler.fns))
	for _, fn := range rescheduler.fns {
		fns = append(fns, fn)
	}
	rescheduler.mu.Unlock()
	go func() {
		for _, fn := range fns {
			fn(namespaceID)
		}
	}()
}
