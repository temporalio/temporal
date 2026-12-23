package fc

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/util"
)

const concurrencyBlockedRetention = time.Minute

var ErrConcurrencyBlocked = serviceerror.NewFailedPrecondition("blocked by concurrency limit")

type concurrencyState struct {
	limiterStateBase

	generation int64
	lastUsed   int32
	tokens     int32
	// tokensSeq is incremented whenever tokens is overwritten from a server hint. When we take
	// a token in check, we record the sequence number, so that in cancelCheck, we can avoid
	// returning a token if tokens has been superseded since check.
	tokensSeq int64
	// runID is the run id of the limiter execution, learned from responses. We pass it on
	// requests so the server can address the execution directly.
	runID string
	// invariant: {len(waiters) > 0} == {Wait goroutine is running} == {goroCancel != nil}
	// (for now, until we add suspension)
	goroCancel         context.CancelFunc
	waiterWakePriority wakePriority // wake priority in use by current call
	// The slots hint is the latest limiter state reported by the concurrency service, either
	// directly or passed on by another partition. Unlike tokens, it doesn't include Wait
	// responses, which are wake signals for this node only, or tokens taken locally since. This
	// is what we pass on to other partitions. slotsHint -1 means we have no hint to pass on.
	// TODO(fc): generation is not enough to really exclude stale hints, it only updates when
	// slots goes to zero. we could use a server-side "hintSeq" that has more granularity than
	// generation.
	slotsHintGeneration int64
	slotsHint           int32
}

func (r *Readiness) getConcurrencyLimiter(nsID namespace.ID, key string) *concurrencyState {
	return r.getShard(nsID).getConcurrencyLimiter(nsID, key)
}

func (rs *readinessShard) getConcurrencyLimiter(nsID namespace.ID, key string) *concurrencyState {
	rs.lock.Lock()
	defer rs.lock.Unlock()

	mapkey := nsID.String() + key
	if cs, ok := rs.concurrencyLimiters[mapkey]; ok {
		rs.pinLocked(cs)
		cs.lastUsed = rs.r.elapsedSeconds(rs.r.timeSource.Now())
		return cs
	}
	cs := &concurrencyState{
		limiterStateBase: limiterStateBase{rs: rs, pins: 1, mapKey: mapkey, namespaceLen: uint16(len(nsID)), limiterType: uint16(enumsspb.LIMITER_TYPE_CONCURRENCY)},
		// optimistically assume unknown limiter has one slot, so we call Reserve first.
		// we'll get the real number of slots as a hint.
		tokens:    1,
		lastUsed:  rs.r.elapsedSeconds(rs.r.timeSource.Now()),
		slotsHint: -1,
	}
	rs.concurrencyLimiters[mapkey] = cs
	rs.created++
	return cs
}

// check takes a check token if available. It returns the sequence of the token taken, to be
// passed to cancelCheck.
func (cs *concurrencyState) check(cb ReadinessCallback, pri wakePriority) (tokensSeq int64, err error) {
	err = cs.rs.update(cs, notifyAsync, func() error {
		if cs.tokens == 0 {
			cs.rs.addEdgeLocked(cs, cb, pri)
			return ErrConcurrencyBlocked
		}

		// remove in case it was present before
		cs.rs.removeEdgeLocked(cs, cb)
		// take one check token
		cs.tokens--
		tokensSeq = cs.tokensSeq
		return nil
	})
	return
}

func (cs *concurrencyState) cancelCheck(tokensSeq int64) {
	_ = cs.rs.update(cs, notifyAsync, func() error {
		if tokensSeq == cs.tokensSeq {
			// this could theoretically go over the limit but it doesn't matter here
			// because this is just a hint, the actual limit is enforced on the server side.
			cs.tokens++
		}
		return nil
	})
}

func (cs *concurrencyState) reserve(
	ctx context.Context,
	slotID string,
	owner *taskqueuespb.SlotOwner,
	configUpdate *taskqueuepb.ConcurrencyLimit,
	configUpdateVersion int64,
) error {
	// TODO(fc): consider doing this from history to make invalid tasks cheaper to invalidate
	req := &fcpb.ConcurrencyServiceBatchRequest{
		NamespaceId:         cs.namespaceID().String(),
		Key:                 cs.limiterKey(),
		RunId:               cs.getRunID(),
		ReserveSlots:        []string{slotID},
		ConfigUpdate:        configUpdate,
		ConfigUpdateVersion: configUpdateVersion,
	}
	if owner != nil {
		req.ReserveSlotOwners = []*taskqueuespb.SlotOwner{owner}
	}
	res, err := cs.rs.r.concurrencyServiceClient.Batch(ctx, req)
	if err != nil {
		return err
	}
	if len(res.GetReserveSuccess()) != 1 {
		return serviceerror.NewInternal("invalid concurrency batch response")
	}
	if !res.ReserveSuccess[0] {
		return serviceerrors.NewFlowControlBlocked()
	}
	return nil
}

func (cs *concurrencyState) commit(ctx context.Context, slotID string) error {
	res, err := cs.rs.r.concurrencyServiceClient.Batch(ctx, &fcpb.ConcurrencyServiceBatchRequest{
		NamespaceId: cs.namespaceID().String(),
		Key:         cs.limiterKey(),
		RunId:       cs.getRunID(),
		CommitSlots: []string{slotID},
	})
	if err != nil {
		return err
	}
	if len(res.GetCommitSuccess()) != 1 {
		return serviceerror.NewInternal("invalid concurrency batch response")
	}
	if !res.CommitSuccess[0] {
		return errCommitFailure
	}
	return nil
}

func (cs *concurrencyState) cancelReserve(ctx context.Context, slotID string) {
	// The poll context may already be canceled when rollback runs.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cs.rs.r.config.cancelReservationTimeout())
	cs.rs.lock.Lock()
	cs.pins++
	cs.rs.lock.Unlock()
	go func() {
		defer cs.unpin()
		defer cancel()
		// best-effort, and the BatchingClient reports limiter state from the response
		_, _ = cs.rs.r.concurrencyServiceClient.Batch(ctx, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId:            cs.namespaceID().String(),
			Key:                    cs.limiterKey(),
			RunId:                  cs.getRunID(),
			CancelReservationSlots: []string{slotID},
		})
	}()
}

// getRunID returns the cached limiter run id, or "" if unknown.
func (cs *concurrencyState) getRunID() string {
	cs.rs.lock.Lock()
	defer cs.rs.lock.Unlock()
	return cs.runID
}

// noteRunIDLocked records the limiter run id from a response. If the run changed (the limiter
// execution was recreated), generations of the old and new runs aren't comparable, so we
// forget our generation and accept the new run's state, and drop the slots hint from the old
// run.
func (cs *concurrencyState) noteRunIDLocked(runID string) {
	if runID == "" || runID == cs.runID {
		return
	}
	if cs.runID != "" {
		cs.generation = -1
		cs.slotsHint = -1
	}
	cs.runID = runID
}

// reportConcurrencySlotsHint is the BatchingClient's HintHandler. Callers of Batch hold pins on
// the limiter, so we don't need to create it if it's missing.
func (r *Readiness) reportConcurrencySlotsHint(namespaceID, key string, gen int64, slots int32, runID string) {
	rs := r.getShard(namespace.ID(namespaceID))
	rs.lock.Lock()
	cs := rs.concurrencyLimiters[namespaceID+key]
	rs.lock.Unlock()
	if cs != nil {
		cs.reportSlotsHint(gen, slots, runID, notifyAsync)
	}
}

// reportSlotsHint updates cached state from available slots reported by the concurrency
// service for run runID.
func (cs *concurrencyState) reportSlotsHint(gen int64, slots int32, runID string, mode notifyMode) {
	_ = cs.rs.update(cs, mode, func() error {
		cs.applySlotsHintLocked(gen, slots, runID)
		return nil
	})
}

// reportForwardedSlotsHint updates cached state from a slots hint passed on by another partition.
// We ignore hints from a run other than the one we know about: generations of different runs
// aren't comparable, and we can't tell which run is newer. (If theirs is newer, we'll learn
// about it from our own calls.) Hints without a run id are ignored for the same reason.
func (cs *concurrencyState) reportForwardedSlotsHint(gen int64, slots int32, runID string, mode notifyMode) {
	_ = cs.rs.update(cs, mode, func() error {
		if runID != "" && (cs.runID == "" || cs.runID == runID) {
			cs.applySlotsHintLocked(gen, slots, runID)
		}
		return nil
	})
}

func (cs *concurrencyState) applySlotsHintLocked(gen int64, slots int32, runID string) {
	cs.noteRunIDLocked(runID)
	if cs.updateTokensLocked(gen, slots) {
		cs.slotsHintGeneration = gen
		cs.slotsHint = slots
	}
}

// reportWaitResponse updates cached state from a Wait response. Wake tokens are a signal to
// this node only, so they don't update the slots hint that we pass on to other partitions.
func (cs *concurrencyState) reportWaitResponse(gen int64, wakeTokens int32, runID string, mode notifyMode) {
	_ = cs.rs.update(cs, mode, func() error {
		cs.noteRunIDLocked(runID)
		cs.updateTokensLocked(gen, wakeTokens)
		return nil
	})
}

// updateTokensLocked returns false if gen is older than our current state.
func (cs *concurrencyState) updateTokensLocked(gen int64, tokens int32) bool {
	if gen < cs.generation || tokens < 0 {
		return false
	}
	cs.generation = gen
	cs.tokens = tokens
	cs.tokensSeq++
	return true
}

// getSlotsHint returns the slots hint to pass on to other partitions, or nil if we don't have
// one.
func (cs *concurrencyState) getSlotsHint() *taskqueuespb.LimiterHint {
	cs.rs.lock.Lock()
	defer cs.rs.lock.Unlock()
	if cs.slotsHint < 0 {
		return nil
	}
	return &taskqueuespb.LimiterHint{
		LimiterType:        enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:                cs.limiterKey(),
		Generation:         cs.slotsHintGeneration,
		AvailableSlotsHint: cs.slotsHint,
		RunId:              cs.runID,
	}
}

func (cs *concurrencyState) syncLocked(rsu *readinessSyncUpdate) {
	// wake as many as we can. note that we do not take the tokens here, the waiter will do
	// that after it wakes up and calls check.
	rsu.wake(int(cs.tokens))

	haveWaiters := len(rsu.waiters) > 0

	// if we have an outstanding call but wake priority decreased, cancel it and start a new one
	if cs.goroCancel != nil && haveWaiters && betterWakePriority(rsu.waiters[0].pri, cs.waiterWakePriority) {
		cs.goroCancel()
		cs.goroCancel = nil
	}

	if (cs.goroCancel != nil) == haveWaiters {
		return
	}

	if !haveWaiters {
		cs.goroCancel()
		cs.goroCancel = nil
		return
	}

	ctx := headers.SetCallerInfo(context.Background(), headers.NewCallerInfo(
		cs.namespaceID().String(), // TODO(fc): use namespace name instead of id
		headers.CallerTypeBackgroundHigh,
		"",
	))
	ctx, cs.goroCancel = context.WithCancel(ctx)
	cs.waiterWakePriority = rsu.waiters[0].pri // set here so we have a not-stale value before callWait runs
	// Wait result will be reported back through reportWaitResponse
	cs.pins++
	go cs.callWait(ctx)
}

func (cs *concurrencyState) makeWaitRequest() *fcpb.ConcurrencyServiceWaitRequest {
	cs.rs.lock.Lock()
	defer cs.rs.lock.Unlock()

	waiters := cs.rs.fwd[cs]
	if len(waiters) == 0 {
		return nil
	}

	cs.waiterWakePriority = waiters[0].pri
	return &fcpb.ConcurrencyServiceWaitRequest{
		NamespaceId:         cs.namespaceID().String(),
		Key:                 cs.limiterKey(),
		RunId:               cs.runID,
		Generation:          cs.generation,
		WakePriority:        int64(cs.waiterWakePriority),
		RequestedWakeTokens: int32(len(waiters)),
	}
}

func (cs *concurrencyState) callWait(ctx context.Context) {
	defer cs.unpin()

	policy := backoff.NewExponentialRetryPolicy(time.Second).
		WithExpirationInterval(backoff.NoInterval).
		WithMaximumInterval(time.Minute)
	retrier := backoff.NewRetrier(policy, clock.NewRealTimeSource())

	for ctx.Err() == nil {
		req := cs.makeWaitRequest()
		if req == nil {
			// maybe race with canceling context
			_ = util.InterruptibleSleep(ctx, retrier.NextBackOff(nil))
			continue
		}
		res, err := cs.rs.r.concurrencyServiceClient.Wait(ctx, req)
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			// If the limiter doesn't exist yet, we'll get NotFound. Treat that as if we got
			// one token, so we'll allow a task through Check to Reserve, which will create it.
			res, err = &fcpb.ConcurrencyServiceWaitResponse{
				Generation: req.Generation,
				WakeTokens: 1,
			}, nil
		}
		if err != nil {
			_ = util.InterruptibleSleep(ctx, retrier.NextBackOff(err))
			continue
		}
		retrier.Reset()

		cs.reportWaitResponse(res.GetGeneration(), res.GetWakeTokens(), res.GetRunId(), notifySync)
		// note: If we have satisfied all our waiters, then ctx
		// will be canceled before we continue this loop.
	}
}

func (cs *concurrencyState) droppableLocked(params gcParameters) bool {
	// Subtract in int32 so recent ages remain valid across the seconds counter wrapping.
	age := cs.rs.r.elapsedSeconds(params.now) - cs.lastUsed
	return cs.tokens > 0 || time.Duration(age)*time.Second >= params.concurrencyRetention
}

func (cs *concurrencyState) unpin() {
	cs.rs.unpin(cs)
}
