package concurrency

import (
	"context"
	"hash/maphash"
	"sync"
	"time"

	"github.com/tidwall/btree"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/streambatcher"
)

type batchKey struct {
	namespaceID string
	key         string
}

type batchReq struct {
	ctx context.Context
	req *fcpb.ConcurrencyServiceBatchRequest
}

type chasmReq struct {
	items          []batchReq
	reserveTimeout time.Duration
	stagedWake     StagedWakeOptions
	getWakeLevel   func(wantTokens int32) (wakeUpTo int64, wakeAll bool)
}

// errStaleRun is returned (internally) when a limiter execution is closed. CHASM still lets us
// update or poll a closed execution, but a closed limiter shouldn't be used, so we treat it as
// missing and fall back to the current run or create a new one.
var errStaleRun = serviceerror.NewNotFound("limiter run is closed")

type batchRes struct {
	res *fcpb.ConcurrencyServiceBatchResponse
	err error
}

type waiterEntry struct {
	// Waiter priority
	wakePriority int64
	// Number of tokens represented by this entry, including multiplicity of multiple waiters
	// on one host. Note that the multiplicity only updates when the long-poll retries, once a
	// minute, so this may be somewhat out of date. But each waiter counts at least once here.
	tokens int32
}

type waiterEntries = btree.BTreeG[waiterEntry]

// number of shards in sharded map
const numWaiterShards = 16

// waiterShard holds the waiters for a subset of batchKeys, protected by its own lock. Each
// shard's lock also protects the waiterEntries btrees reachable from its map, since those
// btrees are created with NoLocks and are not otherwise safe for concurrent access.
type waiterShard struct {
	lock    sync.Mutex
	waiters map[batchKey]*waiterEntries
}

type Handler struct {
	fcpb.UnimplementedConcurrencyServiceServer

	logger         log.Logger
	longPollOpts   dynamicconfig.TypedPropertyFn[WaitLongPollOptions]
	reserveTimeout dynamicconfig.DurationPropertyFn
	stagedWake     dynamicconfig.TypedPropertyFn[StagedWakeOptions]
	waiterSeed     maphash.Seed

	batchers     *streambatcher.KeyedBatcher[batchKey, batchReq, batchRes]
	waiterShards [numWaiterShards]waiterShard
}

func NewHandler(
	logger log.Logger,
	dc *dynamicconfig.Collection,
) *Handler {
	h := &Handler{
		logger:         logger,
		longPollOpts:   WaitLongPoll.Get(dc),
		reserveTimeout: ReserveTimeout.Get(dc),
		stagedWake:     StagedWake.Get(dc),
		waiterSeed:     maphash.MakeSeed(),
	}
	for i := range h.waiterShards {
		h.waiterShards[i].waiters = make(map[batchKey]*waiterEntries)
	}
	h.batchers = streambatcher.NewKeyedBatcherWithPerItemResults(
		h.applyBatch,
		ServerBatcherOptions.Get(dc)(),
		clock.NewRealTimeSource(),
	)
	return h
}

func initFn(_ chasm.MutableContext, creq chasmReq) (*Component, error) {
	// For now (whole-queue limits), we should always have an initial config here.
	// For keyed limiters, this may be missing and set via api later.
	c := &Component{
		ConcurrencyState: &fcpb.ConcurrencyState{
			Config: &taskqueuepb.ConcurrencyLimit{
				ConcurrentTasks: initialLimit,
			},
		},
	}
	for _, it := range creq.items {
		c.updateConfig(it.req.GetConfigUpdate(), it.req.GetConfigUpdateVersion())
	}
	// if any tasks are allowed at all, then Wait on generation 0 should not block
	c.WakeAll = c.Config.ConcurrentTasks > 0
	return c, nil
}

func updateFn(c *Component, cctx chasm.MutableContext, creq chasmReq) ([]*fcpb.ConcurrencyServiceBatchResponse, error) {
	if !cctx.ExecutionInfo().CloseTime.IsZero() {
		return nil, errStaleRun
	}
	now := cctx.Now(c)

	// allocate new protos for responses
	ress := make([]*fcpb.ConcurrencyServiceBatchResponse, len(creq.items))
	for i := range ress {
		ress[i] = &fcpb.ConcurrencyServiceBatchResponse{}
	}

	prevStoredAvailable := c.availableSlots()
	prevEffectiveAvailable := c.effectiveAvailableSlots(now)

	// expire old reservations
	c.expire(now)

	// update config
	for _, it := range creq.items {
		c.updateConfig(it.req.GetConfigUpdate(), it.req.GetConfigUpdateVersion())
	}

	// apply releases
	for _, it := range creq.items {
		for _, slotID := range it.req.GetReleaseSlots() {
			c.release(slotID)
		}
	}

	// apply commits
	for i, it := range creq.items {
		for _, slotID := range it.req.GetCommitSlots() {
			success := c.commit(slotID)
			ress[i].CommitSuccess = append(ress[i].CommitSuccess, success)
		}
	}

	// apply cancels
	for _, it := range creq.items {
		for _, slotID := range it.req.GetCancelReservationSlots() {
			c.cancelReservation(slotID)
		}
	}

	// apply reserves
	for i, it := range creq.items {
		owners := it.req.GetReserveSlotOwners()
		for j, slotID := range it.req.GetReserveSlots() {
			var owner *taskqueuespb.SlotOwner
			if j < len(owners) && owners[j].GetOwner() != nil {
				owner = owners[j] // owners with nothing set are padding from client-side batching
			}
			success := c.reserve(slotID, owner, now, creq.reserveTimeout)
			ress[i].ReserveSuccess = append(ress[i].ReserveSuccess, success)
		}
	}

	// Increment generation if we took the last slot. Note that we check prevEffectiveAvailable
	// so that an expiration plus taking that expired slot increases generation.
	if c.availableSlots() == 0 && prevEffectiveAvailable > 0 {
		c.incrementGeneration()
	}

	// If we have additional available slots, then we can wake some waiters. Note that we only
	// wake on an _increase_ in available slots. If the number is the same or fewer, even if
	// positive, then the previous transaction's wakes (or the staged wake task started by
	// that) should handle those. If we just called doWake again here, we might push our task
	// out later before it got to run.
	//
	// Note that we can't do this in the same transaction that we increment generation in
	// (availableSlots can't be both 0 and > prevStoredAvailable).
	if c.availableSlots() > prevStoredAvailable {
		doWake(cctx, c, creq.stagedWake, creq.getWakeLevel)
	}

	// capture Generation after maybe having incremented
	availableSlots := c.availableSlots()
	for i := range creq.items {
		ress[i].Generation = c.Generation
		// TODO(fc): per-client hints instead of giving everyone the same one
		ress[i].AvailableSlotsHint = availableSlots
		ress[i].RunId = cctx.ExecutionKey().RunID
	}

	return ress, nil
}

func (h *Handler) applyBatch(
	key batchKey,
	items []batchReq,
) (retBatchRes []batchRes) {
	defer func() {
		if r := recover(); r != nil {
			// log, then fill results with an Internal error for each item
			h.logger.Error("panic in applyBatch", tag.Value(r))
			retBatchRes = makeBatchResults(len(items), nil, serviceerror.NewInternal("panic in applyBatch"))
		}
	}()

	runID := ""
	hasReserve := false
	canSpeculate := true
	for _, it := range items {
		// Callers that know the run id pass it. They should all agree; if not, we use the
		// first one and fall back to the current run if it's stale.
		if runID == "" {
			runID = it.req.GetRunId()
		}
		hasReserve = hasReserve || len(it.req.GetReserveSlots()) > 0
		// Commit and Release must be durable, Reserve and cancel may be speculative
		canSpeculate = canSpeculate && len(it.req.GetCommitSlots()) == 0 && len(it.req.GetReleaseSlots()) == 0
	}

	opts := make([]chasm.TransitionOption, 0, 3)
	if canSpeculate {
		opts = append(opts, chasm.WithSpeculative())
	}

	creq := chasmReq{
		items:          items,
		reserveTimeout: h.reserveTimeout(),
		stagedWake:     h.stagedWake(),
		getWakeLevel:   func(wantTokens int32) (int64, bool) { return h.getWakeLevel(key, wantTokens) },
	}

	batchCtx, cancel := contextutil.WithLatestDeadline(func(yield func(context.Context) bool) {
		for _, it := range items {
			if !yield(it.ctx) {
				return
			}
		}
	})
	defer cancel()

	executionKey := chasm.ExecutionKey{NamespaceID: key.namespaceID, BusinessID: key.key}

	if runID != "" {
		// We know the run id, so address that run directly: this avoids looking up the current
		// run (a persistence read under the current-execution lock). UpdateWithStartExecution
		// can't take a run id.
		ref := executionKey
		ref.RunID = runID
		ress, _, err := chasm.UpdateComponent(batchCtx, chasm.NewComponentRef[*Component](ref), updateFn, creq, opts...)
		if !common.IsNotFoundError(err) {
			return makeBatchResults(len(items), ress, err)
		}
		// the run is gone or closed: fall back to the current run
	}

	if hasReserve {
		// Update the current run, or start a new one if there is none or it's closed.
		opts = append(opts,
			chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
		)
		updateRes, err := chasm.UpdateWithStartExecution(batchCtx, executionKey, initFn, updateFn, creq, opts...)
		return makeBatchResults(len(items), updateRes.UpdateOutput, err)
	}

	// Only a reserve creates the limiter.
	ress, _, err := chasm.UpdateComponent(batchCtx, chasm.NewComponentRef[*Component](executionKey), updateFn, creq, opts...)
	if common.IsNotFoundError(err) {
		// Batch never returns NotFound: callers can then treat any error as retryable. (For
		// example, history's release task joins errors from several limiters, and NotFound
		// anywhere in the joined error would make it drop the whole task.)
		return makeBatchResults(len(items), missingLimiterResponses(items), nil)
	}
	return makeBatchResults(len(items), ress, err)
}

// missingLimiterResponses returns responses for a batch without reserves on a limiter that
// doesn't exist: commits fail, and releases and cancels are no-ops. The empty run id tells
// clients that the responses carry no limiter state.
func missingLimiterResponses(items []batchReq) []*fcpb.ConcurrencyServiceBatchResponse {
	ress := make([]*fcpb.ConcurrencyServiceBatchResponse, len(items))
	for i, it := range items {
		ress[i] = &fcpb.ConcurrencyServiceBatchResponse{
			CommitSuccess: make([]bool, len(it.req.GetCommitSlots())),
		}
	}
	return ress
}

func makeBatchResults(
	size int,
	ress []*fcpb.ConcurrencyServiceBatchResponse,
	err error,
) []batchRes {
	results := make([]batchRes, size)
	if err != nil {
		for i := range results {
			results[i].err = err
		}
	} else {
		for i := range results {
			if i < len(ress) {
				results[i].res = ress[i]
			}
		}
	}
	return results
}

func (h *Handler) Batch(ctx context.Context, req *fcpb.ConcurrencyServiceBatchRequest) (retRes *fcpb.ConcurrencyServiceBatchResponse, retErr error) {
	defer log.CapturePanic(h.logger, &retErr)

	res, err := h.batchers.Add(ctx, batchKey{
		namespaceID: req.GetNamespaceId(),
		key:         req.GetKey(),
	}, batchReq{ctx: ctx, req: req})
	if err != nil {
		return nil, err
	}
	if res.res == nil && res.err == nil {
		res.err = serviceerror.NewInternal("nil response")
	}
	return res.res, res.err
}

func (h *Handler) Wait(ctx context.Context, req *fcpb.ConcurrencyServiceWaitRequest) (retRes *fcpb.ConcurrencyServiceWaitResponse, retErr error) {
	defer log.CapturePanic(h.logger, &retErr)

	req = common.CloneProto(req)
	req.RequestedWakeTokens = max(req.RequestedWakeTokens, 1) // assume one token if unset
	req.WakePriority = max(req.WakePriority, 1)               // must be positive since 0 means no wakes yet

	// Note that the maximum timeout here has an effect besides just capping rpc duration:
	// If a caller has Reserved the last slot, and crashes before Commit, then the reservation
	// will expire. But expiration is handled lazily, it doesn't cause a state transition of
	// the component. So a Wait call that's waiting for that expiry will only notice when it
	// re-enters PollComponent, which is only once per this timeout.
	longPollOpts := h.longPollOpts()
	ctx, cancel := contextutil.WithDeadlineBuffer(ctx, longPollOpts.Timeout, longPollOpts.Buffer)
	defer cancel()

	k := batchKey{namespaceID: req.NamespaceId, key: req.Key}
	h.registerWaiter(k, req.WakePriority, req.RequestedWakeTokens)
	defer h.unregisterWaiter(k, req.WakePriority, req.RequestedWakeTokens)

	// knownRunID is the limiter run the caller (or a previous iteration) knows about. If the
	// limiter execution was recreated, generations of the old and new runs aren't comparable,
	// so we return the new run's generation and retry with it.
	knownRunID := req.RunId

	// loop to do internal retries with increased generation
	for {
		// CHASM requires that PollComponent be monotonic: if it returns true at some state,
		// then it should return true at future states. Our predicate is "is state.wake_up_to
		// >= req.start_time" (or state.wake_all means wake_upto = forever in the future). But
		// when we go from having slots to not having slots, we need to reset wake_up_to to
		// some time in the past, so that everyone is blocked again. So we need to add a
		// "generation" on top of the timestamps. Essentially, the state moves the pair
		// <generation, wake_up_to> monotonically.
		//
		// If we know the run id, we address the execution directly, which avoids looking up
		// the current run each time the predicate is checked.
		res, _, err := chasm.PollComponent(
			ctx,
			chasm.NewComponentRef[*Component](chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.Key,
				RunID:       req.RunId,
			}),
			func(c *Component, cctx chasm.Context, req *fcpb.ConcurrencyServiceWaitRequest) (*fcpb.ConcurrencyServiceWaitResponse, bool, error) {
				if !cctx.ExecutionInfo().CloseTime.IsZero() {
					// A closed current run is reported as NotFound, like a missing limiter: the
					// caller then lets a task through to Reserve, which starts a new run.
					return nil, false, errStaleRun
				}
				runID := cctx.ExecutionKey().RunID
				if knownRunID != "" && runID != knownRunID {
					// limiter was recreated: return its generation so we retry with it
					return &fcpb.ConcurrencyServiceWaitResponse{Generation: c.Generation, RunId: runID}, true, nil
				}
				generation, tokens, ready := c.poll(cctx.Now(c), req.Generation, req.WakePriority, req.RequestedWakeTokens)
				if !ready {
					return nil, false, nil
				}
				return &fcpb.ConcurrencyServiceWaitResponse{
					Generation: generation,
					WakeTokens: tokens,
					RunId:      runID,
				}, true, nil
			},
			req,
		)
		if res == nil && err == nil {
			// shouldn't happen but treat as timeout
			err = context.DeadlineExceeded
		}
		if err != nil {
			if req.RunId != "" && common.IsNotFoundError(err) {
				// run is gone or closed: try again with the current run
				req.RunId = ""
				continue
			} else if common.IsContextDeadlineExceededErr(err) {
				// timed out without becoming ready
				return &fcpb.ConcurrencyServiceWaitResponse{Generation: req.Generation, RunId: knownRunID}, nil
			}
			return nil, err
		} else if (knownRunID != "" && res.RunId != knownRunID) || res.Generation != req.Generation {
			// try again on server with new run and/or generation
			knownRunID = res.RunId
			req.RunId = res.RunId
			req.Generation = res.Generation
			continue
		}
		return res, nil
	}
}

// waiterShardFor returns the shard responsible for key.
func (h *Handler) waiterShardFor(key batchKey) *waiterShard {
	var hash maphash.Hash
	hash.SetSeed(h.waiterSeed)
	_, _ = hash.WriteString(key.namespaceID)
	_, _ = hash.WriteString(key.key)
	return &h.waiterShards[hash.Sum64()%numWaiterShards]
}

func (s *waiterShard) getWaiterEntriesLocked(key batchKey) *waiterEntries {
	if wt, ok := s.waiters[key]; ok {
		return wt
	}
	wt := btree.NewBTreeGOptions(
		func(a, b waiterEntry) bool { return a.wakePriority < b.wakePriority },
		// degree 3 allows up to 5 values per node without splitting
		btree.Options{Degree: 3, NoLocks: true},
	)
	s.waiters[key] = wt
	return wt
}

func (h *Handler) registerWaiter(key batchKey, wakePriority int64, tokens int32) {
	s := h.waiterShardFor(key)
	s.lock.Lock()
	defer s.lock.Unlock()

	wt := s.getWaiterEntriesLocked(key)
	newTokens := tokens
	var hint btree.PathHint
	if entry, ok := wt.GetHint(waiterEntry{wakePriority: wakePriority}, &hint); ok {
		newTokens += entry.tokens
	}
	wt.SetHint(waiterEntry{wakePriority: wakePriority, tokens: newTokens}, &hint)
}

func (h *Handler) unregisterWaiter(key batchKey, wakePriority int64, tokens int32) {
	s := h.waiterShardFor(key)
	s.lock.Lock()
	defer s.lock.Unlock()

	wt, ok := s.waiters[key]
	if !ok {
		return
	}
	var hint btree.PathHint
	if entry, ok := wt.GetHint(waiterEntry{wakePriority: wakePriority}, &hint); ok {
		newTokens := max(0, entry.tokens-tokens)
		if newTokens == 0 {
			wt.DeleteHint(waiterEntry{wakePriority: wakePriority}, &hint)
		} else {
			wt.SetHint(waiterEntry{wakePriority: wakePriority, tokens: newTokens}, &hint)
		}
	}
	if wt.Len() == 0 {
		delete(s.waiters, key)
	}
}

// getWakeLevel returns t such that waiters representing wantTokens tokens have wakePriority <= t.
// If there aren't enough waiters to satisfy all the tokens, then wakeAll will be true.
// wantTokens must be > 0; if it's zero then wake state should not be modified.
func (h *Handler) getWakeLevel(key batchKey, wantTokens int32) (wakeUpTo int64, wakeAll bool) {
	s := h.waiterShardFor(key)
	s.lock.Lock()
	defer s.lock.Unlock()

	wt, ok := s.waiters[key]
	if !ok {
		return 0, true // no waiters at all
	}

	remaining := false
	wt.Scan(func(entry waiterEntry) bool {
		if wakeUpTo != 0 {
			// we satisfied all our tokens, but there are more waiters
			remaining = true
			return false
		}
		if wantTokens -= entry.tokens; wantTokens <= 0 {
			// satisfied all tokens. set wakeUpTo but keep scanning to see
			// if there are more waiters.
			wakeUpTo = entry.wakePriority
		}
		return true
	})
	// if we have any waiters we _don't_ want to wake, do a staged wake
	if remaining {
		return wakeUpTo, false
	}
	// otherwise wake all
	return 0, true
}
