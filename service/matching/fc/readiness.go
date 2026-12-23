package fc

import (
	"cmp"
	"context"
	"hash/maphash"
	"reflect"
	"slices"
	"sync"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/goro"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
)

const (
	// Shards should be a power of 2
	readinessStateShards = 32
)

type (
	Readiness struct {
		timeSource               clock.TimeSource
		concurrencyServiceClient fcpb.ConcurrencyServiceClient
		config                   readinessConfig
		metricsHandler           metrics.Handler
		createdAt                time.Time

		// Readiness state sharding and locking:
		//
		// The sharding and locking scheme tries to achieve high concurrency, given that we have to
		// maintain maps in two directions: limiters to callbacks, and callbacks to limiters, in a
		// many-to-many relationship. We also want the ability to do some processing over all
		// limiters.
		//
		// Overall, we shard the maps based on a hash of the namespace id: limiter<->callback
		// relations can't cross namespaces, so this is safe. Each shard uses a mutex to
		// synchronize access to its maps.
		shards [readinessStateShards]readinessShard

		seed maphash.Seed

		cleanupHandle *goro.Handle
	}

	readinessShard struct {
		r *Readiness

		// lock protects the maps below and everything in concurrencyState and
		// localLimiterState.
		lock sync.Mutex

		// for LIMITER_TYPE_CONCURRENCY
		concurrencyLimiters map[string]*concurrencyState // key is nsID+key
		// for LIMITER_TYPE_LOCAL_RATE_LIMIT
		localLimiters map[string]*localLimiterState // key is nsID+key

		// forward map, sorted by <pri, pointer(cb)>
		fwd map[limiterState][]fwdMapEntry
		// reverse map, sorted by <pointer(limiter)>
		rev map[ReadinessCallback][]revMapEntry

		gcList limiterGCList
		// created and dropped count limiters added and removed since the last cleanup pass.
		created uint64
		dropped uint64
		stopped bool

		// syncScratch is reused by syncLimiterLocked to avoid an allocation per call. It's only used
		// with lock held, and syncLocked must not hold on to it.
		syncScratch readinessSyncUpdate

		// TODO(fc): limit active waiters, add suspended state, etc.
	}

	fwdMapEntry struct {
		pri wakePriority
		cb  ReadinessCallback
	}
	revMapEntry struct {
		limiter limiterState
		pri     wakePriority
	}
	limiterStateBase struct {
		rs     *readinessShard
		mapKey string
		prev   *limiterStateBase
		next   *limiterStateBase
		pins   int32
		// Namespace IDs are UUIDs; keep their boundary so RPCs can share the map key storage.
		namespaceLen uint16
		limiterType  uint16 // enumsspb.LimiterType
	}

	limiterState interface {
		base() *limiterStateBase

		// After any call to update(), Readiness will call syncLocked with a readinessSyncUpdate
		// containing a list of waiters. syncLocked may call wake on the readinessSyncUpdate to
		// wake some of the waiters, and then it should update any asynchronous resources based
		// on the remaining waiters.
		syncLocked(*readinessSyncUpdate)

		// droppableLocked should return true if this limiter can be dropped without disruption
		// or information loss. It will only be called on limiters that have no waiters and no
		// pins.
		droppableLocked(gcParameters) bool
	}

	readinessSyncUpdate struct {
		waiters []fwdMapEntry
	}
	deferedNotify []ReadinessCallback

	// notifyMode controls how ReadinessCallbacks are called after an update.
	notifyMode int
)

const (
	// notifyAsync calls callbacks on a new goroutine. Use this when the caller might be
	// holding its own locks that OnReady needs (e.g. matcherData.lock, held around Tx.Check).
	notifyAsync notifyMode = iota
	// notifySync calls callbacks synchronously, after releasing the shard lock. Use this only
	// from goroutines that we own (timers, the Wait loop).
	notifySync
)

func NewReadiness(
	timeSource clock.TimeSource,
	concurrencyServiceClient fcpb.ConcurrencyServiceClient,
	config readinessConfig,
	metricsHandler metrics.Handler,
) *Readiness {
	r := &Readiness{
		timeSource:     timeSource,
		seed:           maphash.MakeSeed(),
		config:         config,
		metricsHandler: metricsHandler,
		createdAt:      timeSource.Now(),
	}
	if concurrencyServiceClient != nil {
		r.concurrencyServiceClient = concurrency.NewBatchingClient(
			concurrencyServiceClient,
			config.clientBatcherOptions(),
			timeSource,
			r.reportConcurrencySlotsHint,
		)
	}
	for i := range r.shards {
		rs := &r.shards[i]
		rs.r = r
		rs.concurrencyLimiters = make(map[string]*concurrencyState)
		rs.localLimiters = make(map[string]*localLimiterState)
		rs.fwd = make(map[limiterState][]fwdMapEntry)
		rs.rev = make(map[ReadinessCallback][]revMapEntry)
	}
	return r
}

func (r *Readiness) getShardIdx(nsID namespace.ID) int {
	return int(maphash.String(r.seed, nsID.String()) % readinessStateShards)
}

func (r *Readiness) getShard(nsID namespace.ID) *readinessShard {
	return &r.shards[r.getShardIdx(nsID)]
}

// Now returns the current time from the time source that Readiness uses for limiter state.
func (r *Readiness) Now() time.Time {
	return r.timeSource.Now()
}

func (r *Readiness) Start() {
	r.cleanupHandle = goro.NewHandle(context.Background()).Go(r.cleanupLoop)
}

func (r *Readiness) Stop() {
	if r.cleanupHandle != nil {
		r.cleanupHandle.Cancel()
		<-r.cleanupHandle.Done()
	}
	for i := range r.shards {
		r.shards[i].stop()
	}
}

func (rs *readinessShard) stop() {
	rs.lock.Lock()
	defer rs.lock.Unlock()

	rs.stopped = true
	clear(rs.fwd)
	clear(rs.rev)
	var rsu readinessSyncUpdate
	for _, v := range rs.concurrencyLimiters {
		v.syncLocked(&rsu)
	}
	clear(rs.concurrencyLimiters)
	for _, v := range rs.localLimiters {
		v.syncLocked(&rsu)
	}
	clear(rs.localLimiters)
	for rs.gcList.head != nil {
		rs.gcList.remove(rs.gcList.head)
	}
}

func (r *Readiness) CancelAllCallbacks(nsID namespace.ID, cb ReadinessCallback) {
	r.getShard(nsID).cancelAllCallbacks(cb)
}

func (rs *readinessShard) cancelAllCallbacks(cb ReadinessCallback) {
	// It would be quite unlikely, but it's possible for a limiter to decide to notify _other_
	// callbacks when we sync it. e.g. a rate limit due to the wall clock time advancing. The
	// timer would usually get there first but we may need to call some here.
	var toNotify deferedNotify

	rs.lock.Lock()
	defer func() {
		rs.lock.Unlock()
		toNotify.notify(notifyAsync) // outside lock
	}()

	rEnts := rs.rev[cb]
	// note: clone slice before iterating over it, removeEdgeLocked may modify slices
	for _, rEnt := range slices.Clone(rEnts) {
		rs.removeEdgeLocked(rEnt.limiter, cb)
		rs.syncLimiterLocked(rEnt.limiter, &toNotify)
	}
}

func (rs *readinessShard) syncLimiterLocked(limiter limiterState, toNotify *deferedNotify) {
	// call syncLocked with current waiter set
	fEnts := rs.fwd[limiter]
	rsu := &rs.syncScratch
	rsu.waiters = fEnts
	// syncLocked may call rsu.wake(), which will remove elements from the front of rsu.waiters
	limiter.syncLocked(rsu)

	// record and remove the ones that we're going to notify
	woke := len(fEnts) - len(rsu.waiters)
	rsu.waiters = nil
	// note: clone slice before iterating over it, removeEdgeLocked may modify slices
	for _, fEnt := range slices.Clone(fEnts[:woke]) {
		rs.removeEdgeLocked(limiter, fEnt.cb)
		toNotify.add(fEnt.cb)
	}
	rs.updateGCListLocked(limiter)
}

func (rs *readinessShard) addEdgeLocked(limiter limiterState, cb ReadinessCallback, pri wakePriority) {
	if cb == nil {
		return
	}
	rEnts := rs.rev[cb]
	if i, found := slices.BinarySearchFunc(rEnts, revMapEntry{limiter: limiter}, revMapEntryCmp); found {
		if rEnts[i].pri <= pri {
			return
		}
		// fwd is sorted by pri, so if cb is already present with a different pri, we have to
		// remove the old entry first or we'll leave a stale one behind.
		rs.removeEdgeLocked(limiter, cb)
	}

	newFEnt := fwdMapEntry{pri: pri, cb: cb}
	fEnts := rs.fwd[limiter]
	if i, found := slices.BinarySearchFunc(fEnts, newFEnt, fwdMapEntryCmp); found {
		fEnts[i] = newFEnt
	} else {
		rs.fwd[limiter] = slices.Insert(fEnts, i, newFEnt)
	}

	newREnt := revMapEntry{limiter: limiter, pri: pri}
	rEnts = rs.rev[cb]
	if i, found := slices.BinarySearchFunc(rEnts, newREnt, revMapEntryCmp); found {
		rEnts[i] = newREnt
	} else {
		rs.rev[cb] = slices.Insert(rEnts, i, newREnt)
	}
}

func (rs *readinessShard) removeEdgeLocked(limiter limiterState, cb ReadinessCallback) {
	// first look up in reverse map
	rEnts := rs.rev[cb]
	i, found := slices.BinarySearchFunc(rEnts, revMapEntry{limiter: limiter}, revMapEntryCmp)
	if !found {
		return
	}
	// record pri
	pri := rEnts[i].pri
	// now delete from reverse map
	if rEnts = slices.Delete(rEnts, i, i+1); len(rEnts) == 0 {
		delete(rs.rev, cb)
	} else {
		rs.rev[cb] = rEnts
	}

	// find in forward map
	fEnts := rs.fwd[limiter]
	i, found = slices.BinarySearchFunc(fEnts, fwdMapEntry{pri: pri, cb: cb}, fwdMapEntryCmp)
	if !found {
		return
	}
	// delete from forward map
	if fEnts = slices.Delete(fEnts, i, i+1); len(fEnts) == 0 {
		delete(rs.fwd, limiter)
	} else {
		rs.fwd[limiter] = fEnts
	}
}

// update is the interface used by limiter states to update state atomically. Update will call
// f, and then call limiter.syncLocked, which may wake some waiters, and then should update any
// asynchronous resources (timers, rpcs, etc.) based on the remaining waiters.
func (rs *readinessShard) update(limiter limiterState, mode notifyMode, f func() error) error {
	var toNotify deferedNotify

	rs.lock.Lock()
	defer func() {
		rs.lock.Unlock()
		toNotify.notify(mode) // outside lock
	}()

	err := f()
	rs.syncLimiterLocked(limiter, &toNotify)
	return err
}

// syncLocked may call this. wake should remove up to n items from the front of rsu.waiters and
// update rsu.waiters.
func (rsu *readinessSyncUpdate) wake(n int) {
	take := min(n, len(rsu.waiters))
	rsu.waiters = rsu.waiters[take:]
}

func (dn *deferedNotify) notify(mode notifyMode) {
	cbs := *dn
	if len(cbs) == 0 {
		return
	}
	call := func() {
		for _, cb := range cbs {
			cb.OnReady()
		}
	}
	if mode == notifySync {
		call()
	} else {
		go call()
	}
}

func (dn *deferedNotify) add(cb ...ReadinessCallback) {
	*dn = append(*dn, cb...)
}

func fwdMapEntryCmp(a, b fwdMapEntry) int {
	if c := cmp.Compare(a.pri, b.pri); c != 0 {
		return c
	}
	return cmp.Compare(
		reflect.ValueOf(a.cb).Pointer(),
		reflect.ValueOf(b.cb).Pointer(),
	)
}

func revMapEntryCmp(a, b revMapEntry) int {
	return cmp.Compare(
		reflect.ValueOf(a.limiter).Pointer(),
		reflect.ValueOf(b.limiter).Pointer(),
	)
}

func (b *limiterStateBase) base() *limiterStateBase {
	return b
}

func (rs *readinessShard) pinLocked(limiter limiterState) {
	b := limiter.base()
	if b.prev != nil || rs.gcList.head == b {
		rs.gcList.remove(b)
	}
	b.pins++
}

func (rs *readinessShard) unpin(limiter limiterState) {
	rs.lock.Lock()
	defer rs.lock.Unlock()
	limiter.base().pins--
	rs.updateGCListLocked(limiter)
}

func (rs *readinessShard) updateGCListLocked(limiter limiterState) {
	b := limiter.base()
	listed := b.prev != nil || rs.gcList.head == b
	eligible := !rs.stopped && b.pins == 0 && len(rs.fwd[limiter]) == 0
	if eligible && !listed {
		rs.gcList.pushBack(b)
	} else if !eligible && listed {
		rs.gcList.remove(b)
	}
}

func (r *Readiness) elapsedSeconds(now time.Time) int32 {
	return int32(now.Sub(r.createdAt) / time.Second)
}

func (b *limiterStateBase) namespaceID() namespace.ID {
	return namespace.ID(b.mapKey[:b.namespaceLen])
}

func (b *limiterStateBase) limiterKey() string {
	return b.mapKey[b.namespaceLen:]
}

func (b *limiterStateBase) limiterLocked() limiterState {
	switch enumsspb.LimiterType(b.limiterType) {
	case enumsspb.LIMITER_TYPE_CONCURRENCY:
		return b.rs.concurrencyLimiters[b.mapKey]
	case enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT:
		return b.rs.localLimiters[b.mapKey]
	default:
		return nil
	}
}

func (b *limiterStateBase) deleteLocked() {
	switch enumsspb.LimiterType(b.limiterType) {
	case enumsspb.LIMITER_TYPE_CONCURRENCY:
		delete(b.rs.concurrencyLimiters, b.mapKey)
	case enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT:
		delete(b.rs.localLimiters, b.mapKey)
	default:
		// Unknown limiter types have no cache entry.
	}
}
