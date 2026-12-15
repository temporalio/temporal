package matching

import (
	"cmp"
	"math"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/service/matching/simplelimiter"
)

type (
	rateLimitManager struct {
		mu sync.Mutex

		// Dependencies
		userDataManager userDataManager       // User data manager to fetch user data for task queue configurations.
		config          *taskQueueConfig      // Dynamic configuration for task queues set by system.
		taskQueueType   enumspb.TaskQueueType // Task queue type
		timeSource      clock.TimeSource

		// Sources of the effective RPS.
		workerRPS               *float64 // RPS set by worker at the time of polling, if available.
		apiConfigRPS            *float64 // RPS set via API, if available.
		apiFairnessKeyRPS       *float64 // Per-key default RPS for the whole queue set via API, if available.
		adminNsRate             float64
		adminTqRate             float64
		configNumReadPartitions int // read partition count from dynamic config
		scaledNumReadPartitions int // read partition count from dynamic partition scaling, 0 if not set
		numReadPartitions       int // scaledNumReadPartitions if set, otherwise configNumReadPartitions

		// Derived from the above sources.
		effectiveRPS    float64                 // Min of api/worker set RPS and system defaults. Always reflects the per-partition wise task queue RPS.
		systemRPS       float64                 // Min of partition level dispatch rates times the number of read partitions.
		rateLimitSource enumspb.RateLimitSource // Source of the rate limit, can be set via API, worker or system default.
		// Per-partition share of apiFairnessKeyRPS, scaled the same way as effectiveRPS. Nil if not set.
		fairnessKeyRateLimitDefault *float64
		// Derived from the `defaultTaskDispatchRPS`.
		// Fairness tasks rate limiter.
		wholeQueueLimit simplelimiter.Params
		wholeQueueReady simplelimiter.Ready
		// Rate limiter for individual fairness keys.
		// Note that we currently have only one limit for all keys, which is scaled by the key's
		// weight. If we do this, we can assume that all keys are either at or below their rate
		// limit at the same time, so that if the head of the queue is at its limit, then the rest
		// must also be, and so we don't have to "skip over" the head of the queue due to rate
		// limits. This isn't true in situations where weights have changed in between writing and
		// reading. We'll handle that situation better in the future.
		perKeyLimit     simplelimiter.Params
		perKeyReady     cache.Cache
		perKeyOverrides fairnessWeightOverrides // TODO(fairness): get this from config
		cancels         []func()
		// Set before Start. Called outside mu when effective limiter parameters change.
		onRateLimitChanged func()

		// Flow control tasks can retain this snapshot after the rate configuration changes.
		// TODO(fc): Store only the immutable snapshot once PR X removes the legacy matcher callers.
		wholeQueueLimitSnapshot *simplelimiter.Params
	}
)

const (
	// How much rate limit a task queue can use up in an instant. E.g., for a rate of
	// 100/second and burst duration of 2 seconds, the capacity of a bucket-type limiting
	// algorithm would be 200.
	defaultBurstDuration = time.Second
)

// Create a new rate limit manager for the task queue partition. This only allocates;
// dynamic config subscriptions are registered in Start, so an unstarted manager holds
// no external references and can simply be garbage collected.
func newRateLimitManager(
	userDataManager userDataManager,
	config *taskQueueConfig,
	taskQueueType enumspb.TaskQueueType,
) *rateLimitManager {
	return &rateLimitManager{
		userDataManager: userDataManager,
		config:          config,
		taskQueueType:   taskQueueType,
		perKeyReady:     cache.New(config.FairnessKeyRateLimitCacheSize(), nil),
		timeSource:      clock.NewRealTimeSource(),
	}
}

// Start registers dynamic config subscriptions and computes the initial rate limits.
func (r *rateLimitManager) Start() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Overall system rate limit will be the min of the two configs that are partition wise times the number of partitons.
	var cancel func()
	r.adminNsRate, cancel = r.config.AdminNamespaceToPartitionRateSub(r.setAdminNsRate)
	r.cancels = append(r.cancels, cancel)
	r.adminTqRate, cancel = r.config.AdminNamespaceTaskQueueToPartitionRateSub(r.setAdminTqRate)
	r.cancels = append(r.cancels, cancel)
	r.configNumReadPartitions, cancel = r.config.NumReadPartitionsSub(r.setNumReadPartitions)
	r.cancels = append(r.cancels, cancel)
	r.numReadPartitions = r.configNumReadPartitions
	r.computeEffectiveRPSAndSourceLocked()
	r.updateSimpleRateLimitWithBurstLocked(defaultBurstDuration)
}

func (r *rateLimitManager) setAdminNsRate(rps float64) {
	r.mu.Lock()
	r.adminNsRate = rps
	changed := r.computeAndApplyRateLimitLocked()
	r.mu.Unlock()
	if changed && r.onRateLimitChanged != nil {
		r.onRateLimitChanged()
	}
}

func (r *rateLimitManager) setAdminTqRate(rps float64) {
	r.mu.Lock()
	r.adminTqRate = rps
	changed := r.computeAndApplyRateLimitLocked()
	r.mu.Unlock()
	if changed && r.onRateLimitChanged != nil {
		r.onRateLimitChanged()
	}
}

func (r *rateLimitManager) setNumReadPartitions(val int) {
	r.mu.Lock()
	// Defaulting to 1 partition if misconfigured
	r.configNumReadPartitions = max(val, 1)
	changed := r.updateNumReadPartitionsLocked()
	r.mu.Unlock()
	if changed && r.onRateLimitChanged != nil {
		r.onRateLimitChanged()
	}
}

// PartitionScaleChanged updates the read partition count from dynamic partition scaling, which
// takes precedence over dynamic config while the scale info is valid. Ephemeral data change
// notifications can run out of order, so the scale info is read here under mu rather than passed
// in: whichever call runs last reads the latest scale info.
func (r *rateLimitManager) PartitionScaleChanged() {
	r.mu.Lock()
	r.scaledNumReadPartitions = 0
	if scale := r.userDataManager.PartitionScale(); validPartitionScale(scale) {
		r.scaledNumReadPartitions = int(scale.GetRead())
	}
	changed := r.updateNumReadPartitionsLocked()
	r.mu.Unlock()
	if changed && r.onRateLimitChanged != nil {
		r.onRateLimitChanged()
	}
}

// updateNumReadPartitionsLocked returns true if the limiter parameters changed.
func (r *rateLimitManager) updateNumReadPartitionsLocked() bool {
	numReadPartitions := cmp.Or(r.scaledNumReadPartitions, r.configNumReadPartitions)
	if numReadPartitions == r.numReadPartitions {
		return false
	}
	r.numReadPartitions = numReadPartitions
	return r.computeAndApplyRateLimitLocked()
}

// Computes the effectiveRPS and its source by evaluating all possible rate limit configurations.
// - If an API-level RPS is configured, effectiveRPS = min(system default RPS, API-configured RPS)
// - Else if a worker-level RPS is configured, effectiveRPS = min(system default RPS, worker-configured RPS)
// - Otherwise, fall back to the system default RPS from dynamic config.
// It also computes the per-partition fairness key default from the API-configured one.
func (r *rateLimitManager) computeEffectiveRPSAndSourceLocked() {

	var (
		effectiveRPS    = math.Inf(1)
		rateLimitSource enumspb.RateLimitSource
	)
	// Overall system rate limit will be the min of the two configs that are partition wise times the number of partions.
	systemRPS := min(
		r.adminNsRate,
		r.adminTqRate,
	)
	r.systemRPS = systemRPS
	fraction := r.config.RateLimitFraction()
	switch {
	case r.apiConfigRPS != nil:
		effectiveRPS = *r.apiConfigRPS * fraction / float64(r.numReadPartitions)
		rateLimitSource = enumspb.RATE_LIMIT_SOURCE_API
	case r.workerRPS != nil:
		effectiveRPS = *r.workerRPS * fraction / float64(r.numReadPartitions)
		rateLimitSource = enumspb.RATE_LIMIT_SOURCE_WORKER
	}

	if effectiveRPS < r.systemRPS {
		r.effectiveRPS = effectiveRPS
		r.rateLimitSource = rateLimitSource
	} else {
		r.effectiveRPS = r.systemRPS
		r.rateLimitSource = enumspb.RATE_LIMIT_SOURCE_SYSTEM
	}

	if r.apiFairnessKeyRPS == nil {
		r.fairnessKeyRateLimitDefault = nil
	} else if perKey := *r.apiFairnessKeyRPS * fraction / float64(r.numReadPartitions); r.fairnessKeyRateLimitDefault == nil || *r.fairnessKeyRateLimitDefault != perKey {
		// Only allocate on change: this runs on every poll.
		r.fairnessKeyRateLimitDefault = new(perKey)
	}
}

func (r *rateLimitManager) computeAndApplyRateLimitLocked() bool {
	oldQueueLimit, oldKeyLimit := r.wholeQueueLimit, r.perKeyLimit
	oldRPS := r.effectiveRPS
	r.computeEffectiveRPSAndSourceLocked()
	newRPS := r.effectiveRPS
	// If the effective RPS has changed, we need to update the rate limiters.
	if oldRPS != newRPS {
		r.updateSimpleRateLimitWithBurstLocked(defaultBurstDuration)
	}
	// Internally, checks if the per-key rate limit has changed and updates it accordingly.
	r.updatePerKeySimpleRateLimitWithBurstLocked(defaultBurstDuration)
	return oldQueueLimit != r.wholeQueueLimit || oldKeyLimit != r.perKeyLimit
}

// Lazy injection of poll metadata.
// Called whenever a new poll request comes in.
// This allows the rate limit manager to adjust its rate limits based on any updates right before polling happens.
func (r *rateLimitManager) InjectWorkerRPS(meta *pollMetadata) {
	r.mu.Lock()
	var rps *float64
	if meta != nil && meta.taskQueueMetadata != nil {
		if workerRPS := meta.taskQueueMetadata.GetMaxTasksPerSecond(); workerRPS != nil {
			value := workerRPS.GetValue()
			rps = &value
		}
	}
	r.workerRPS = rps
	changed := r.computeAndApplyRateLimitLocked()
	r.mu.Unlock()
	if changed && r.onRateLimitChanged != nil {
		r.onRateLimitChanged()
	}
}

// Return the effective RPS and its source together.
// The source can be API, worker or system default.
// It defaults to the system dynamic config.
func (r *rateLimitManager) GetEffectiveRPSAndSource() (float64, enumspb.RateLimitSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.effectiveRPS * float64(r.numReadPartitions), r.rateLimitSource
}

// GetWholeQueueLimit returns an immutable snapshot of the current whole-queue limit.
func (r *rateLimitManager) GetWholeQueueLimit() *simplelimiter.Params {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wholeQueueLimitSnapshot == nil || *r.wholeQueueLimitSnapshot != r.wholeQueueLimit {
		r.wholeQueueLimitSnapshot = new(r.wholeQueueLimit)
	}
	return r.wholeQueueLimitSnapshot
}

func (r *rateLimitManager) GetPerKeyLimit(pri *commonpb.Priority) simplelimiter.Params {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.perKeyLimit.Limited() {
		return r.perKeyLimit
	}

	weight := getEffectiveWeight(r.perKeyOverrides, pri)
	return r.perKeyLimit.DivideInterval(weight)
}

// Updates the API-configured RPS based on the latest user data
// and applies the new rate limit if the effective RPS has changed.
// This does not invoke onRateLimitChanged: the partition manager already notifies
// queues of user-data changes, including changes unrelated to rate limits.
func (r *rateLimitManager) UserDataChanged() {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Fetch the latest user data and update the API-configured RPS.
	r.trySetRPSFromUserDataLocked()
	r.computeAndApplyRateLimitLocked()
}

// trySetRPSFromUserDataLocked sets the apiConfigRPS from user data.
// Called exclusively in response to updates in user data.
func (r *rateLimitManager) trySetRPSFromUserDataLocked() {
	userData, _, err := r.userDataManager.GetUserData()
	if err != nil {
		return
	}
	config := userData.GetData().GetPerType()[int32(r.taskQueueType)].GetConfig()
	// If rate limit is an empty message, it means rate limit could have been unset via API.
	// In this case, the apiConfigRPS will need to be unset.
	queueRateLimit := config.GetQueueRateLimit()
	if queueRateLimit.GetRateLimit() == nil {
		r.apiConfigRPS = nil
	} else {
		val := float64(queueRateLimit.GetRateLimit().GetRequestsPerSecond())
		r.apiConfigRPS = &val
	}
	fairnessKeyRateLimitDefault := config.GetFairnessKeysRateLimitDefault()
	if fairnessKeyRateLimitDefault.GetRateLimit() == nil {
		r.apiFairnessKeyRPS = nil
	} else {
		val := float64(fairnessKeyRateLimitDefault.GetRateLimit().GetRequestsPerSecond())
		r.apiFairnessKeyRPS = &val
	}
	fairnessWeightOverrides := config.GetFairnessWeightOverrides()
	r.perKeyOverrides = fairnessWeightOverrides
}

// UpdateSimpleRateLimit updates the overall queue rate limits for the simpleRateLimiter implementation
func (r *rateLimitManager) updateSimpleRateLimitWithBurstLocked(burstDuration time.Duration) {
	newRPS := r.effectiveRPS
	r.wholeQueueLimit = simplelimiter.MakeParams(newRPS, burstDuration)

	// Clip to handle the case where we have increased from a zero or very low limit and had
	// ready times in the far future.
	now := r.timeSource.Now().UnixNano()
	r.wholeQueueReady = r.wholeQueueReady.Clip(r.wholeQueueLimit, now, maxTokens)
}

// UpdatePerKeySimpleRateLimit updates the per-key rate limit for the simpleRateLimit implementation
// UpdateTaskQueueConfig api is the single source for the per-key rate limit.
func (r *rateLimitManager) updatePerKeySimpleRateLimitWithBurstLocked(burstDuration time.Duration) {
	if r.fairnessKeyRateLimitDefault == nil {
		r.clearPerKeyRateLimitsLocked()
		return
	}
	rate := *r.fairnessKeyRateLimitDefault
	slp := simplelimiter.MakeParams(rate, burstDuration)
	if slp == r.perKeyLimit {
		// No change in per-key rate limit, no need to update.
		return
	}
	r.perKeyLimit = slp

	// Clip to handle the case where we have increased from a zero or very low limit and had
	// ready times in the far future.
	var updates map[string]simplelimiter.Ready
	now := r.timeSource.Now().UnixNano()
	it := r.perKeyReady.Iterator()
	for it.HasNext() {
		e := it.Next()
		sl := e.Value().(simplelimiter.Ready) //nolint:revive
		if clipped := sl.Clip(r.perKeyLimit, now, maxTokens); clipped != sl {
			if updates == nil {
				updates = make(map[string]simplelimiter.Ready)
			}
			updates[e.Key().(string)] = clipped
		}
	}
	it.Close()

	// This messes up the LRU order, but we can't avoid that here without adding new
	// functionality to Cache.
	for key, clipped := range updates {
		r.perKeyReady.Put(key, clipped)
	}
}

// clearPerKeyRateLimitsLocked removes all fairness per-key rate limits.
func (r *rateLimitManager) clearPerKeyRateLimitsLocked() {
	r.perKeyReady = cache.New(r.config.FairnessKeyRateLimitCacheSize(), nil)
	r.perKeyLimit = simplelimiter.NoLimit()
}

// rateLimitState returns the whole-queue ready time and whether a per-key limit is in effect.
func (r *rateLimitManager) rateLimitState() (wholeQueueReady simplelimiter.Ready, perKeyLimited bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wholeQueueReady, r.perKeyLimit.Limited()
}

func (r *rateLimitManager) readyTimeForTask(task *internalTask) simplelimiter.Ready {
	r.mu.Lock()
	defer r.mu.Unlock()
	// TODO(pri): after we have task-specific ready time, we can re-enable this
	// if task.isForwarded() {
	// 	// don't count any rate limit for forwarded tasks, it was counted on the child
	// 	return 0
	// }
	ready := r.wholeQueueReady

	if r.perKeyLimit.Limited() {
		key := task.getPriority().GetFairnessKey()
		if v := r.perKeyReady.Get(key); v != nil {
			ready = max(ready, v.(simplelimiter.Ready))
		}
	}

	return ready
}

func (r *rateLimitManager) consumeTokens(now int64, task *internalTask, tokens int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if task.isForwarded() {
		// don't count any rate limit for forwarded tasks, it was counted on the child
		return
	}

	r.wholeQueueReady = r.wholeQueueReady.Consume(r.wholeQueueLimit, now, tokens)

	if r.perKeyLimit.Limited() {
		pri := task.getPriority()
		key := pri.GetFairnessKey()
		weight := getEffectiveWeight(r.perKeyOverrides, pri)
		p := r.perKeyLimit.DivideInterval(weight) // scale by weight
		var sl simplelimiter.Ready
		if v := r.perKeyReady.Get(key); v != nil {
			sl = v.(simplelimiter.Ready) // nolint:revive
		}
		r.perKeyReady.Put(key, sl.Consume(p, now, tokens))
	}
}

func (r *rateLimitManager) grantTokens(
	priority *commonpb.Priority,
	requested int32,
) int32 {
	now := r.timeSource.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	nowNanos := now.UnixNano()
	granted := min(requested, r.wholeQueueReady.Available(r.wholeQueueLimit, nowNanos))
	if r.perKeyLimit.Limited() {
		key := priority.GetFairnessKey()
		var ready simplelimiter.Ready
		if value := r.perKeyReady.Get(key); value != nil {
			ready = value.(simplelimiter.Ready) // nolint:revive
		}
		params := r.perKeyLimit.DivideInterval(getEffectiveWeight(r.perKeyOverrides, priority))
		granted = min(granted, ready.Available(params, nowNanos))
		if granted == 0 {
			return 0
		}
		r.perKeyReady.Put(key, ready.Consume(params, nowNanos, int64(granted)))
	}

	if granted > 0 {
		r.wholeQueueReady = r.wholeQueueReady.Consume(r.wholeQueueLimit, nowNanos, int64(granted))
	}
	return granted
}

// GetFairnessWeightOverrides returns the current fairness weight overrides.
func (r *rateLimitManager) GetFairnessWeightOverrides() fairnessWeightOverrides {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.perKeyOverrides
}

func (r *rateLimitManager) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cancel := range r.cancels {
		cancel()
	}
	r.cancels = nil
}
