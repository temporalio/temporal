package fc

import (
	"context"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/util"
)

// gaugeInterval is the minimum time between emissions of the cache size gauges
const gaugeInterval = 30 * time.Second

type cleanupState struct {
	credits    int
	nextShard  int
	nextSweep  time.Time
	nextGauges time.Time
}

func (r *Readiness) cleanupLoop(ctx context.Context) error {
	var state cleanupState
	interval := r.config.cleanup().IdleInterval
	for util.InterruptibleSleep(ctx, interval) == nil {
		interval = r.cleanupPass(&state)
	}
	return nil
}

// cleanupStats accumulates counts across readiness shards during a cleanup pass.
type cleanupStats struct {
	created, dropped                                                   uint64
	gcCandidates                                                       int
	concurrencyLimiters, localLimiters, waitingLimiters, waitingQueues int
}

// collectStats adds this shard's counts to stats and resets its created and dropped counters.
// Cache sizes are only added if withSizes is true.
func (rs *readinessShard) collectStats(stats *cleanupStats, withSizes bool) {
	rs.lock.Lock()
	defer rs.lock.Unlock()
	stats.created += rs.created
	rs.created = 0
	stats.dropped += rs.dropped
	rs.dropped = 0
	stats.gcCandidates += rs.gcList.len
	if withSizes {
		stats.concurrencyLimiters += len(rs.concurrencyLimiters)
		stats.localLimiters += len(rs.localLimiters)
		stats.waitingLimiters += len(rs.fwd)
		stats.waitingQueues += len(rs.rev)
	}
}

func (r *Readiness) cleanupPass(state *cleanupState) time.Duration {
	opts := r.config.cleanup()
	params := r.gcParameters()
	now := params.now
	emitGauges := !now.Before(state.nextGauges)
	var stats cleanupStats
	for i := range r.shards {
		r.shards[i].collectStats(&stats, emitGauges)
	}
	if stats.created > 0 {
		metrics.FlowControlInserts.With(r.metricsHandler).Record(int64(stats.created))
	}
	if stats.dropped > 0 {
		metrics.FlowControlEvictions.With(r.metricsHandler).Record(int64(stats.dropped))
	}
	if emitGauges {
		state.nextGauges = now.Add(gaugeInterval)
		metrics.FlowControlLimiters.With(r.metricsHandler).Record(
			float64(stats.concurrencyLimiters), metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_CONCURRENCY))
		metrics.FlowControlLimiters.With(r.metricsHandler).Record(
			float64(stats.localLimiters), metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT))
		metrics.FlowControlWaitingLimiters.With(r.metricsHandler).Record(float64(stats.waitingLimiters))
		metrics.FlowControlWaitingQueues.With(r.metricsHandler).Record(float64(stats.waitingQueues))
	}

	// Keep at most one traversal's worth of work, even after a large allocation burst.
	maxCredits := max(stats.gcCandidates, opts.BatchSize)
	state.credits = min(state.credits, maxCredits)
	allocations := int(min(stats.created, uint64(maxCredits)))
	if opts.ScansPerCreation > 0 && allocations > (maxCredits-state.credits)/opts.ScansPerCreation {
		state.credits = maxCredits
	} else {
		state.credits = min(maxCredits, state.credits+opts.ScansPerCreation*allocations)
	}
	if !now.Before(state.nextSweep) {
		state.credits = max(state.credits, stats.gcCandidates)
		state.nextSweep = now.Add(opts.SweepInterval)
	}

	budget := min(state.credits, opts.BatchSize)
	scanned := 0
	for visited := 0; visited < len(r.shards) && scanned < budget; visited++ {
		rs := &r.shards[state.nextShard]
		state.nextShard = (state.nextShard + 1) % len(r.shards)
		scanned += rs.cleanup(budget-scanned, params)
	}
	state.credits -= scanned
	if state.credits > 0 && scanned > 0 {
		return opts.BusyInterval
	}
	return opts.IdleInterval
}

func (rs *readinessShard) cleanup(budget int, params gcParameters) int {
	rs.lock.Lock()
	defer rs.lock.Unlock()

	scanned := min(budget, rs.gcList.len)
	for range scanned {
		candidate := rs.gcList.head
		rs.gcList.remove(candidate)
		limiter := candidate.limiterLocked()
		if limiter == nil {
			continue
		}
		if limiter.droppableLocked(params) {
			candidate.deleteLocked()
			rs.dropped++
		} else {
			rs.gcList.pushBack(candidate)
		}
	}
	return scanned
}

type gcParameters struct {
	now                  time.Time
	concurrencyRetention time.Duration
}

func (r *Readiness) gcParameters() gcParameters {
	return gcParameters{
		now:                  r.timeSource.Now(),
		concurrencyRetention: r.config.concurrencyRetention(),
	}
}
