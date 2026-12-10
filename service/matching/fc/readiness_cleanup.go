package fc

import (
	"context"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/util"
)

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

func (r *Readiness) cleanupPass(state *cleanupState) time.Duration {
	opts := r.config.cleanup()
	params := r.gcParameters()
	now := params.now
	// Busy passes can run every few milliseconds, so emit gauges at most once per idle interval.
	emitGauges := !now.Before(state.nextGauges)
	var created, dropped uint64
	var gcCandidates int
	var concurrencyLimiters, localLimiters, waitingLimiters, waitingQueues int
	for i := range r.shards {
		rs := &r.shards[i]
		rs.lock.Lock()
		created += rs.created
		rs.created = 0
		dropped += rs.dropped
		rs.dropped = 0
		gcCandidates += rs.gcList.len
		if emitGauges {
			concurrencyLimiters += len(rs.concurrencyLimiters)
			localLimiters += len(rs.localLimiters)
			waitingLimiters += len(rs.fwd)
			waitingQueues += len(rs.rev)
		}
		rs.lock.Unlock()
	}
	if created > 0 {
		metrics.FlowControlReadinessLimitersCreated.With(r.metricsHandler).Record(int64(created))
	}
	if dropped > 0 {
		metrics.FlowControlReadinessLimitersDropped.With(r.metricsHandler).Record(int64(dropped))
	}
	if emitGauges {
		state.nextGauges = now.Add(opts.IdleInterval)
		metrics.FlowControlReadinessLimiters.With(r.metricsHandler).Record(
			float64(concurrencyLimiters), metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_CONCURRENCY))
		metrics.FlowControlReadinessLimiters.With(r.metricsHandler).Record(
			float64(localLimiters), metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT))
		metrics.FlowControlReadinessWaitingLimiters.With(r.metricsHandler).Record(float64(waitingLimiters))
		metrics.FlowControlReadinessWaitingQueues.With(r.metricsHandler).Record(float64(waitingQueues))
	}

	// Keep at most one traversal's worth of work, even after a large allocation burst.
	maxCredits := max(gcCandidates, opts.BatchSize)
	state.credits = min(state.credits, maxCredits)
	allocations := int(min(created, uint64(maxCredits)))
	if opts.ScansPerCreation > 0 && allocations > (maxCredits-state.credits)/opts.ScansPerCreation {
		state.credits = maxCredits
	} else {
		state.credits = min(maxCredits, state.credits+opts.ScansPerCreation*allocations)
	}
	if !now.Before(state.nextSweep) {
		state.credits = max(state.credits, gcCandidates)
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
