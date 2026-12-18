package fc

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/matching/simplelimiter"
)

func TestCleanupPassRecordsCacheMetrics(t *testing.T) {
	t.Parallel()
	ts := clock.NewEventTimeSource().Update(time.Unix(1, 0))
	ts.UseAsyncTimers(true)
	handler := metricstest.NewCaptureHandler()
	r := NewReadiness(ts, nil, NewReadinessConfig(dynamicconfig.NewNoopCollection()), handler)
	t.Cleanup(r.Stop)

	// The first task takes the only token, so the second blocks and its callback waits.
	task := newLocalLimiterTestTask(1)
	tx := r.NewTx(localLimiterTestNamespace, task, nil)
	require.NoError(t, tx.Check())
	tx.Close()
	require.ErrorIs(t, r.NewTx(localLimiterTestNamespace, task, &testCallback{}).Check(), ErrLocalLimiterBlocked)
	r.getLocalLimiter(localLimiterTestNamespace, "idle").unpin()

	first := handler.StartCapture()
	var state cleanupState
	r.cleanupPass(&state)
	handler.StopCapture(first)
	snap := first.Snapshot()
	requireRecorded(t, snap, metrics.FlowControlLimiters.Name(), float64(2),
		metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT))
	requireRecorded(t, snap, metrics.FlowControlLimiters.Name(), float64(0),
		metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_CONCURRENCY))
	requireRecorded(t, snap, metrics.FlowControlWaitingLimiters.Name(), float64(1))
	requireRecorded(t, snap, metrics.FlowControlWaitingQueues.Name(), float64(1))
	requireRecorded(t, snap, metrics.FlowControlInserts.Name(), int64(2))
	require.Empty(t, snap[metrics.FlowControlEvictions.Name()])

	// The first pass dropped the idle limiter, which is counted on the next pass. That pass is
	// within the gauge interval, so it doesn't record gauges again.
	second := handler.StartCapture()
	r.cleanupPass(&state)
	handler.StopCapture(second)
	snap = second.Snapshot()
	requireRecorded(t, snap, metrics.FlowControlEvictions.Name(), int64(1))
	require.Empty(t, snap[metrics.FlowControlLimiters.Name()])

	// Gauges are recorded again once the gauge interval has passed since the first pass.
	ts.Advance(gaugeInterval - time.Second)
	third := handler.StartCapture()
	r.cleanupPass(&state)
	handler.StopCapture(third)
	require.Empty(t, third.Snapshot()[metrics.FlowControlLimiters.Name()])

	ts.Advance(time.Second)
	fourth := handler.StartCapture()
	r.cleanupPass(&state)
	handler.StopCapture(fourth)
	requireRecorded(t, fourth.Snapshot(), metrics.FlowControlLimiters.Name(), float64(1),
		metrics.LimiterTypeTag(enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT))
}

func requireRecorded(t *testing.T, snap metricstest.CaptureSnapshot, name string, want any, tags ...metrics.Tag) {
	t.Helper()
	for _, rec := range snap[name] {
		matches := true
		for _, tag := range tags {
			matches = matches && rec.Tags[tag.Key] == tag.Value
		}
		if matches {
			require.Equal(t, want, rec.Value)
			return
		}
	}
	require.Failf(t, "metric not recorded", "%s with tags %v", name, tags)
}

func TestCleanupWorkerCollectsAfterIdleInterval(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r, _ := newTestReadiness(t, nil)
		lim := r.getLocalLimiter(namespace.ID("ns"), "key")
		lim.unpin()
		cachedLimiter := func() *localLimiterState {
			lim.rs.lock.Lock()
			defer lim.rs.lock.Unlock()
			return lim.rs.localLimiters[lim.mapKey]
		}

		r.Start()
		synctest.Wait()
		await.Rcv(t, time.After(defaultCleanupOptions.IdleInterval-time.Nanosecond))
		synctest.Wait()
		require.Same(t, lim, cachedLimiter())

		await.Rcv(t, time.After(time.Nanosecond))
		synctest.Wait()
		require.Nil(t, cachedLimiter())
	})
}

func TestCleanupBatchCursor(t *testing.T) {
	t.Parallel()
	r, ts := newTestReadiness(t, nil)
	var limiters []*localLimiterState
	for i := range 600 {
		lim := r.getLocalLimiter(namespace.ID("ns"), fmt.Sprint(i))
		lim.params = simplelimiter.MakeParams(1, 0)
		lim.lim = simplelimiter.Ready(ts.Now().Add(time.Hour).UnixNano())
		lim.unpin()
		limiters = append(limiters, lim)
	}
	rs := limiters[0].rs
	require.Equal(t, 256, rs.cleanup(256, r.gcParameters()))
	require.Same(t, limiters[256].base(), rs.gcList.head)
	require.Same(t, limiters[255].base(), rs.gcList.tail)
	lim := r.getLocalLimiter(namespace.ID("ns"), "256")
	require.Same(t, limiters[257].base(), rs.gcList.head)
	lim.unpin()
	require.Same(t, lim.base(), rs.gcList.tail)
	require.Equal(t, 600, rs.cleanup(1000, r.gcParameters()))
	require.Same(t, limiters[257].base(), rs.gcList.head)
}

func TestCleanupAllocationCredits(t *testing.T) {
	t.Parallel()
	r, ts := newTestReadiness(t, nil)
	state := cleanupState{nextSweep: ts.Now().Add(time.Hour)}
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	for i := range 300 {
		lim := r.getLocalLimiter(namespace.ID("ns"), fmt.Sprint(i))
		lim.params = simplelimiter.MakeParams(1, 0)
		lim.lim = simplelimiter.Ready(ts.Now().Add(time.Hour).UnixNano())
		lim.unpin()
	}
	require.Equal(t, defaultCleanupOptions.BusyInterval, r.cleanupPass(&state))
	require.Equal(t, 44, state.credits)
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	require.Zero(t, state.credits)
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	require.Zero(t, state.credits)

	// Time alone makes these candidates droppable; the periodic sweep supplies the work.
	ts.Advance(2 * time.Hour)
	require.Equal(t, defaultCleanupOptions.BusyInterval, r.cleanupPass(&state))
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	rs := r.getShard(namespace.ID("ns"))
	require.Empty(t, rs.localLimiters)
	require.Zero(t, rs.gcList.len)
}

func TestCleanupCreditsWithPinnedAllocations(t *testing.T) {
	t.Parallel()
	r, _ := newTestReadiness(t, nil)
	lim := r.getLocalLimiter(namespace.ID("ns"), "key")
	var state cleanupState
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	require.Equal(t, defaultCleanupOptions.ScansPerCreation, state.credits)
	lim.unpin()
	require.Equal(t, defaultCleanupOptions.BusyInterval, r.cleanupPass(&state))
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	require.Empty(t, lim.rs.localLimiters)
}

func TestCleanupRotatesAcrossShards(t *testing.T) {
	t.Parallel()
	r, ts := newTestReadiness(t, nil)
	opts := defaultCleanupOptions
	opts.BatchSize = 2
	r.config.cleanupOptions = func() CleanupOptions { return opts }
	firstNS := namespace.ID("first")
	secondNS := namespace.ID("second")
	for i := 0; r.getShardIdx(firstNS) == r.getShardIdx(secondNS); i++ {
		secondNS = namespace.ID(fmt.Sprint(i))
	}
	for i := range 7 {
		r.getLocalLimiter(firstNS, fmt.Sprint(i)).unpin()
	}
	for i := range 3 {
		r.getLocalLimiter(secondNS, fmt.Sprint(i)).unpin()
	}
	state := cleanupState{nextShard: r.getShardIdx(firstNS), nextSweep: ts.Now().Add(time.Hour)}
	require.Equal(t, opts.BusyInterval, r.cleanupPass(&state))
	require.Len(t, r.getShard(firstNS).localLimiters, 5)
	require.Equal(t, opts.BusyInterval, r.cleanupPass(&state))
	require.Len(t, r.getShard(secondNS).localLimiters, 1)
	require.Len(t, r.getShard(firstNS).localLimiters, 5)
}

func TestCleanupSnapshotsConfigAndResetsAllocations(t *testing.T) {
	t.Parallel()
	r, ts := newTestReadiness(t, nil)
	reads := 0
	r.config.concurrencyRetention = func() time.Duration {
		reads++
		return time.Minute
	}
	for i := range 300 {
		lim := r.getConcurrencyLimiter(namespace.ID("ns"), fmt.Sprint(i))
		lim.tokens = 0
		lim.unpin()
	}
	state := cleanupState{nextSweep: ts.Now().Add(time.Hour)}
	require.Equal(t, defaultCleanupOptions.BusyInterval, r.cleanupPass(&state))
	require.Equal(t, 1, reads)
	require.Zero(t, r.getShard(namespace.ID("ns")).created)
	require.Equal(t, defaultCleanupOptions.IdleInterval, r.cleanupPass(&state))
	require.Equal(t, 2, reads)
	require.Zero(t, state.credits)
}
