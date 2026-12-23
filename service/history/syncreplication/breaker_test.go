package syncreplication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/consts"
)

// PERF-BREAKER: an unreachable member is not hammered by every held consumer; a suppressed call is an
// ERROR (never a release); the member is probed again after the cooldown and released on its OK.
func TestBreakerSuppressesCallsToUnreachableMemberNeverReleases(t *testing.T) {
	ResetConfirmedCacheForTest()
	down := true
	b := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		if down {
			return 0, errors.New("unreachable")
		}
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	ns := twoClusterNamespace("A", "B")
	call := func(count int64) enumsspb.EnsureReplicatedResult {
		r, _ := Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r-brk", count))
		return r
	}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, call(1))
	require.Equal(t, int32(1), b.calls.Load())
	for i := range 50 {
		require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, call(int64(i+2)), "suppressed calls are ERROR, never OK")
	}
	require.Equal(t, int32(1), b.calls.Load(), "no RPC while cooling down")

	down = false
	time.Sleep(breakerBaseCooldown + 20*time.Millisecond)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, call(100), "probe after the cooldown")
	require.Equal(t, int32(2), b.calls.Load())
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, call(101), "closed again")
	require.Equal(t, int32(3), b.calls.Load())
}

// An answer (even ERROR / NOT_READY for one run) proves the member is reachable: no cooldown.
func TestBreakerIgnoresProtocolAnswers(t *testing.T) {
	ResetConfirmedCacheForTest()
	b := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_NOT_READY, nil
	}}
	ns := twoClusterNamespace("A", "B")
	for i := range 5 {
		_, _ = Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r-nr", int64(i+1)))
	}
	require.Equal(t, int32(5), b.calls.Load())
}

// PERF-4 requirement 1: the breaker half-opens ON ITS OWN. With FAIL-only traffic every new request is
// rejected before commit (PassiveDegraded), so no request ever probes the member; the background prober
// must close the breaker within a bound once the member heals.
func TestBreakerClosesOnItsOwnWithFailOnlyTraffic(t *testing.T) {
	ResetConfirmedCacheForTest()
	b := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return 0, errors.New("unreachable")
	}}
	b.probeDown.Store(true)
	shard := newBenchShard(true, b)
	shard.cfg.SyncReplicationPassiveHealthy = func(string) bool { return true }
	ns := shard.reg.ns
	clients := fakeClients{"B": b}
	for i := range unreachableAfter {
		// Each attempt waits out the cooldown so the call is really sent.
		time.Sleep(breakerMaxCooldown / 10)
		_, _ = Ensure(context.Background(), clients, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r-fo", int64(i+1)))
	}
	degraded, why := PassiveDegraded(shard, ns, "wf")
	require.True(t, degraded, "after %d transport failures the member counts as unreachable", unreachableAfter)
	require.Contains(t, why, "unreachable")

	// FAIL-only traffic: nothing calls Ensure any more. The member heals.
	b.probeDown.Store(false)
	require.Eventually(t, func() bool {
		d, _ := PassiveDegraded(shard, ns, "wf")
		return !d
	}, 3*breakerMaxCooldown, 20*time.Millisecond, "the background prober closes the breaker without any client request")
	require.Positive(t, b.probes.Load())
}

// PERF-4 requirement 3: a held queue task that finds the member's in-flight budget full fails fast with
// the non-counting expected retry (ErrTaskRetry), never a release and never a DLQ-counting error.
func TestHeldTaskFailFastIsExpectedRetry(t *testing.T) {
	ResetConfirmedCacheForTest()
	SetOverloadLimitsForTest(0, 1)
	defer SetOverloadLimitsForTest(0, 0)
	slow := &fakeAdmin{delay: 300 * time.Millisecond, result: okAdmin().result}
	shard := newBenchShard(true, slow)
	_, pending := benchInfo(1)
	done := make(chan error, 1)
	go func() {
		done <- AwaitReleased(context.Background(), shard, shard.reg.ns, definition.NewWorkflowKey("ns-id", "wf-slot1", "run"), "run", pending)
	}()
	time.Sleep(50 * time.Millisecond) // the first call holds the only slot
	err := AwaitReleased(context.Background(), shard, shard.reg.ns, definition.NewWorkflowKey("ns-id", "wf-slot2", "run"), "run", pending)
	require.ErrorIs(t, err, consts.ErrTaskRetry, "budget full: expected (non-counting) retry, not released")
	require.NoError(t, <-done)
}

// isoctl-v1 C3: once every required member is unreachable, a held-task retry does no per-attempt work
// (no Ensure, no lookups) and stays the non-counting expected retry.
func TestHeldTaskRetryAgainstUnreachableMemberDoesNoWork(t *testing.T) {
	ResetConfirmedCacheForTest()
	down := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return 0, errors.New("unreachable")
	}}
	down.probeDown.Store(true)
	shard := newBenchShard(true, down)
	_, pending := benchInfo(1)
	for i := range unreachableAfter {
		time.Sleep(breakerMaxCooldown / 10)
		_ = AwaitReleased(context.Background(), shard, shard.reg.ns, definition.NewWorkflowKey("ns-id", "wf-u"+string(rune('a'+i)), "run"), "run", pending)
	}
	require.True(t, MembersUnreachable(shard, shard.reg.ns, "wf"))
	calls := down.calls.Load()
	for i := range 100 {
		err := AwaitReleased(context.Background(), shard, shard.reg.ns, definition.NewWorkflowKey("ns-id", "wf-x"+string(rune('a'+i%26)), "run"), "run", pending)
		require.ErrorIs(t, err, consts.ErrTaskRetry)
	}
	require.Equal(t, calls, down.calls.Load(), "no EnsureReplicated while the member is unreachable")
}
