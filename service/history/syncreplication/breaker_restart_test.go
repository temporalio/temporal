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

// INV-BREAKER: the breaker state is process-global, but the clients its background prober uses belonged
// to whichever caller crossed the threshold. If that owner goes away (in-process service restart: its
// RPC factory is closed and every call on its clients fails with "client connection is closing"), the
// prober must not keep probing through the dead clients forever while the member is reachable through
// the live ones. Before the fix the breaker stayed open forever: FAIL starts were rejected before commit
// (PassiveDegraded) and held tasks skipped Ensure (MembersUnreachable), so nothing but the stale prober
// could ever close it. Live: cluster A after partition -> kill A -> start A -> failback (2026-12-18 08:19).
func partitionThenRestart(t *testing.T) (*benchShard, *fakeAdmin) {
	ResetConfirmedCacheForTest()
	// Old service instance: partitioned from B, then stopped: its clients never answer again.
	dead := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return 0, errors.New("grpc: the client connection is closing")
	}}
	dead.probeDown.Store(true)
	oldShard := newBenchShard(true, dead)
	oldShard.cfg.SyncReplicationPassiveHealthy = func(string) bool { return true }
	for i := range unreachableAfter {
		time.Sleep(breakerMaxCooldown / 10)
		_, _ = Ensure(context.Background(), oldShard, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(oldShard.reg.ns, "r-rs", int64(i+1)))
	}
	d, _ := PassiveDegraded(oldShard, oldShard.reg.ns, "wf")
	require.True(t, d, "partition: the member counts as unreachable")

	// New service instance in the same process (restart), network healed: B answers through the new clients.
	live := okAdmin()
	newShard := newBenchShard(true, live)
	newShard.cfg.SyncReplicationPassiveHealthy = func(string) bool { return true }
	return newShard, live
}

func TestBreakerClosesAfterRestartWithFailOnlyTraffic(t *testing.T) {
	newShard, live := partitionThenRestart(t)
	require.Eventually(t, func() bool {
		d, _ := PassiveDegraded(newShard, newShard.reg.ns, "wf") // FAIL-only traffic on the new instance
		return !d
	}, 4*breakerMaxCooldown+breakerProbeTimeout, 20*time.Millisecond,
		"the breaker closes once the member is reachable through the live clients, even though its prober started on a dead instance")
	require.Positive(t, live.probes.Load(), "the probe goes through the live clients")
}

func TestBreakerClosesAfterRestartWithHeldTasksOnly(t *testing.T) {
	newShard, live := partitionThenRestart(t)
	_, pending := benchInfo(1)
	require.Eventually(t, func() bool {
		err := AwaitReleased(context.Background(), newShard, newShard.reg.ns, definition.NewWorkflowKey("ns-id", "wf-held", "run"), "run", pending)
		if err != nil {
			require.ErrorIs(t, err, consts.ErrTaskRetry)
		}
		return err == nil
	}, 4*breakerMaxCooldown+breakerProbeTimeout, 20*time.Millisecond, "a held task is released once the member is reachable through the live clients")
	require.False(t, MembersUnreachable(newShard, newShard.reg.ns, "wf"))
	require.Positive(t, live.calls.Load()+live.probes.Load())
}

// The stale prober does not outlive its usefulness: with no demand it stops (bounded goroutine/RPC leak,
// e.g. a member removed from the replica set), and the next caller that sees the member unreachable
// starts a fresh one with its own clients.
func TestBreakerProberStopsWithoutDemandAndRestartsOnDemand(t *testing.T) {
	newShard, live := partitionThenRestart(t)
	breakerProberIdle.Store(int64(500 * time.Millisecond))
	defer breakerProberIdle.Store(int64(defaultBreakerProberIdle))
	time.Sleep(500*time.Millisecond + 2*breakerMaxCooldown + breakerProbeTimeout)
	breaker.mu.Lock()
	st := breaker.state[breakerKey("A", newShard.reg.ns.ID().String(), "B")]
	require.NotNil(t, st)
	require.False(t, st.prober, "no demand: the prober stopped")
	breaker.mu.Unlock()
	require.Eventually(t, func() bool {
		d, _ := PassiveDegraded(newShard, newShard.reg.ns, "wf")
		return !d
	}, 4*breakerMaxCooldown+breakerProbeTimeout, 20*time.Millisecond, "demand restarts a prober on live clients")
	require.Positive(t, live.probes.Load())
}
