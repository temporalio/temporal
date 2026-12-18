package syncreplication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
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
