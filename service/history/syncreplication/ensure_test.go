package syncreplication

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonsr "go.temporal.io/server/common/syncreplication"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeAdmin struct {
	adminservice.AdminServiceClient
	probeDown atomic.Bool // DescribeCluster (the breaker's reachability probe) fails while set
	probes   atomic.Int32
	calls  atomic.Int32
	delay  time.Duration
	result func(req *adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error)
	mu     sync.Mutex
	last   *adminservice.EnsureReplicatedRequest
}

func (f *fakeAdmin) EnsureReplicated(ctx context.Context, req *adminservice.EnsureReplicatedRequest, _ ...grpc.CallOption) (*adminservice.EnsureReplicatedResponse, error) {
	f.calls.Add(1)
	f.mu.Lock()
	f.last = req
	f.mu.Unlock()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r, err := f.result(req)
	if err != nil {
		return nil, err
	}
	return &adminservice.EnsureReplicatedResponse{Result: r}, nil
}

func (f *fakeAdmin) DescribeCluster(context.Context, *adminservice.DescribeClusterRequest, ...grpc.CallOption) (*adminservice.DescribeClusterResponse, error) {
	f.probes.Add(1)
	if f.probeDown.Load() {
		return nil, errors.New("unreachable")
	}
	return &adminservice.DescribeClusterResponse{}, nil
}

type fakeClients map[string]*fakeAdmin

func (f fakeClients) GetRemoteAdminClient(c string) (adminservice.AdminServiceClient, error) {
	if a, ok := f[c]; ok {
		return a, nil
	}
	return nil, errors.New("unknown cluster " + c)
}

func twoClusterNamespace(clusters ...string) *namespace.Namespace {
	rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: clusters[0], Clusters: clusters}
	return namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, 1)
}

func req(ns *namespace.Namespace, run string, count int64) EnsureRequest {
	return EnsureRequest{
		Namespace:      ns,
		Key:            definition.NewWorkflowKey("ns-id", "wf", run),
		VT:             &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: count},
		CurrentRunID:   run,
		CurrentCluster: "A",
		Timeout:        time.Second,
	}
}

func TestEnsureOKIsCachedAndSingleflighted(t *testing.T) {
	ResetConfirmedCacheForTest()
	b := &fakeAdmin{delay: 50 * time.Millisecond, result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	ns := twoClusterNamespace("A", "B")
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			r, err := Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r1", 1))
			require.NoError(t, err)
			require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, r)
		})
	}
	wg.Wait()
	require.Equal(t, int32(1), b.calls.Load(), "concurrent barriers for one transition share one round trip")
	require.True(t, IsConfirmed("A", ns, definition.NewWorkflowKey("ns-id", "wf", "r1"), req(ns, "r1", 1).VT, nil, ""))

	_, _ = Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r1", 1))
	require.Equal(t, int32(1), b.calls.Load(), "confirmed transitions are answered from memory")
	require.False(t, IsConfirmed("B", ns, definition.NewWorkflowKey("ns-id", "wf", "r1"), req(ns, "r1", 1).VT, nil, ""), "cache is per cluster")
}

func TestEnsureFailureIsNotCached(t *testing.T) {
	ResetConfirmedCacheForTest()
	var result atomic.Value
	result.Store(enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE)
	b := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return result.Load().(enumsspb.EnsureReplicatedResult), nil
	}}
	ns := twoClusterNamespace("A", "B")
	r, _ := Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r2", 1))
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, r)
	require.False(t, IsConfirmed("A", ns, definition.NewWorkflowKey("ns-id", "wf", "r2"), req(ns, "r2", 1).VT, nil, ""))
	result.Store(enumsspb.ENSURE_REPLICATED_RESULT_OK)
	r, _ = Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r2", 1))
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, r)
}

func TestEnsureRPCErrorAndTimeout(t *testing.T) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B")
	down := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return 0, errors.New("unreachable")
	}}
	r, err := Ensure(context.Background(), fakeClients{"B": down}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r3", 1))
	require.Error(t, err)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, r)

	slow := &fakeAdmin{delay: time.Hour, result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	rq := req(ns, "r4", 1)
	rq.Timeout = 50 * time.Millisecond
	start := time.Now()
	r, _ = Ensure(context.Background(), fakeClients{"B": slow}, metrics.NoopMetricsHandler, log.NewNoopLogger(), rq)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, r)
	require.Less(t, time.Since(start), time.Second, "the RPC is bounded by its timeout")
}

func TestEnsureAllPassivesMustConfirm(t *testing.T) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B", "C")
	ok := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	behind := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, nil
	}}
	r, _ := Ensure(context.Background(), fakeClients{"B": ok, "C": behind}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r5", 1))
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, r, "every failover target must have it")
}

func TestEnsureSingleClusterNamespaceIsTrivial(t *testing.T) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A")
	r, err := Ensure(context.Background(), fakeClients{}, metrics.NoopMetricsHandler, log.NewNoopLogger(), req(ns, "r6", 1))
	require.NoError(t, err)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, r)
}

func TestEnsureSendsRequesterCurrentRun(t *testing.T) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B")
	b := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	rq := req(ns, "x", 1)
	rq.CurrentRunID = "y"
	_, _ = Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), rq)
	require.Equal(t, "y", b.last.GetRequesterCurrentRunId(), "G15: the passive must learn the requester's current run")
	require.Equal(t, "A", b.last.GetRequesterCluster())

	rq = req(ns, "z", 1) // current == requested
	_, _ = Ensure(context.Background(), fakeClients{"B": b}, metrics.NoopMetricsHandler, log.NewNoopLogger(), rq)
	require.Empty(t, b.last.GetRequesterCurrentRunId())
}

func TestFailDispatchDue(t *testing.T) {
	now := time.Unix(1000, 0)
	hold := Pending{Key: ActDispatchKey(1), Barrier: &persistencespb.ReplicationBarrier{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL}}
	require.False(t, FailDispatchDue([]Pending{hold}, now.Add(time.Hour)), "default hold never fails")
	optIn := Pending{Key: ActDispatchKey(2), Barrier: &persistencespb.ReplicationBarrier{
		OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, FailDispatchAt: timestamppb.New(now.Add(time.Second))}}
	require.False(t, FailDispatchDue([]Pending{optIn}, now))
	require.True(t, FailDispatchDue([]Pending{hold, optIn}, now.Add(time.Second)))
}

func TestGuardConfirmationActiveOnlyConfirm(t *testing.T) {
	st, err := GuardConfirmation(enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil, true)
	require.NoError(t, err)
	require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, st, "active: CONFIRMED passes")

	st, err = GuardConfirmation(enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, nil, false)
	require.True(t, commonsr.IsUnconfirmedError(err), "demoted: never CONFIRMED")
	require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, st)

	st, err = GuardConfirmation(enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, nil, false)
	require.NoError(t, err)
	require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, st, "only CONFIRMED is guarded")

	boom := errors.New("boom")
	_, err = GuardConfirmation(enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, boom, false)
	require.ErrorIs(t, err, boom)
}

// TLA activeOnlyEnsure: only a cluster that is active in its OWN namespace view issues EnsureReplicated.
// A passive (or a demoted ex-active) asking the real active would be answered NOT_ACTIVE forever.
func TestEnsureOnlyIssuedByTheActive(t *testing.T) {
	ResetConfirmedCacheForTest()
	a := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
	ns := twoClusterNamespace("A", "B") // active A
	r := req(ns, "r-passive", 1)
	r.CurrentCluster = "B" // B is the passive in its own view
	got, err := Ensure(context.Background(), fakeClients{"A": a}, metrics.NoopMetricsHandler, log.NewNoopLogger(), r)
	require.NoError(t, err)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, got)
	require.Equal(t, int32(0), a.calls.Load(), "a passive never sends EnsureReplicated")
	require.False(t, IsConfirmed("B", r.Namespace, r.Key, r.VT, nil, ""))
}
