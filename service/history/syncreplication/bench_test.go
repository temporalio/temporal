package syncreplication

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Hot-path micro benchmarks (PERF-*). The fakes avoid gomock so the numbers measure the sync
// replication code, not the mock framework.

type benchMeta struct {
	cluster.Metadata
	current string
}

func (m benchMeta) GetCurrentClusterName() string { return m.current }
func (m benchMeta) ClusterNameForFailoverVersion(_ bool, v int64) string {
	switch v % 10 {
	case 2:
		return "B"
	case 3:
		return "C"
	default:
		return "A"
	}
}

type benchRegistry struct {
	namespace.Registry
	ns *namespace.Namespace
}

func (r *benchRegistry) GetNamespaceByID(namespace.ID) (*namespace.Namespace, error) {
	return r.ns, nil
}

type benchShard struct {
	historyi.ShardContext
	cfg     *configs.Config
	meta    *benchMeta
	reg     *benchRegistry
	ts      clock.TimeSource
	clients map[string]*fakeAdmin
}

func (s *benchShard) GetConfig() *configs.Config               { return s.cfg }
func (s *benchShard) GetClusterMetadata() cluster.Metadata     { return s.meta }
func (s *benchShard) GetNamespaceRegistry() namespace.Registry { return s.reg }
func (s *benchShard) GetLogger() log.Logger                    { return log.NewNoopLogger() }
func (s *benchShard) GetMetricsHandler() metrics.Handler       { return metrics.NoopMetricsHandler }
func (s *benchShard) GetTimeSource() clock.TimeSource          { return s.ts }
func (s *benchShard) GetRemoteAdminClient(c string) (adminservice.AdminServiceClient, error) {
	return fakeClients(s.clients).GetRemoteAdminClient(c)
}

func newBenchShard(enabled bool, admin *fakeAdmin) *benchShard {
	return &benchShard{
		cfg: &configs.Config{
			EnableSyncReplication:             dynamicconfig.GetBoolPropertyFnFilteredByNamespace(enabled),
			EnableTransitionHistory:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			SyncReplicationEnsureRPCTimeout:   dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Second),
			SyncReplicationReleaseHeldAsAsync: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
		},
		meta:    &benchMeta{current: "A"},
		reg:     &benchRegistry{ns: twoClusterNamespace("A", "B")},
		ts:      clock.NewRealTimeSource(),
		clients: map[string]*fakeAdmin{"B": admin},
	}
}

func okAdmin() *fakeAdmin {
	return &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}}
}

func benchInfo(n int) (*persistencespb.WorkflowExecutionInfo, []Pending) {
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory:   []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 1, TransitionCount: int64(n + 1)}},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{},
	}
	for i := range n {
		k := ActCompleteKey(int64(i + 5))
		if i == 0 {
			k = KeyStart
		}
		info.ReplicationBarriers[k] = &persistencespb.ReplicationBarrier{
			VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: int64(i + 1)},
			Deadline:            timestamppb.New(time.Now().Add(time.Hour)),
			OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
			OriginCluster:       "A",
		}
	}
	return info, WorkflowTaskBarriers(info)
}

// BenchmarkGateConfirmed: the gate for a run whose barriers are all confirmed in memory (every
// dispatch after the first round trip).
func BenchmarkGateConfirmed(b *testing.B) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	info, pending := benchInfo(3)
	var ctr atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		id := ctr.Add(1)
		key := definition.NewWorkflowKey("ns-id", "wf-"+strconv.FormatInt(id, 10), "run")
		if err := AwaitReleased(context.Background(), shard, shard.reg.ns, key, "run", pending); err != nil {
			b.Error(err)
			return
		}
		for pb.Next() {
			if len(Unreleased(shard, shard.reg.ns, key, info, pending, time.Now())) != 0 {
				b.Error("expected released")
				return
			}
		}
	})
}

// BenchmarkGateHeld: the gate for an unconfirmed barrier (held-task retry path, before the RPC).
func BenchmarkGateHeld(b *testing.B) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	info, pending := benchInfo(1)
	var ctr atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		id := ctr.Add(1)
		key := definition.NewWorkflowKey("ns-id", "wf-"+strconv.FormatInt(id, 10), "run")
		for pb.Next() {
			if len(Unreleased(shard, shard.reg.ns, key, info, pending, time.Now())) != 1 {
				b.Error("expected held")
				return
			}
		}
	})
}

// BenchmarkGateFeatureOff: the gate on a namespace with the feature off (must be ~free).
func BenchmarkGateFeatureOff(b *testing.B) {
	shard := newBenchShard(false, okAdmin())
	info, pending := benchInfo(1)
	key := definition.NewWorkflowKey("ns-id", "wf", "run")
	b.ReportAllocs()
	for b.Loop() {
		_ = Unreleased(shard, shard.reg.ns, key, info, pending, time.Now())
	}
}

// BenchmarkEnsureCacheHit: Ensure answered from the in-memory confirmation.
func BenchmarkEnsureCacheHit(b *testing.B) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B")
	r := req(ns, "r1", 1)
	clients := fakeClients{"B": okAdmin()}
	_, _ = Ensure(context.Background(), clients, metrics.NoopMetricsHandler, log.NewNoopLogger(), r)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = Ensure(context.Background(), clients, metrics.NoopMetricsHandler, log.NewNoopLogger(), r)
		}
	})
}

// BenchmarkEnsureRoundTrip: Ensure for distinct transitions with an in-process passive that answers OK
// at once (requester-side overhead of one barrier round trip: cache, singleflight, metrics, log).
func BenchmarkEnsureRoundTrip(b *testing.B) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B")
	clients := fakeClients{"B": okAdmin()}
	var ctr atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r := req(ns, "r", ctr.Add(1))
			if res, _ := Ensure(context.Background(), clients, metrics.NoopMetricsHandler, log.NewNoopLogger(), r); res != enumsspb.ENSURE_REPLICATED_RESULT_OK {
				b.Error(res)
				return
			}
		}
	})
}

// BenchmarkEnsureThreeMembersSlow: a 3-member namespace whose passives each take 5ms: serial fan-out
// costs the sum, parallel fan-out the max.
func BenchmarkEnsureThreeMembersSlow(b *testing.B) {
	ResetConfirmedCacheForTest()
	ns := twoClusterNamespace("A", "B", "C")
	slow := func() *fakeAdmin {
		return &fakeAdmin{delay: 5 * time.Millisecond, result: okAdmin().result}
	}
	clients := fakeClients{"B": slow(), "C": slow()}
	var ctr atomic.Int64
	for b.Loop() {
		r := req(ns, "r", ctr.Add(1))
		if res, _ := Ensure(context.Background(), clients, metrics.NoopMetricsHandler, log.NewNoopLogger(), r); res != enumsspb.ENSURE_REPLICATED_RESULT_OK {
			b.Fatal(res)
		}
	}
}

// BenchmarkAwaitReleasedSlowPassive: held consumers retrying against an unreachable passive (each RPC
// fails after 20ms): queue-worker time and RPCs per held-task attempt.
func BenchmarkAwaitReleasedSlowPassive(b *testing.B) {
	ResetConfirmedCacheForTest()
	slow := &fakeAdmin{delay: 20 * time.Millisecond, result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return 0, errors.New("passive unreachable")
	}}
	shard := newBenchShard(true, slow)
	_, pending := benchInfo(1)
	var ctr atomic.Int64
	b.ReportAllocs()
	b.SetParallelism(64)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := definition.NewWorkflowKey("ns-id", "wf-"+strconv.FormatInt(ctr.Add(1), 10), "run")
			_ = AwaitReleased(context.Background(), shard, shard.reg.ns, key, "run", pending)
		}
	})
	b.ReportMetric(float64(slow.calls.Load())/float64(b.N), "rpcs/op")
}

// BenchmarkHandleEnsureReplicatedLocalOK: the passive handler's fast path (the stream got there
// first). Uses the gomock world of passive_test.go, so absolute numbers include mock overhead.
func BenchmarkHandleEnsureReplicatedLocalOK(b *testing.B) {
	t := &testing.T{}
	w := &passiveWorld{activeIn: "A", current: "r1",
		runs: map[string]*runState{"r1": {history: []*persistencespb.VersionedTransition{vt(1, 5)}}}}
	shard, wcc, rep := w.setup(t)
	r := ensureReq("r1", vt(1, 5), "")
	b.ReportAllocs()
	for b.Loop() {
		resp, err := HandleEnsureReplicated(context.Background(), r, shard, wcc, rep, nil, log.NewNoopLogger())
		if err != nil || resp.GetResult() != enumsspb.ENSURE_REPLICATED_RESULT_OK {
			b.Fatal(resp.GetResult(), err)
		}
	}
}
