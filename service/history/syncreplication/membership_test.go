package syncreplication

import (
	"context"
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
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SRV-MEMBER (review item from the TLA+ owner): a confirmation collected while the namespace's replica
// set was {A,B} must not satisfy a barrier after C joins (migration / passive migration). Confirmations
// are keyed per member and the gate recomputes "every CURRENT member except me confirmed".
func TestConfirmationIsPerMemberAndRecomputedAgainstCurrentSet(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	cAdmin := okAdmin()
	shard.clients["C"] = cAdmin
	key := definition.NewWorkflowKey("ns-id", "wf-member", "run")
	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		Deadline:            timestamppb.New(time.Now().Add(time.Hour)),
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
		OriginCluster:       "A",
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory:   []*persistencespb.VersionedTransition{b.GetVersionedTransition()},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{KeyStart: b},
	}
	pending := WorkflowTaskBarriers(info)

	// Replica set {A,B}: B confirms, the gate releases.
	nsAB := twoClusterNamespace("A", "B")
	shard.reg.ns = nsAB
	require.NoError(t, AwaitReleased(context.Background(), shard, nsAB, key, "run", pending))
	require.Empty(t, Unreleased(shard, nsAB, key, info, pending, time.Now()))

	// C joins: {A,B,C}. B's old confirmation alone must NOT release.
	nsABC := twoClusterNamespace("A", "B", "C")
	shard.reg.ns = nsABC
	require.Len(t, Unreleased(shard, nsABC, key, info, pending, time.Now()), 1, "confirmation from {B} must not satisfy {B,C}")

	// The barrier only asks the member that has not confirmed yet (C), then releases.
	bCalls := shard.clients["B"].calls.Load()
	require.NoError(t, AwaitReleased(context.Background(), shard, nsABC, key, "run", pending))
	require.Equal(t, bCalls, shard.clients["B"].calls.Load(), "B already confirmed this transition: not asked again")
	require.Equal(t, int32(1), cAdmin.calls.Load())
	require.Empty(t, Unreleased(shard, nsABC, key, info, pending, time.Now()))

	// A durable `confirmed` flag (written while the set was smaller) never releases on its own.
	ResetConfirmedCacheForTest()
	b.Confirmed = true
	require.Len(t, Unreleased(shard, nsABC, key, info, pending, time.Now()), 1)
	// Durable per-member confirmations count only for current members.
	b.ConfirmedClusters = []string{"B"}
	require.Len(t, Unreleased(shard, nsABC, key, info, pending, time.Now()), 1)
	b.ConfirmedClusters = []string{"B", "C"}
	require.Empty(t, Unreleased(shard, nsABC, key, info, pending, time.Now()))
}

// G17 with three members: the receiving side (I have a transition another member authored) releases
// only once every member other than the author and me confirmed it too.
func TestReceiverSideReleaseNeedsTheThirdMember(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	shard.meta.current = "B"
	cAdmin := &fakeAdmin{result: func(*adminservice.EnsureReplicatedRequest) (enumsspb.EnsureReplicatedResult, error) {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, nil
	}}
	shard.clients["C"] = cAdmin
	aAdmin := okAdmin()
	shard.clients["A"] = aAdmin
	// B is active now (failover A->B); the barrier's transition was authored by A (version 1).
	nsABC := twoClusterNamespace("B", "A", "C")
	shard.reg.ns = nsABC
	key := definition.NewWorkflowKey("ns-id", "wf-recv", "run")
	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
		OriginCluster:       "A",
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory:   []*persistencespb.VersionedTransition{b.GetVersionedTransition()},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{KeyStart: b},
	}
	pending := WorkflowTaskBarriers(info)
	held := Unreleased(shard, nsABC, key, info, pending, time.Now())
	require.Len(t, held, 1, "C has not confirmed A's transition")
	require.Error(t, AwaitReleased(context.Background(), shard, nsABC, key, "run", held))
	require.Zero(t, aAdmin.calls.Load(), "the author counts as confirmed (G17): never asked")

	// Two members: unchanged (author + me is the whole set).
	nsAB := twoClusterNamespace("B", "A")
	shard.reg.ns = nsAB
	require.Empty(t, Unreleased(shard, nsAB, key, info, pending, time.Now()))

	// C confirms: released.
	cAdmin.result = okAdmin().result
	shard.reg.ns = nsABC
	require.NoError(t, AwaitReleased(context.Background(), shard, nsABC, key, "run", held))
	require.Empty(t, Unreleased(shard, nsABC, key, info, pending, time.Now()))
	_ = metrics.NoopMetricsHandler
	_ = log.NewNoopLogger
}

// SRV-5-R (d) / TLA PassiveVisibleCloseIsFinal: a NON-active cluster releases a transition another
// member authored (its local readers, e.g. close visibility) only once the active's durable per-member
// record covers every current member other than itself and the author. With two members that set is
// empty (unchanged two-member rule).
func TestPassiveLocalReleaseNeedsDurableMemberSet(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	shard.cfg.SyncReplicationPassiveReleaseFromMark = func(string) bool { return true }
	shard.meta.current = "C" // C is a passive; A is active and authored the close
	nsABC := twoClusterNamespace("A", "B", "C")
	shard.reg.ns = nsABC
	key := definition.NewWorkflowKey("ns-id", "wf-pl", "run")
	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 4},
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory:   []*persistencespb.VersionedTransition{b.GetVersionedTransition()},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{KeyClose: b},
	}
	pending := CloseBarriers(info)
	require.Len(t, Unreleased(shard, nsABC, key, info, pending, time.Now()), 1, "B not known to have the close")
	b.ConfirmedClusters = []string{"A", "C"}
	require.Len(t, Unreleased(shard, nsABC, key, info, pending, time.Now()), 1, "durable set lacks B")
	b.ConfirmedClusters = []string{"A", "B", "C"}
	require.Empty(t, Unreleased(shard, nsABC, key, info, pending, time.Now()))
	// A member added later (D) is not covered: held again until the active re-marks (liveness re-mark).
	shard.reg.ns = twoClusterNamespace("A", "B", "C", "D")
	require.Len(t, Unreleased(shard, shard.reg.ns, key, info, pending, time.Now()), 1)
	// Two members: the old rule.
	b.ConfirmedClusters = nil
	shard.reg.ns = twoClusterNamespace("A", "C")
	require.Empty(t, Unreleased(shard, shard.reg.ns, key, info, pending, time.Now()))
}

// With history.syncReplicationPassiveReleaseFromMark off (default), a non-active member never releases
// from the durable mark, even a full one; with two members the receiving-side rule still applies.
func TestPassiveReleaseFromMarkFlagOff(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	shard.meta.current = "C"
	shard.reg.ns = twoClusterNamespace("A", "B", "C")
	key := definition.NewWorkflowKey("ns-id", "wf-off", "run")
	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 4},
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
		ConfirmedClusters:   []string{"A", "B", "C"},
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory:   []*persistencespb.VersionedTransition{b.GetVersionedTransition()},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{KeyClose: b},
	}
	pending := CloseBarriers(info)
	require.Len(t, Unreleased(shard, shard.reg.ns, key, info, pending, time.Now()), 1)
	shard.reg.ns = twoClusterNamespace("A", "C")
	require.Empty(t, Unreleased(shard, shard.reg.ns, key, info, pending, time.Now()), "two members: receiving side")
}

// F-HO-6: when this cluster is the only member of its current view, every barrier releases at once
// (start, close, update): no masked reader or held consumer is left behind after the member list shrinks.
func TestSoleMemberReleasesImmediately(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	shard.meta.current = "B"
	key := definition.NewWorkflowKey("ns-id", "wf-sole", "run")
	mk := func(v int64) *persistencespb.ReplicationBarrier {
		return &persistencespb.ReplicationBarrier{
			VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: v, TransitionCount: 4},
			OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
		}
	}
	info := &persistencespb.WorkflowExecutionInfo{
		TransitionHistory: []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 2, TransitionCount: 4}},
		ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{
			KeyClose: mk(2), KeyStart: mk(2), commonsr.UpdateKey("u1", true): mk(2), commonsr.UpdateKey("u2", true): mk(2),
		},
	}
	nsV2 := func(clusters ...string) *namespace.Namespace {
		rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: clusters[0], Clusters: clusters}
		return namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, 2)
	}
	// {A,B}, B active at version 2: held (A has not confirmed).
	shard.reg.ns = nsV2("B", "A")
	require.Len(t, Unreleased(shard, shard.reg.ns, key, info, CloseBarriers(info), time.Now()), 1)
	require.Len(t, Unreleased(shard, shard.reg.ns, key, info, WorkflowTaskBarriers(info), time.Now()), 3)
	// A removed: {B}. Everything releases, without any round trip.
	shard.reg.ns = nsV2("B")
	require.Empty(t, Unreleased(shard, shard.reg.ns, key, info, CloseBarriers(info), time.Now()))
	require.Empty(t, Unreleased(shard, shard.reg.ns, key, info, WorkflowTaskBarriers(info), time.Now()))
}
