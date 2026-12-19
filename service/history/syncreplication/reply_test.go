package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// RT-4: replies follow the REQUEST's mode, whoever wrote or released the barrier.
func TestDecideReplyFollowsRequestMode(t *testing.T) {
	ResetConfirmedCacheForTest()
	shard := newBenchShard(true, okAdmin())
	ns := twoClusterNamespace("A", "B")
	shard.reg.ns = ns
	key := definition.NewWorkflowKey("ns-id", "wf-rt4", "run")
	vt := &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1}
	now := time.Now()
	fail, async := enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	in := func(b *persistencespb.ReplicationBarrier) ReleaseInput {
		return ReleaseInput{Shard: shard, View: ns, Key: key, Purpose: KeyStart, Barrier: b,
			History: []*persistencespb.VersionedTransition{vt}, Active: true, Now: now}
	}
	asyncPastDeadline := func() *persistencespb.ReplicationBarrier {
		return &persistencespb.ReplicationBarrier{VersionedTransition: vt, OnUnavailable: async,
			Deadline: timestamppb.New(now.Add(-time.Second)), OriginCluster: "A"}
	}
	asyncReleased := func() *persistencespb.ReplicationBarrier {
		return &persistencespb.ReplicationBarrier{VersionedTransition: vt, OnUnavailable: async, AsyncReleased: true,
			Deadline: timestamppb.New(now.Add(time.Hour)), OriginCluster: "A"}
	}
	failHeld := func() *persistencespb.ReplicationBarrier {
		return &persistencespb.ReplicationBarrier{VersionedTransition: vt, OnUnavailable: fail,
			Deadline: timestamppb.New(now.Add(time.Hour)), OriginCluster: "A"}
	}

	// Not confirmed.
	d := decideReply(in(asyncPastDeadline()), fail, 2*time.Second)
	require.False(t, d.Done, "FAIL request on an ASYNC barrier past its deadline must barrier, never async_fallback")
	require.Equal(t, fail, d.Barrier.GetOnUnavailable())
	require.False(t, d.Barrier.GetAsyncReleased())
	require.Equal(t, vt, d.Barrier.GetVersionedTransition())
	require.True(t, d.Barrier.GetDeadline().AsTime().After(now))

	d = decideReply(in(asyncReleased()), fail, 2*time.Second)
	require.False(t, d.Done, "FAIL request on an async-released barrier must barrier")
	require.Equal(t, fail, d.Barrier.GetOnUnavailable())

	d = decideReply(in(asyncReleased()), async, 2*time.Second)
	require.True(t, d.Done)
	require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, d.Status, "only an ASYNC request may get async_fallback")

	d = decideReply(in(failHeld()), async, 2*time.Second)
	require.False(t, d.Done)
	require.Equal(t, async, d.Barrier.GetOnUnavailable(), "ASYNC request waits with its own mode")
	require.False(t, d.MayMarkAsync, "never durably async-release another request's FAIL barrier")

	d = decideReply(in(failHeld()), fail, 2*time.Second)
	require.False(t, d.Done)
	require.Equal(t, fail, d.Barrier.GetOnUnavailable())

	// Confirmed (durably by B): CONFIRMED for every request mode, even when the stored ASYNC barrier was
	// released by its deadline first (the hammer's 142 FAIL "async_fallback" replies).
	for _, mk := range []func() *persistencespb.ReplicationBarrier{asyncPastDeadline, asyncReleased, failHeld} {
		for _, mode := range []enumsspb.SyncReplicationOnUnavailable{fail, async} {
			b := mk()
			b.ConfirmedClusters = []string{"A", "B"}
			d := decideReply(in(b), mode, 2*time.Second)
			require.True(t, d.Done)
			require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, d.Status)
		}
	}
}
