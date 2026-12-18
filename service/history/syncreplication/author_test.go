package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

// The receiving-side release derives the barrier's author from the barrier's own versioned transition
// (TLA refinement of the completion-barrier origin bug). A completion barrier written by B after a
// forced failover (version 2 = B) but carrying a stale stored origin "A" must NOT be released
// receiver-side on B (B is the author), and IS released receiver-side on A once A has it.
func TestBarrierAuthorDerivedFromVersionAfterForcedFailover(t *testing.T) {
	ctrl := gomock.NewController(t)
	meta := cluster.NewMockMetadata(ctrl)
	meta.EXPECT().ClusterNameForFailoverVersion(true, int64(1)).Return("A").AnyTimes()
	meta.EXPECT().ClusterNameForFailoverVersion(true, int64(2)).Return("B").AnyTimes()
	capture := metricstest.NewCaptureHandler()
	rec := capture.StartCapture()
	defer capture.StopCapture(rec)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetClusterMetadata().Return(meta).AnyTimes()
	shard.EXPECT().GetMetricsHandler().Return(capture).AnyTimes()
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()

	now := time.Unix(1000, 0)
	key := definition.NewWorkflowKey("ns", "wf", "run")
	vt := &persistencespb.VersionedTransition{NamespaceFailoverVersion: 2, TransitionCount: 10}
	history := []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 1, TransitionCount: 9}, vt}
	staleOrigin := &persistencespb.ReplicationBarrier{VersionedTransition: vt, OriginCluster: "A",
		OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, Deadline: nil}

	author := BarrierAuthor(shard, key, ChildCompleteKey(6), staleOrigin)
	require.Equal(t, "B", author, "author = owner of the barrier's failover version")
	require.Len(t, rec.Snapshot()[metrics.SyncReplicationBarrierOriginMismatch.Name()], 1, "stored origin != derived author is counted")

	// The bug: by the stored origin, B would release its OWN unconfirmed barrier receiver-side.
	require.Equal(t, ReleasedReceiverSide, LocalRelease(staleOrigin, false, "B", history, now))
	// Derived author: held on B until confirmed...
	require.Equal(t, NotReleased, LocalReleaseByAuthor(staleOrigin, false, "B", author, history, now))
	// ...and released receiver-side on A, which did not write it, once A has it.
	require.Equal(t, ReleasedReceiverSide, LocalReleaseByAuthor(staleOrigin, false, "A", author, history, now))
	require.Equal(t, NotReleased, LocalReleaseByAuthor(staleOrigin, false, "A", author, history[:1], now), "A lacks it: held")

	// Same for every kind: a start barrier written by A (version 1) with no stored origin.
	start := &persistencespb.ReplicationBarrier{VersionedTransition: history[0]}
	require.Equal(t, "A", BarrierAuthor(shard, key, KeyStart, start))
	require.Equal(t, ReleasedReceiverSide, LocalReleaseByAuthor(start, false, "B", "A", history, now))
	require.Len(t, rec.Snapshot()[metrics.SyncReplicationBarrierOriginMismatch.Name()], 1, "no stored origin: no mismatch")
}
