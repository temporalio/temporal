package syncreplication

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

// Operator escape hatch history.syncReplicationReleaseHeldAsAsync: with the switch on, a held barrier
// is released by durably writing async_released on the ACTIVE (no EnsureReplicated is sent to the lost
// passive); the release is monotonic (switch off again: still released); a passive never writes it.
func TestOperatorReleaseHeldAsAsync(t *testing.T) {
	ctrl := gomock.NewController(t)
	switchOn := true
	cfg := &configs.Config{
		SyncReplicationReleaseHeldAsAsync: func(string) bool { return switchOn },
		SyncReplicationEnsureRPCTimeout:   dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Second),
	}
	meta := cluster.NewMockMetadata(ctrl)
	current := "A"
	meta.EXPECT().GetCurrentClusterName().DoAndReturn(func() string { return current }).AnyTimes()
	ns := twoClusterNamespace("A", "B") // A active, B passive
	registry := namespace.NewMockRegistry(ctrl)
	registry.EXPECT().GetNamespaceByID(gomock.Any()).Return(ns, nil).AnyTimes()
	capture := metricstest.NewCaptureHandler()
	rec := capture.StartCapture()
	defer capture.StopCapture(rec)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(cfg).AnyTimes()
	shard.EXPECT().GetClusterMetadata().Return(meta).AnyTimes()
	shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
	shard.EXPECT().GetMetricsHandler().Return(capture).AnyTimes()
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
	// No GetRemoteAdminClient expectation: any EnsureReplicated attempt fails the test.

	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 3},
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
	}
	info := &persistencespb.WorkflowExecutionInfo{ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{KeyClose: b}}
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().MarkSyncReplicationStateUpdated().Times(1) // the marker write is a real (replicated) transition
	calls := 0
	RegisterDurableReleaser(shard, func(_ context.Context, _ definition.WorkflowKey, keys []string) ([]string, error) {
		calls++
		return MarkBarriersAsyncReleased(ms, keys), nil // the engine runs this inside a workflow transaction
	})
	defer UnregisterDurableReleaser(shard)

	key := definition.NewWorkflowKey("ns-id", "wf", "run")
	held := []Pending{{Key: KeyClose, Barrier: b}}
	require.NoError(t, AwaitReleased(context.Background(), shard, ns, key, "", held))
	require.Equal(t, 1, calls)
	require.True(t, b.GetAsyncReleased(), "async_released written durably")
	require.Len(t, rec.Snapshot()[metrics.SyncReplicationOperatorAsyncRelease.Name()], 1)

	// Monotonic: the operator turns the switch off; the barrier stays released by its own marker.
	switchOn = false
	require.Equal(t, ReleasedAsync, LocalRelease(b, false, "A", nil, time.Now()))
	// Idempotent: a second release changes nothing (no second metric).
	switchOn = true
	require.NoError(t, AwaitReleased(context.Background(), shard, ns, key, "", held))
	require.Len(t, rec.Snapshot()[metrics.SyncReplicationOperatorAsyncRelease.Name()], 1)

	// A passive never writes the marker (it receives it by replication): held, nothing written.
	current = "B"
	b2 := &persistencespb.ReplicationBarrier{VersionedTransition: b.GetVersionedTransition()}
	info.ReplicationBarriers[KeyStart] = b2
	require.Error(t, AwaitReleased(context.Background(), shard, ns, key, "", []Pending{{Key: KeyStart, Barrier: b2}}))
	require.False(t, b2.GetAsyncReleased())
	require.Equal(t, 2, calls)
}
