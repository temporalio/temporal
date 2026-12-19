package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeMS struct {
	info    *persistencespb.WorkflowExecutionInfo
	version int64
}

func (f *fakeMS) GetExecutionInfo() *persistencespb.WorkflowExecutionInfo { return f.info }
func (f *fakeMS) GetCurrentVersion() int64                                { return f.version }
func (f *fakeMS) NextTransitionCount() int64 {
	h := f.info.GetTransitionHistory()
	if len(h) == 0 {
		return 1
	}
	return h[len(h)-1].GetTransitionCount() + 1
}

func vt(v, c int64) *persistencespb.VersionedTransition {
	return &persistencespb.VersionedTransition{NamespaceFailoverVersion: v, TransitionCount: c}
}

func TestAddBarrierUsesNextTransition(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	b := AddBarrier(ms, KeyStart, Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, Timeout: 2 * time.Second, OriginCluster: "A"}, now)
	require.Equal(t, vt(1, 1), b.GetVersionedTransition(), "a brand-new run commits as transition 1")
	require.True(t, now.Add(2*time.Second).Equal(b.GetDeadline().AsTime()))
	require.Equal(t, "A", b.GetOriginCluster())

	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 7)}
	ms.version = 2 // after failover
	b = AddBarrier(ms, ActDispatchKey(5), Spec{Timeout: time.Second}, now)
	require.Equal(t, vt(2, 8), b.GetVersionedTransition(), "next transition: current version, count+1")
}

func TestOnActivityClosed(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{vt(1, 3)}}, version: 1}

	OnActivityClosed(ms, 9, time.Second, now, "A")
	require.Empty(t, ms.info.GetReplicationBarriers(), "non-replicated activity: no-op")

	AddBarrier(ms, ActDispatchKey(9), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, OriginCluster: "A"}, now)
	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 4)}
	OnActivityClosed(ms, 9, time.Second, now, "A")
	require.NotContains(t, ms.info.GetReplicationBarriers(), ActDispatchKey(9))
	c := ms.info.GetReplicationBarriers()[ActCompleteKey(9)]
	require.NotNil(t, c, "completion barrier holds the reacting workflow task")
	require.Equal(t, vt(1, 5), c.GetVersionedTransition())
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, c.GetOnUnavailable(), "mode carries over")
	require.Equal(t, "A", c.GetOriginCluster())

	got := WorkflowTaskBarriers(ms.info)
	require.Len(t, got, 1)
	require.Equal(t, ActCompleteKey(9), got[0].Key)
	require.Empty(t, ActivityTaskBarriers(ms.info, 9))
}

func TestLocalReleaseRules(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	history := []*persistencespb.VersionedTransition{vt(1, 5), vt(2, 9)}
	base := func(mut func(b *persistencespb.ReplicationBarrier)) *persistencespb.ReplicationBarrier {
		b := &persistencespb.ReplicationBarrier{
			VersionedTransition: vt(1, 3),
			Deadline:            timestamppb.New(now.Add(time.Second)),
			OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
			OriginCluster:       "A",
		}
		if mut != nil {
			mut(b)
		}
		return b
	}

	require.Equal(t, NotReleased, LocalRelease(base(nil), false, "A", history, now), "origin, unconfirmed, FAIL: held")
	require.Equal(t, ReleasedConfirmed, LocalRelease(base(nil), true, "A", history, now))
	require.Equal(t, NotReleased, LocalRelease(base(func(b *persistencespb.ReplicationBarrier) { b.Confirmed = true }), false, "A", history, now), "the legacy durable bool records no members: never releases on its own (SRV-MEMBER)")
	require.Equal(t, ReleasedAsync, LocalRelease(base(func(b *persistencespb.ReplicationBarrier) { b.AsyncReleased = true }), false, "A", history, now))

	// FAIL never releases by time.
	require.Equal(t, NotReleased, LocalRelease(base(nil), false, "A", history, now.Add(time.Hour)))
	// ASYNC releases at its deadline (monotonic: time only moves forward).
	async := base(func(b *persistencespb.ReplicationBarrier) {
		b.OnUnavailable = enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	})
	require.Equal(t, NotReleased, LocalRelease(async, false, "A", history, now))
	require.Equal(t, ReleasedDeadline, LocalRelease(async, false, "A", history, now.Add(time.Second)))

	// G13: receiving side — written by another cluster and present locally.
	require.Equal(t, ReleasedReceiverSide, LocalRelease(base(nil), false, "B", history, now))
	notHere := base(func(b *persistencespb.ReplicationBarrier) { b.VersionedTransition = vt(1, 6) }) // not on this lineage
	require.Equal(t, NotReleased, LocalRelease(notHere, false, "B", history, now), "missing locally: still held")
	diverged := base(func(b *persistencespb.ReplicationBarrier) { b.VersionedTransition = vt(3, 4) })
	require.Equal(t, NotReleased, LocalRelease(diverged, false, "B", history, now))
}

func TestHasTransition(t *testing.T) {
	t.Parallel()
	history := []*persistencespb.VersionedTransition{vt(1, 5), vt(2, 9)}
	require.True(t, HasTransition(history, vt(1, 1)))
	require.True(t, HasTransition(history, vt(1, 5)))
	require.True(t, HasTransition(history, vt(2, 9)))
	require.False(t, HasTransition(history, vt(2, 10)), "behind")
	require.False(t, HasTransition(history, vt(1, 6)), "count beyond the version's range: other lineage")
	require.False(t, HasTransition(history, vt(3, 1)), "newer version")
	require.False(t, HasTransition(nil, vt(1, 1)))
}

func TestKeyKind(t *testing.T) {
	t.Parallel()
	require.Equal(t, "start", KeyKind(KeyStart))
	require.Equal(t, "act-dispatch", KeyKind(ActDispatchKey(5)))
	require.Equal(t, "act-complete", KeyKind(ActCompleteKey(5)))
	require.Equal(t, "other", KeyKind("x"))
}

func TestOnChildClosed(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{vt(1, 3)}}, version: 1}
	OnChildClosed(ms, 7, true, time.Second, now, "A")
	require.Empty(t, ms.info.GetReplicationBarriers(), "non-replicated child: no-op")

	AddBarrier(ms, ChildDispatchKey(7), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, OriginCluster: "A"}, now)
	require.Len(t, ChildTaskBarriers(ms.info, 7), 1)
	require.Empty(t, WorkflowTaskBarriers(ms.info), "a dispatch barrier does not hold the workflow task")

	OnChildClosed(ms, 7, true, time.Second, now, "A")
	require.Empty(t, ChildTaskBarriers(ms.info, 7))
	got := WorkflowTaskBarriers(ms.info)
	require.Len(t, got, 1)
	require.Equal(t, ChildCompleteKey(7), got[0].Key, "the parent's reaction to the child's result is held")
	require.Equal(t, "child-complete", KeyKind(got[0].Key))

	AddBarrier(ms, ChildDispatchKey(9), Spec{OriginCluster: "A"}, now)
	OnChildClosed(ms, 9, false, time.Second, now, "A")
	require.NotContains(t, ms.info.GetReplicationBarriers(), ChildCompleteKey(9), "child never started: nothing to hold")
	require.NotContains(t, ms.info.GetReplicationBarriers(), ChildDispatchKey(9))
}

func TestFailDispatchAt(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	b := AddBarrier(ms, ActDispatchKey(1), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL}, now)
	require.Nil(t, b.GetFailDispatchAt(), "default: hold, no fail-dispatch time")
	b = AddBarrier(ms, ActDispatchKey(2), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, FailDispatchAfter: 3 * time.Second}, now)
	require.True(t, now.Add(3*time.Second).Equal(b.GetFailDispatchAt().AsTime()))
}

func TestCloseBarrierAndRunSpec(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	require.False(t, ms.info.GetSyncReplicated())
	require.Empty(t, CloseBarriers(ms.info))

	// No start barrier (run replicated only through commands): close holds (FAIL).
	spec := SpecFromRun(ms.info, 5*time.Second, "A")
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, spec.OnUnavailable)
	require.Equal(t, 5*time.Second, spec.Timeout)
	require.Equal(t, "A", spec.OriginCluster)

	// The run's start mode carries over to its close.
	AddBarrier(ms, KeyStart, Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, Timeout: time.Second, OriginCluster: "A"}, now)
	require.True(t, ms.info.GetSyncReplicated(), "any barrier marks the run replicated")
	spec = SpecFromRun(ms.info, 5*time.Second, "B")
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, spec.OnUnavailable)
	require.Equal(t, "B", spec.OriginCluster)

	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 9)}
	AddBarrier(ms, KeyClose, spec, now)
	got := CloseBarriers(ms.info)
	require.Len(t, got, 1)
	require.Equal(t, KeyClose, got[0].Key)
	require.Equal(t, vt(1, 10), got[0].Barrier.GetVersionedTransition())
	require.Equal(t, "close", KeyKind(KeyClose))
}

// A completion barrier is written by the cluster that closes the activity / child. After a failover
// that is the new active: it must carry ITS origin, or it would be released there by the
// receiving-side rule without any confirmation (found by the harness, pc-partition-force-failover;
// ported from michaely/syncrepl-children 688431176a).
func TestCompletionBarrierOriginIsTheClosingCluster(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{vt(1, 3)}}, version: 2}
	AddBarrier(ms, ChildDispatchKey(5), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, OriginCluster: "A"}, now)
	AddBarrier(ms, ActDispatchKey(6), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, OriginCluster: "A"}, now)
	OnChildClosed(ms, 5, true, time.Second, now, "B")
	OnActivityClosed(ms, 6, time.Second, now, "B")
	for _, k := range []string{ChildCompleteKey(5), ActCompleteKey(6)} {
		b := ms.info.GetReplicationBarriers()[k]
		require.Equal(t, "B", b.GetOriginCluster(), k)
		// B wrote the transition and has it locally: it must NOT be released receiver-side on B.
		hist := append(ms.info.GetTransitionHistory(), b.GetVersionedTransition())
		require.Equal(t, NotReleased, LocalRelease(b, false, "B", hist, now), k)
	}
}
