package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

func TestMergeSignalBarrier(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	fail := enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL
	async := enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{vt(1, 3)}}, version: 1}

	got := MergeSignalBarrier(ms, Spec{OnUnavailable: fail, Timeout: 5 * time.Second, OriginCluster: "A"}, now)
	require.Equal(t, vt(1, 4), got, "the signal's own transition")

	// A later ASYNC signal with a shorter deadline: transition moves forward, FAIL and the longer deadline are kept.
	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 6)}
	got = MergeSignalBarrier(ms, Spec{OnUnavailable: async, Timeout: time.Second, OriginCluster: "A"}, now)
	require.Equal(t, vt(1, 7), got)
	b := ms.info.GetReplicationBarriers()[KeySignal]
	require.Equal(t, vt(1, 7), b.GetVersionedTransition(), "latest transition covers the earlier signals")
	require.Equal(t, fail, b.GetOnUnavailable(), "FAIL wins over ASYNC")
	require.True(t, now.Add(5*time.Second).Equal(b.GetDeadline().AsTime()), "latest deadline wins")
	require.Len(t, ms.info.GetReplicationBarriers(), 1, "one merged barrier per run")

	// A released (async) barrier does not leak its settings into a fresh signal.
	b.AsyncReleased = true
	b.OnUnavailable = async
	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 9)}
	MergeSignalBarrier(ms, Spec{OnUnavailable: fail, Timeout: time.Second, OriginCluster: "A"}, now)
	b = ms.info.GetReplicationBarriers()[KeySignal]
	require.False(t, b.GetAsyncReleased(), "a fresh signal is held again")
	require.Equal(t, fail, b.GetOnUnavailable())
	require.True(t, now.Add(time.Second).Equal(b.GetDeadline().AsTime()))
}

func TestSignalBarriersHoldWorkflowTask(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	MergeSignalBarrier(ms, Spec{Timeout: time.Second}, now)
	AddBarrier(ms, SignalDispatchKey(5), Spec{Timeout: time.Second}, now)
	AddBarrier(ms, CancelDispatchKey(6), Spec{Timeout: time.Second}, now)
	AddBarrier(ms, SignalCompleteKey(7), Spec{Timeout: time.Second}, now)
	AddBarrier(ms, CancelCompleteKey(8), Spec{Timeout: time.Second}, now)
	var keys []string
	for _, p := range WorkflowTaskBarriers(ms.info) {
		keys = append(keys, p.Key)
	}
	require.ElementsMatch(t, []string{KeySignal, SignalCompleteKey(7), CancelCompleteKey(8)}, keys,
		"signal + external results hold the WFT; dispatch barriers do not")
	require.Len(t, ExternalRequestBarriers(ms.info, true, 5), 1)
	require.Len(t, ExternalRequestBarriers(ms.info, false, 6), 1)
	require.Empty(t, ExternalRequestBarriers(ms.info, true, 6))
	require.Equal(t, "signal", KeyKind(KeySignal))
	require.Equal(t, "signal-dispatch", KeyKind(SignalDispatchKey(5)))
	require.Equal(t, "cancel-complete", KeyKind(CancelCompleteKey(8)))
}

func TestOnExternalRequestClosed(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	OnExternalRequestClosed(ms, true, 5, true, time.Second, now)
	require.Empty(t, ms.info.GetReplicationBarriers(), "not replicated: no-op")

	AddBarrier(ms, SignalDispatchKey(5), Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, OriginCluster: "A"}, now)
	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 4)}
	OnExternalRequestClosed(ms, true, 5, true, time.Second, now)
	require.NotContains(t, ms.info.GetReplicationBarriers(), SignalDispatchKey(5))
	c := ms.info.GetReplicationBarriers()[SignalCompleteKey(5)]
	require.NotNil(t, c)
	require.Equal(t, vt(1, 5), c.GetVersionedTransition(), "the result's transition")
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, c.GetOnUnavailable())
	require.Equal(t, "A", c.GetOriginCluster())

	AddBarrier(ms, CancelDispatchKey(6), Spec{}, now)
	OnExternalRequestClosed(ms, false, 6, false, time.Second, now)
	require.NotContains(t, ms.info.GetReplicationBarriers(), CancelDispatchKey(6))
	require.NotContains(t, ms.info.GetReplicationBarriers(), CancelCompleteKey(6), "failed request: nothing held")
}

func TestIsSyncStarted(t *testing.T) {
	t.Parallel()
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	require.False(t, IsSyncStarted(ms.info))
	AddBarrier(ms, KeyStart, Spec{}, time.Unix(1, 0))
	require.True(t, IsSyncStarted(ms.info))
}
