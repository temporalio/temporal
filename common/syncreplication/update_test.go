package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	updatepb "go.temporal.io/api/update/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

func updateRequest(opts *Options) *updatepb.Request {
	req := &updatepb.Request{Meta: &updatepb.Meta{UpdateId: "u1"}, Input: &updatepb.Input{Name: "upd"}}
	if opts != nil {
		req.Input.Header = &commonpb.Header{Fields: map[string]*commonpb.Payload{HeaderKey: NewHeaderPayload(*opts)}}
	}
	return req
}

func TestOnUpdateAcceptedThenCompleted(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{vt(1, 4)}}, version: 1}

	require.False(t, OnUpdateAccepted(ms, "u0", updateRequest(nil), true, time.Second, "A", now), "no header: not tagged")
	require.False(t, OnUpdateAccepted(ms, "u0", nil, true, time.Second, "A", now), "reapplied (request in UPDATE_ADMITTED): not tagged")
	require.False(t, OnUpdateAccepted(ms, "u0", updateRequest(&Options{Mode: "async"}), true, time.Second, "A", now), "mode async: not tagged")
	require.Empty(t, ms.info.GetReplicationBarriers())

	require.True(t, OnUpdateAccepted(ms, "u1", updateRequest(&Options{OnUnavailable: "async", TimeoutMs: 1500}), true, time.Second, "A", now))
	k, b := FindUpdateBarrier(ms.info, "u1")
	require.Equal(t, "upd/u1", k)
	require.Equal(t, vt(1, 5), b.GetVersionedTransition(), "accept transition")
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, b.GetOnUnavailable())
	require.True(t, now.Add(1500*time.Millisecond).Equal(b.GetDeadline().AsTime()))
	require.Equal(t, "A", b.GetOriginCluster())

	// The completion (a later transition) moves the barrier; a confirmation of the accept is not inherited.
	b.Confirmed = true
	ms.info.TransitionHistory = []*persistencespb.VersionedTransition{vt(1, 7)}
	OnUpdateCompleted(ms, "u1", time.Second, now, "A")
	k2, b2 := FindUpdateBarrier(ms.info, "u1")
	require.Equal(t, k, k2)
	require.Equal(t, vt(1, 8), b2.GetVersionedTransition(), "completion transition")
	require.False(t, b2.GetConfirmed())
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, b2.GetOnUnavailable(), "keeps the update's mode")

	OnUpdateCompleted(ms, "untagged", time.Second, now, "A")
	require.Len(t, ms.info.GetReplicationBarriers(), 1, "untagged update completion: no-op")
}

func TestUpdateBarrierHoldsWorkflowTaskOnlyWhenRequested(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	ms := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	OnUpdateAccepted(ms, "hold", updateRequest(&Options{}), true, time.Second, "A", now)
	OnUpdateAccepted(ms, "nohold", updateRequest(&Options{}), false, time.Second, "A", now)
	var keys []string
	for _, p := range WorkflowTaskBarriers(ms.info) {
		keys = append(keys, p.Key)
	}
	require.Equal(t, []string{"upd/hold"}, keys, "UPD-2: only the holding kind gates workflow tasks")
	k, b := FindUpdateBarrier(ms.info, "nohold")
	require.Equal(t, "updr/nohold", k)
	require.NotNil(t, b)
	require.True(t, IsUpdateKey(k) && IsUpdateKey("upd/hold") && !IsUpdateKey(KeyStart))
	require.Equal(t, "update", KeyKind(k))
}
