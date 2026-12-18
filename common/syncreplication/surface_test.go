package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

func TestMarkerKeyHoldsTheNextWorkflowTask(t *testing.T) {
	info := &persistencespb.WorkflowExecutionInfo{ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{
		MarkerKey(5):      {},
		ActDispatchKey(6): {},
	}}
	got := WorkflowTaskBarriers(info)
	require.Len(t, got, 1)
	require.Equal(t, "marker/5", got[0].Key)
	require.Equal(t, "marker", KeyKind(MarkerKey(5)))
}

func TestWithHeaderOptions(t *testing.T) {
	other := &commonpb.Payload{Data: []byte("x")}
	h := &commonpb.Header{Fields: map[string]*commonpb.Payload{"trace": other}}
	out, ok := WithHeaderOptions(h, Options{OnUnavailable: "async", TimeoutMs: 10, FailDispatchAfterMs: 99})
	require.True(t, ok)
	require.Len(t, h.Fields, 1, "caller's header is never mutated")
	require.Same(t, other, out.Fields["trace"])
	opts, sync, err := FromHeader(out)
	require.NoError(t, err)
	require.True(t, sync)
	require.Equal(t, Options{Mode: "sync", OnUnavailable: "async", TimeoutMs: 10}, opts, "failDispatchAfterMs never injected")

	// An explicit choice (including the async opt-out) is never overridden.
	optOut := &commonpb.Header{Fields: map[string]*commonpb.Payload{HeaderKey: NewHeaderPayload(Options{Mode: "async"})}}
	same, ok := WithHeaderOptions(optOut, Options{OnUnavailable: "fail"})
	require.False(t, ok)
	require.Same(t, optOut, same)

	nilOut, ok := WithHeaderOptions(nil, Options{})
	require.True(t, ok)
	_, sync, _ = FromHeader(nilOut)
	require.True(t, sync)
}

func TestOptionsForMode(t *testing.T) {
	require.Equal(t, "async", OptionsForMode(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC).OnUnavailable)
	require.Equal(t, "fail", OptionsForMode(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL).OnUnavailable)
	require.Equal(t, "fail", OptionsForMode(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_UNSPECIFIED).OnUnavailable)
}
