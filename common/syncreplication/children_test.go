package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

func TestInheritChildHeader(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	plain := &persistencespb.WorkflowExecutionInfo{}
	other := &commonpb.Header{Fields: map[string]*commonpb.Payload{"trace": {Data: []byte("x")}}}

	h, ok := InheritChildHeader(plain, other)
	require.False(t, ok, "a non-replicated parent never adds replication")
	require.Same(t, other, h)

	failParent := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	AddBarrier(failParent, KeyStart, Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL}, now)
	h, ok = InheritChildHeader(failParent.info, other)
	require.True(t, ok)
	opts, sync, err := FromHeader(h)
	require.NoError(t, err)
	require.True(t, sync)
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, opts.OnUnavailableEnum())
	require.Equal(t, []byte("x"), h.GetFields()["trace"].GetData(), "other header fields are kept")
	require.NotContains(t, other.GetFields(), HeaderKey, "the command's header is not mutated")

	h, ok = InheritChildHeader(failParent.info, nil)
	require.True(t, ok, "nil header")
	_, sync, _ = FromHeader(h)
	require.True(t, sync)

	asyncParent := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	AddBarrier(asyncParent, KeyStart, Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC}, now)
	h, _ = InheritChildHeader(asyncParent.info, nil)
	opts, _, _ = FromHeader(h)
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, opts.OnUnavailableEnum(), "the parent's mode is inherited")

	// Replicated only via a command (no start barrier): FAIL.
	cmdParent := &fakeMS{info: &persistencespb.WorkflowExecutionInfo{}, version: 1}
	AddBarrier(cmdParent, ActDispatchKey(5), Spec{}, now)
	h, ok = InheritChildHeader(cmdParent.info, nil)
	require.True(t, ok)
	opts, _, _ = FromHeader(h)
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, opts.OnUnavailableEnum())

	// Explicit opt-out: the child header says mode=async → untouched.
	optOut := &commonpb.Header{Fields: map[string]*commonpb.Payload{HeaderKey: NewHeaderPayload(Options{Mode: "async"})}}
	h, ok = InheritChildHeader(failParent.info, optOut)
	require.False(t, ok)
	_, sync, _ = FromHeader(h)
	require.False(t, sync, "explicit opt-out wins")
}
