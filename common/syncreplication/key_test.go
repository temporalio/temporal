package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseKeyRoundTripsEveryPersistedSpelling(t *testing.T) {
	cases := map[string]Kind{
		KeyStart: KindStart, KeyClose: KindClose, KeySignal: KindSignal,
		ActDispatchKey(5): KindActDispatch, ActCompleteKey(5): KindActComplete,
		ChildDispatchKey(7): KindChildDispatch, ChildCompleteKey(7): KindChildComplete,
		SignalDispatchKey(9): KindSignalDispatch, SignalCompleteKey(9): KindSignalComplete,
		CancelDispatchKey(9): KindCancelDispatch, CancelCompleteKey(9): KindCancelComplete,
		UpdateKey("u1", true): KindUpdateHold, UpdateKey("u1", false): KindUpdateReply,
	}
	for k, kind := range cases {
		p := ParseKey(k)
		require.Equal(t, kind, p.Kind, k)
		require.Equal(t, k, p.String(), k)
	}
	require.Equal(t, KindUnknown, ParseKey("act-dispatch/").Kind, "empty id is not a key")
	require.Equal(t, KindUnknown, ParseKey("bogus").Kind)
	// Workflow-task holders are exactly the pre-SRV-KEY prefix set.
	for k, holds := range map[string]bool{KeyStart: true, ActCompleteKey(1): true, ChildCompleteKey(1): true, KeySignal: true,
		SignalCompleteKey(1): true, CancelCompleteKey(1): true, UpdateKey("u", true): true, UpdateKey("u", false): false,
		ActDispatchKey(1): false, KeyClose: false, ChildDispatchKey(1): false, SignalDispatchKey(1): false} {
		require.Equal(t, holds, ParseKey(k).Kind.HoldsWorkflowTask(), k)
	}
}
