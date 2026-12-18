package syncreplication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestSignalCallInTransaction(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	now := time.Unix(1000, 0)
	info := &persistencespb.WorkflowExecutionInfo{TransitionHistory: []*persistencespb.VersionedTransition{{NamespaceFailoverVersion: 1, TransitionCount: 4}}}
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetExecutionInfo().Return(info).AnyTimes()
	ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	ms.EXPECT().NextTransitionCount().Return(int64(5)).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: "run-1"}).AnyTimes()

	// nil call: plain signal, every hook is a no-op.
	var none *SignalCall
	require.NoError(t, none.Admit(ms))
	none.Tag(ms, now)
	none.OnDedupe(ms)
	require.Empty(t, info.GetReplicationBarriers())

	spec := &Spec{OnUnavailable: enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, Timeout: time.Second, OriginCluster: "A"}

	// Policy wait: admitted even with a workflow task in flight; tagged at this transaction's VT.
	call := &SignalCall{Spec: spec, Policy: SignalInFlightWait}
	require.NoError(t, call.Admit(ms))
	call.Tag(ms, now)
	require.True(t, call.Applied)
	require.Equal(t, "run-1", call.RunID)
	require.Equal(t, int64(5), call.TargetVT.GetTransitionCount())
	require.Contains(t, info.GetReplicationBarriers(), commonsr.KeySignal)

	// Policy reject: busy while a workflow task is in flight (nothing committed), admitted otherwise.
	ms.EXPECT().HasStartedWorkflowTask().Return(true).Times(1)
	reject := &SignalCall{Spec: spec, Policy: SignalInFlightReject}
	err := reject.Admit(ms)
	var re *serviceerror.ResourceExhausted
	require.True(t, errors.As(err, &re))
	require.Contains(t, re.Message, BusyPrefix)
	ms.EXPECT().HasStartedWorkflowTask().Return(false).Times(1)
	require.NoError(t, reject.Admit(ms))
	// Untagged (degraded ASYNC) signals are never rejected for being in flight.
	require.NoError(t, (&SignalCall{Policy: SignalInFlightReject}).Admit(ms))

	// Dedupe: the retry barriers the run's current state.
	ms.EXPECT().CurrentVersionedTransition().Return(&persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 9})
	d := &SignalCall{Spec: spec}
	d.OnDedupe(ms)
	require.True(t, d.Deduped)
	require.Equal(t, int64(9), d.TargetVT.GetTransitionCount())
	require.Equal(t, "run-1", d.RunID)
}

func TestSignalCallContext(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	require.Nil(t, SignalCallFrom(ctx))
	require.Equal(t, ctx, WithSignalCall(ctx, nil))
	c := &SignalCall{}
	require.Same(t, c, SignalCallFrom(WithSignalCall(ctx, c)))
}
