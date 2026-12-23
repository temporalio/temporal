package queues

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/consts"
	"go.uber.org/mock/gomock"
)

func TestChasmSpeculativeSideEffectExecutable_IsRetryableError(t *testing.T) {
	executable := newChasmSpeculativeSideEffectExecutable(nil)

	for _, tc := range []struct {
		name      string
		err       error
		retryable bool
	}{
		{"handler failure", errors.New("handler failed"), true},
		{"busy workflow before lock", NewChasmMemoryTimerPreLockError(consts.ErrResourceExhaustedBusyWorkflow), true},
		{"stale reference", consts.ErrStaleReference, false},
		{"component gone", serviceerror.NewNotFound("component not found"), false},
		{"namespace not found", serviceerror.NewNamespaceNotFound("ns"), false},
		{"shard ownership lost", &persistence.ShardOwnershipLostError{}, false},
		{"shard ownership lost service error", serviceerrors.NewShardOwnershipLost("a", "b"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.retryable, executable.IsRetryableError(tc.err))
		})
	}
}

func TestChasmSpeculativeSideEffectExecutable_RetriesOnce(t *testing.T) {
	executable := newChasmSpeculativeSideEffectExecutable(nil)
	policy := executable.RetryPolicy()
	require.Positive(t, policy.ComputeNextDelay(0, 1, errors.New("handler failed")))
	require.Negative(t, policy.ComputeNextDelay(0, 2, errors.New("handler failed")))
}

func TestChasmSpeculativeSideEffectExecutable_HandleErr(t *testing.T) {
	ctrl := gomock.NewController(t)
	base := NewMockExecutable(ctrl)
	executable := newChasmSpeculativeSideEffectExecutable(base)

	retryable := errors.New("handler failed")
	require.Same(t, retryable, executable.HandleErr(retryable))

	notFound := serviceerror.NewNotFound("component not found")
	base.EXPECT().HandleErr(notFound).Return(nil)
	require.NoError(t, executable.HandleErr(notFound))
}
