package queues

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
)

func TestChasmMemoryTimerExecutable_IsRetryableError(t *testing.T) {
	executable := newChasmMemoryTimerExecutable(nil, &tasks.ChasmMemoryTimerTask{})

	for _, tc := range []struct {
		name      string
		err       error
		retryable bool
	}{
		{"after lock", errors.New("load failed"), false},
		{"busy workflow before lock", NewChasmMemoryTimerPreLockError(consts.ErrResourceExhaustedBusyWorkflow), true},
		{"unavailable before lock", NewChasmMemoryTimerPreLockError(serviceerror.NewUnavailable("x")), true},
		{"namespace not found", NewChasmMemoryTimerPreLockError(serviceerror.NewNamespaceNotFound("ns")), false},
		{"shard ownership lost", NewChasmMemoryTimerPreLockError(&persistence.ShardOwnershipLostError{}), false},
		{"shard ownership lost service error", NewChasmMemoryTimerPreLockError(serviceerrors.NewShardOwnershipLost("a", "b")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.retryable, executable.IsRetryableError(tc.err))
		})
	}
}

func TestChasmMemoryTimerExecutable_HandleErr(t *testing.T) {
	ctrl := gomock.NewController(t)
	base := NewMockExecutable(ctrl)
	executable := newChasmMemoryTimerExecutable(base, &tasks.ChasmMemoryTimerTask{})

	// A retryable error skips the base handling, which may rewrite it.
	preLockErr := NewChasmMemoryTimerPreLockError(consts.ErrResourceExhaustedBusyWorkflow)
	require.Equal(t, preLockErr, executable.HandleErr(preLockErr))

	afterLockErr := errors.New("load failed")
	base.EXPECT().HandleErr(afterLockErr).Return(nil).Times(1)
	require.NoError(t, executable.HandleErr(afterLockErr))
}
