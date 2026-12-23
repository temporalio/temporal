package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
)

// RT-4: only an ASYNC request may ever be told ASYNC_FALLBACK.
func TestReplyWithoutBarrierFollowsRequestMode(t *testing.T) {
	st, err := ReplyWithoutBarrier(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC)
	require.NoError(t, err)
	require.Equal(t, enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, st)

	st, err = ReplyWithoutBarrier(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL)
	require.True(t, commonsr.IsUnconfirmedError(err), "%v", err)
	require.NotEqual(t, enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, st)

	_, err = ReplyWithoutBarrier(enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_UNSPECIFIED)
	require.Error(t, err, "unspecified is FAIL (the default)")
}
