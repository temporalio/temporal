package callback

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	callbackspb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNewCallback_AssignsSharedSourceIDAndUniqueKeys(t *testing.T) {
	now := timestamppb.New(time.Now())
	newCB := func() *Callback {
		return NewCallback("source-request-id", now, &callbackspb.CallbackState{}, &callbackspb.Callback{})
	}

	first, second := newCB(), newCB()
	require.Equal(t, "source-request-id", first.GetSourceRequestId())
	require.Equal(t, "source-request-id", second.GetSourceRequestId())
	require.NotEmpty(t, first.GetIdempotencyKey())
	require.NotEmpty(t, second.GetIdempotencyKey())
	require.NotEqual(t, first.GetIdempotencyKey(), second.GetIdempotencyKey())
}
