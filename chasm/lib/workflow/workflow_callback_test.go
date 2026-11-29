package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/callback"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestAddCallbacksToMap_SharedSourceIDDistinctKeys(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	target := make(chasm.Map[string, *callback.Callback])
	newNexusCB := func(url string) *commonpb.Callback {
		return &commonpb.Callback{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: url},
			},
		}
	}

	err := addCallbacksToMap(ctx, target, "source-id", timestamppb.New(time.Now()), []*commonpb.Callback{
		newNexusCB("http://handler"),
		newNexusCB("http://handler"),
	})
	require.NoError(t, err)
	require.Len(t, target, 2)

	first := target["source-id-0"].Get(ctx)
	second := target["source-id-1"].Get(ctx)
	require.Equal(t, "source-id", first.GetSourceRequestId())
	require.Equal(t, "source-id", second.GetSourceRequestId())
	require.NotEmpty(t, first.GetIdempotencyKey())
	require.NotEqual(t, first.GetIdempotencyKey(), second.GetIdempotencyKey())

	// Re-attaching the same request must not overwrite (or re-key) callbacks.
	err = addCallbacksToMap(ctx, target, "source-id", timestamppb.New(time.Now()), []*commonpb.Callback{
		newNexusCB("http://handler"),
		newNexusCB("http://handler"),
	})
	require.NoError(t, err)
	require.Len(t, target, 2)
	require.Equal(t, first.GetIdempotencyKey(), target["source-id-0"].Get(ctx).GetIdempotencyKey())
	require.Equal(t, second.GetIdempotencyKey(), target["source-id-1"].Get(ctx).GetIdempotencyKey())
}
