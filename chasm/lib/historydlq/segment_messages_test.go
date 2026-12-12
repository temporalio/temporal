package historydlq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestSegmentMinimumPendingMessageID(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	require.Equal(t, int64(-1), segment.minMessageID())
	require.Equal(t, minMessageIDSearchAttribute.Value(-1), segment.SearchAttributes(ctx)[2])
	first, err := segment.Append(ctx, req)
	require.NoError(t, err)
	second, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.Equal(t, first.MessageID, segment.minMessageID())
	require.Equal(t, minMessageIDSearchAttribute.Value(first.MessageID), segment.SearchAttributes(ctx)[2])
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), first.MessageID))
	require.Equal(t, second.MessageID, segment.minMessageID())
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), second.MessageID))
	require.Equal(t, int64(-1), segment.minMessageID())
	require.Equal(t, minMessageIDSearchAttribute.Value(-1), segment.SearchAttributes(ctx)[2])
}

func TestSegmentReadMessagesBoundedPage(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	req := ReadSegmentMessagesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: refs[1]}
	page, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Len(t, page.Messages, 1)
	require.Equal(t, refs[0], page.Messages[0].MessageID)
	protorequire.ProtoEqual(t, testEnqueueRequest().Task, page.Messages[0].Task)
	require.True(t, page.HasMore)
	require.NoError(t, segment.DeleteEntry(ctx, ref, refs[0]))
	protorequire.ProtoEqual(t, testEnqueueRequest().Task, page.Messages[0].Task)
	req.AfterMessageID = page.Messages[0].MessageID
	second, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Len(t, second.Messages, 1)
	require.Equal(t, refs[1], second.Messages[0].MessageID)
	require.False(t, second.HasMore)
	req.AfterMessageID = 0
	req.InclusiveMaxMessageID = refs[0] - 1
	empty, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Equal(t, MessagePage{}, empty)
}

func TestSegmentReadMessagesFailsOnMissingPayload(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	segment.Entries[refs[0]].Get(ctx).Blob = nil
	page, err := segment.ReadSegmentMessages(ctx, ReadSegmentMessagesRequest{Segment: ref, PageSize: 10, InclusiveMaxMessageID: refs[1]})
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Empty(t, page)
	require.Len(t, segment.Entries, 2)
}
