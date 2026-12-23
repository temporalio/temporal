package historydlq

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

type corruptionTestContext struct {
	*chasm.MockMutableContext
	logger log.Logger
}

func (c corruptionTestContext) Logger() log.Logger { return c.logger }

func observeCorruption(t *testing.T, ctx *chasm.MockMutableContext) (corruptionTestContext, *observer.ObservedLogs, func() []*metricstest.CapturedRecording) {
	t.Helper()
	core, logs := observer.New(zap.ErrorLevel)
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	t.Cleanup(func() { handler.StopCapture(capture) })
	ctx.HandleMetricsHandler = func() metrics.Handler { return handler }
	recordings := func() []*metricstest.CapturedRecording {
		return capture.SnapshotMetric(metrics.HistoryDLQCorruptEntry.Name())
	}
	return corruptionTestContext{MockMutableContext: ctx, logger: log.NewZapLogger(zap.New(core))}, logs, recordings
}

func TestDeleteEntriesDeletesUnreadableEntry(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, emptyBytes := deleteFixture(t)
	corruptID := refs[1]
	corruptEntrySize := int64(proto.Size(segment.Entries[corruptID].Get(ctx)))
	segment.Entries[corruptID] = chasm.Field[*commonspb.HistoryTask]{}
	observedCtx, logs, recordings := observeCorruption(t, ctx)

	request := deleteRequest(testSegmentRef(ctx), refs[0], corruptID, corruptID, refs[2])
	result, err := segment.DeleteEntries(observedCtx, request)
	require.NoError(t, err)
	require.Equal(t, DeleteEntriesResult{AbsentMessageIDs: refs}, result)
	require.Empty(t, segment.Entries)
	require.Equal(t, int64(-1), segment.minMessageID())
	// The unreadable entry's payload bytes cannot be reclaimed.
	require.Equal(t, emptyBytes+corruptEntrySize, segment.GetRetainedBytes())

	require.Len(t, logs.All(), 1)
	fields := logs.All()[0].ContextMap()
	require.Equal(t, corruptID, fields["dlq-message-id"])
	require.Equal(t, "DeleteEntries", fields["operation"])
	require.EqualValues(t, request.Segment.Queue.CategoryID, fields["queue-task-category-id"])
	require.Equal(t, request.Segment.Queue.SourceCluster, fields["xdc-source-cluster"])
	require.Equal(t, request.Segment.Queue.TargetCluster, fields["xdc-target-cluster"])
	require.Equal(t, []*metricstest.CapturedRecording{{Value: int64(1), Tags: map[string]string{}}}, recordings())

	retry, err := segment.DeleteEntries(observedCtx, request)
	require.NoError(t, err)
	require.Equal(t, result, retry)
	require.Len(t, logs.All(), 1)
}

func TestDeleteEntriesKeepsUnselectedUnreadableEntry(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	segment.Entries[refs[0]] = chasm.Field[*commonspb.HistoryTask]{}
	observedCtx, logs, recordings := observeCorruption(t, ctx)

	result, err := segment.DeleteEntries(observedCtx, deleteRequest(testSegmentRef(ctx), refs[1], refs[2]))
	require.NoError(t, err)
	require.Equal(t, DeleteEntriesResult{AbsentMessageIDs: refs[1:]}, result)
	require.Equal(t, chasm.Map[int64, *commonspb.HistoryTask]{refs[0]: {}}, segment.Entries)
	require.Equal(t, refs[0], segment.minMessageID())
	require.Empty(t, logs.All())
	require.Empty(t, recordings())
}

func TestReadEntryUnreadable(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	segment.Entries[refs[0]] = chasm.Field[*commonspb.HistoryTask]{}
	stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), refs[0])
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Equal(t, StoredMessage{}, stored)

	segment.Entries[refs[1]].Get(ctx).Blob = nil
	stored, err = segment.ReadEntry(ctx, testSegmentRef(ctx), refs[1])
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Equal(t, StoredMessage{}, stored)
}

func TestSegmentPurgeUnblocksReadsPastUnreadableEntry(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	segmentRef := testSegmentRef(ctx)
	segment.Entries[refs[1]] = chasm.Field[*commonspb.HistoryTask]{}
	observedCtx, logs, recordings := observeCorruption(t, ctx)

	listReq := ListEntriesRequest{Segment: segmentRef, InclusiveMaxMessageID: math.MaxInt64, PageSize: 10}
	listed, err := segment.ListEntries(observedCtx, listReq)
	require.NoError(t, err)
	require.Equal(t, EntryPage{MessageIDs: refs}, listed)
	stats, err := segment.DescribeSegment(observedCtx, segmentRef)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{PendingCount: 3, LastMessageID: refs[2]}, stats)
	require.Empty(t, logs.All())

	readReq := ReadSegmentMessagesRequest(listReq)
	page, err := segment.ReadSegmentMessages(observedCtx, readReq)
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Empty(t, page)
	require.Len(t, logs.All(), 1)
	require.Equal(t, refs[1], logs.All()[0].ContextMap()["dlq-message-id"])
	require.Equal(t, "ReadSegmentMessages", logs.All()[0].ContextMap()["operation"])

	_, err = segment.DeleteEntries(observedCtx, deleteRequest(segmentRef, refs[1]))
	require.NoError(t, err)
	page, err = segment.ReadSegmentMessages(observedCtx, readReq)
	require.NoError(t, err)
	require.Len(t, page.Messages, 2)
	require.Equal(t, refs[0], page.Messages[0].MessageID)
	require.Equal(t, refs[2], page.Messages[1].MessageID)
	require.Len(t, recordings(), 2)
}

func TestSegmentReadFailsOnCorruptPayload(t *testing.T) {
	t.Parallel()
	segment, ctx, segmentRef, refs := metadataFixture(t)
	segment.Entries[refs[0]].Get(ctx).Blob = nil
	observedCtx, logs, _ := observeCorruption(t, ctx)
	req := ReadSegmentMessagesRequest{Segment: segmentRef, InclusiveMaxMessageID: math.MaxInt64, PageSize: 1}
	page, err := segment.ReadSegmentMessages(observedCtx, req)
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Empty(t, page)
	require.Len(t, segment.Entries, 2)
	require.Len(t, logs.All(), 1)
	require.Equal(t, refs[0], logs.All()[0].ContextMap()["dlq-message-id"])
	require.Equal(t, "ReadSegmentMessages", logs.All()[0].ContextMap()["operation"])
}
