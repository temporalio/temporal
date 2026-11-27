package workflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tests"
)

func TestAttachmentMetricsAreScopedToEachWrite(t *testing.T) {
	t.Parallel()
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	state := &MutableStateImpl{
		metricsHandler: handler,
		namespaceEntry: tests.GlobalNamespaceEntry,
	}
	ctx := WithAttachmentMetrics(t.Context())
	mutation := &persistence.WorkflowMutation{}
	snapshot := &persistence.WorkflowSnapshot{}
	link := &commonpb.Link{Variant: &commonpb.Link_BatchJob_{BatchJob: &commonpb.Link_BatchJob{JobId: "job"}}}
	state.queueAttachmentMetrics(ctx, mutation, []*historypb.HistoryEvent{
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, Links: []*commonpb.Link{link}},
	})
	state.queueAttachmentMetrics(ctx, snapshot, []*historypb.HistoryEvent{
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, Links: []*commonpb.Link{link, link}},
	})

	counts := func() []any {
		var values []any
		for _, recording := range capture.SnapshotMetric(metrics.HistoryEventLinksAttached.Name()) {
			values = append(values, recording.Value)
		}
		return values
	}
	recordCommittedAttachmentMetrics(WithAttachmentMetrics(ctx), mutation, snapshot)
	require.Empty(t, counts())
	recordCommittedAttachmentMetrics(ctx, mutation)
	require.Equal(t, []any{int64(1)}, counts())
	recordCommittedAttachmentMetrics(ctx, mutation, snapshot)
	require.Equal(t, []any{int64(1), int64(2)}, counts())
}
