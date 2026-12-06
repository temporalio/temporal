package workflow

import (
	"context"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/historybuilder"
)

type attachmentMetricsContextKey struct{}

// attachmentMetrics queues emissions by the snapshot or mutation returned from transaction close.
// One operation can prepare several writes, and each write consumes only its own emissions.
type attachmentMetrics struct {
	pending map[any]func()
}

// WithAttachmentMetrics scopes pending attachment observations to a History operation.
func WithAttachmentMetrics(ctx context.Context) context.Context {
	return context.WithValue(ctx, attachmentMetricsContextKey{}, &attachmentMetrics{})
}

func (ms *MutableStateImpl) queueAttachmentMetrics(ctx context.Context, write any, events []*historypb.HistoryEvent) {
	if len(events) == 0 {
		return
	}
	scope, ok := ctx.Value(attachmentMetricsContextKey{}).(*attachmentMetrics)
	if !ok {
		return
	}
	if scope.pending == nil {
		scope.pending = make(map[any]func())
	}
	handler := ms.metricsHandler
	namespaceTag := metrics.NamespaceTag(ms.namespaceEntry.Name().String())
	scope.pending[write] = func() {
		historybuilder.EmitAttachmentMetrics(handler, namespaceTag, events)
	}
}

func recordCommittedAttachmentMetrics(ctx context.Context, writes ...any) {
	scope, ok := ctx.Value(attachmentMetricsContextKey{}).(*attachmentMetrics)
	if !ok {
		return
	}
	for _, write := range writes {
		if emit, ok := scope.pending[write]; ok {
			delete(scope.pending, write)
			emit()
		}
	}
}
