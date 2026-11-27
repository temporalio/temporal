package historybuilder

import (
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/metrics"
)

// WithAttachmentMetricsSuppressed runs f without collecting history attachment observations.
func (b *EventStore) WithAttachmentMetricsSuppressed(f func() error) error {
	wasSuppressed := b.attachmentMetricsSuppressed
	b.attachmentMetricsSuppressed = true
	defer func() {
		b.attachmentMetricsSuppressed = wasSuppressed
	}()
	return f()
}

func (b *EventStore) trackAttachmentEvent(event *historypb.HistoryEvent) {
	if b.attachmentMetricsSuppressed {
		return
	}

	// A start with a previous run carries forward that run's start links and any inherited callbacks.
	if event.GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != "" {
		return
	}
	if len(event.GetLinks()) == 0 && completionCallbackCount(event) == 0 {
		return
	}
	if b.attachmentEvents == nil {
		b.attachmentEvents = make(map[*historypb.HistoryEvent]struct{})
	}
	b.attachmentEvents[event] = struct{}{}
}

// NewAttachmentEvents selects fresh attachment events from the batches being persisted.
func (b *EventStore) NewAttachmentEvents(eventBatches [][]*historypb.HistoryEvent, newBufferedEvents []*historypb.HistoryEvent) []*historypb.HistoryEvent {
	if len(b.attachmentEvents) == 0 {
		return nil
	}

	var attachmentEvents []*historypb.HistoryEvent
	collect := func(events []*historypb.HistoryEvent) {
		for _, event := range events {
			if _, ok := b.attachmentEvents[event]; ok {
				attachmentEvents = append(attachmentEvents, event)
			}
		}
	}
	for _, batch := range eventBatches {
		collect(batch)
	}
	collect(newBufferedEvents)
	return attachmentEvents
}

// EmitAttachmentMetrics records one observation for each persisted fresh attachment event.
func EmitAttachmentMetrics(handler metrics.Handler, namespaceTag metrics.Tag, events []*historypb.HistoryEvent) {
	for _, event := range events {
		emitEventAttachmentMetrics(handler, namespaceTag, event)
	}
}

func emitEventAttachmentMetrics(handler metrics.Handler, namespaceTag metrics.Tag, event *historypb.HistoryEvent) {
	links := event.GetLinks()
	callbackCount := completionCallbackCount(event)

	eventTypeTag := metrics.EventTypeTag(enumspb.EventType_name[int32(event.GetEventType())])
	if len(links) > 0 {
		linkCounter := metrics.HistoryEventLinksAttached.With(handler)
		countByVariant := make(map[string]int64, len(links))
		for _, link := range links {
			countByVariant[linkVariant(link)]++
		}
		for variant, count := range countByVariant {
			linkCounter.Record(count, namespaceTag, eventTypeTag, metrics.Tag{Key: "link_variant", Value: variant})
		}
		metrics.HistoryEventLinksPerEvent.With(handler).Record(
			int64(len(links)),
			namespaceTag,
			eventTypeTag,
		)
	}
	if callbackCount > 0 {
		metrics.HistoryEventCompletionCallbacksAttached.With(handler).Record(
			int64(callbackCount),
			namespaceTag,
			eventTypeTag,
		)
	}
}

// linkVariant maps a link to a closed set of tag values. Keep in sync with the variants handled by
// common/links.validateFields.
func linkVariant(link *commonpb.Link) string {
	switch link.GetVariant().(type) {
	case *commonpb.Link_WorkflowEvent_:
		return "workflow_event"
	case *commonpb.Link_Callback_:
		return "callback"
	case *commonpb.Link_BatchJob_:
		return "batch_job"
	case *commonpb.Link_NexusOperation_:
		return "nexus_operation"
	case *commonpb.Link_Activity_:
		return "activity"
	case *commonpb.Link_Workflow_:
		return "workflow"
	default:
		return "unknown"
	}
}

// completionCallbackCount returns the number of completion callbacks carried by an event.
// Completion callbacks live on the event attributes rather than on event.Links.
//
// WorkflowExecutionUpdateAdmitted and WorkflowExecutionUpdateAccepted never both carry the request
// for the same update: in the normal flow only the Accepted event has an AcceptedRequest, and after
// a reset the Admitted event carries it while AcceptedRequest is nil. So counting both does not
// double count.
func completionCallbackCount(event *historypb.HistoryEvent) int {
	switch event.GetEventType() {
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
		return len(event.GetWorkflowExecutionStartedEventAttributes().GetCompletionCallbacks())
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED:
		attrs := event.GetWorkflowExecutionOptionsUpdatedEventAttributes()
		count := len(attrs.GetAttachedCompletionCallbacks())
		for _, updateOptions := range attrs.GetWorkflowUpdateOptions() {
			count += len(updateOptions.GetAttachedCompletionCallbacks())
		}
		return count
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED:
		return len(event.GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest().GetCompletionCallbacks())
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
		return len(event.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest().GetCompletionCallbacks())
	default:
		return 0
	}
}
