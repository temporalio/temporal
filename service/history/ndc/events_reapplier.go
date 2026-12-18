//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination events_reapplier_mock.go

package ndc

import (
	"context"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow/update"
)

type (
	EventsReapplier interface {
		ReapplyEvents(
			ctx context.Context,
			ms historyi.MutableState,
			updateRegistry update.Registry,
			historyEvents []*historypb.HistoryEvent,
			runID string,
		) ([]*historypb.HistoryEvent, error)
	}

	EventsReapplierImpl struct {
		stateMachineRegistry  *hsm.Registry
		chasmWorkflowRegistry *chasmworkflow.Registry
		metricsHandler        metrics.Handler
		logger                log.Logger
		// SignalRequestIDDedupe (sync replication, SIG-4): when it returns true for the namespace,
		// losing-branch signals whose request id the target already recorded are not reapplied, and
		// reapplied signals record their request id (a client retry on the new active plus the
		// reapply must not deliver the same signal twice).
		SignalRequestIDDedupe func(namespaceName string) bool
		// TagReappliedSignals (sync replication, TLA rule tagReapply): called with the events reapplied
		// onto the active in this transaction; replicated signals among them are tagged so the workflow
		// task that consumes them is held until the passive confirms them.
		TagReappliedSignals func(ctx context.Context, ms historyi.MutableState, reapplied []*historypb.HistoryEvent)
	}
)

func NewEventsReapplier(
	stateMachineRegistry *hsm.Registry,
	chasmWorkflowRegistry *chasmworkflow.Registry,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *EventsReapplierImpl {

	return &EventsReapplierImpl{
		stateMachineRegistry:  stateMachineRegistry,
		chasmWorkflowRegistry: chasmWorkflowRegistry,
		metricsHandler:        metricsHandler,
		logger:                logger,
	}
}

func (r *EventsReapplierImpl) ReapplyEvents(
	ctx context.Context,
	ms historyi.MutableState,
	updateRegistry update.Registry,
	historyEvents []*historypb.HistoryEvent,
	runID string,
) ([]*historypb.HistoryEvent, error) {
	// sanity check workflow still running
	if !ms.IsWorkflowExecutionRunning() {
		return nil, serviceerror.NewInternal("unable to reapply events to closed workflow.")
	}
	dedupeByRequestID := r.SignalRequestIDDedupe != nil && r.SignalRequestIDDedupe(ms.GetNamespaceEntry().Name().String())
	if dedupeByRequestID {
		historyEvents = DropSignalsWithRecordedRequestID(ms, historyEvents)
	}
	reappliedEvents, err := reapplyEvents(ctx, ms, updateRegistry, r.stateMachineRegistry, r.chasmWorkflowRegistry, historyEvents, nil, runID, false, r.logger)
	if err != nil {
		return nil, err
	}
	if r.TagReappliedSignals != nil {
		r.TagReappliedSignals(ctx, ms, reappliedEvents)
	}
	if dedupeByRequestID {
		for _, e := range reappliedEvents {
			if id := e.GetWorkflowExecutionSignaledEventAttributes().GetRequestId(); id != "" {
				ms.AddSignalRequested(id)
			}
		}
	}
	if len(reappliedEvents) == 0 {
		return nil, nil
	}

	if !ms.IsWorkflowExecutionRunning() {
		// workflow is closed after reapplying events, no need to schedule workflow task
		return reappliedEvents, nil
	}

	// After reapply event, checking if we should schedule a workflow task
	if ms.IsWorkflowPendingOnWorkflowTaskBackoff() {
		// Do not create workflow task when the workflow has first workflow task backoff and execution is not started yet
		return reappliedEvents, nil
	}

	if !ms.HasPendingWorkflowTask() && !ms.IsWorkflowExecutionStatusPaused() {
		if _, err := ms.AddWorkflowTaskScheduledEvent(
			false,
			enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
		); err != nil {
			return nil, err
		}
	}
	return reappliedEvents, nil
}

// DropSignalsWithRecordedRequestID removes signal events whose (non-empty) request id is already
// recorded on ms (SIG-4); other events are kept in order.
func DropSignalsWithRecordedRequestID(ms historyi.MutableState, events []*historypb.HistoryEvent) []*historypb.HistoryEvent {
	out := make([]*historypb.HistoryEvent, 0, len(events))
	for _, e := range events {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			if id := e.GetWorkflowExecutionSignaledEventAttributes().GetRequestId(); id != "" && ms.IsSignalRequested(id) {
				continue
			}
		}
		out = append(out, e)
	}
	return out
}
