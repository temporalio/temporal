package ndc

import (
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	commonsr "go.temporal.io/server/common/syncreplication"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// UpdateReapplyOntoClosedReapply is the vanilla value of history.syncReplicationUpdateReapplyOntoClosed
// (decision UPD-6 option A: reset the closed winner to run the update). Any other value = "drop" (C).
const UpdateReapplyOntoClosedReapply = "reapply"

// DropUpdatesOntoClosedWinner implements decision UPD-6 (C) and the TLA updates-model rules for it:
//   - only called for a CLOSED winner (the caller is about to decide whether to reset it);
//   - an UPDATE_ADMITTED / UPDATE_ACCEPTED event is dropped when the update was replicated (its request
//     header carries the sync replication option: on the losing branch it was never confirmed, else the
//     winner would have it and UPD-5 dedupe would have skipped it) or when the closed winner is itself a
//     sync-replicated run (rule 3: never reset/reopen a closed replicated run to apply an update);
//   - dropping is a pure filter: idempotent across repeated offers of the same update id (rule 1), and
//     never an error (a retryable error would loop the replication task into the DLQ).
//
// Waiters/pollers of a dropped update on the winner get the final "workflow completed" / NotFound answer,
// held until the close is confirmed (syncreplication.HoldFinalClosedReply, rule 2).
// policy == UpdateReapplyOntoClosedReapply keeps the vanilla behaviour (nothing dropped).
func DropUpdatesOntoClosedWinner(
	target historyi.MutableState,
	events []*historypb.HistoryEvent,
	policy string,
	metricsHandler metrics.Handler,
	logger log.Logger,
) []*historypb.HistoryEvent {
	if policy == UpdateReapplyOntoClosedReapply || target.IsWorkflowExecutionRunning() {
		return events
	}
	replicatedRun := commonsr.IsReplicatedRun(target.GetExecutionInfo())
	out := events[:0:0]
	for _, e := range events {
		var id string
		var req *updatepb.Request
		switch e.GetEventType() {
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED:
			req = e.GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest()
			id = req.GetMeta().GetUpdateId()
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
			req = e.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest()
			id = e.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetProtocolInstanceId()
		default:
			out = append(out, e)
			continue
		}
		_, replicatedUpdate, _ := commonsr.FromHeader(req.GetInput().GetHeader())
		if !replicatedUpdate && !replicatedRun {
			out = append(out, e)
			continue
		}
		metrics.SyncReplicationUpdateReapplyDropped.With(metricsHandler).Record(1,
			metrics.NamespaceTag(target.GetNamespaceEntry().Name().String()))
		logger.Info("sync replication: not reapplying an unconfirmed update onto a closed winner (UPD-6 C)",
			tag.NewStringTag("update-id", id),
			tag.WorkflowID(target.GetExecutionInfo().GetWorkflowId()),
			tag.WorkflowRunID(target.GetExecutionState().GetRunId()),
			tag.NewBoolTag("replicated-update", replicatedUpdate),
			tag.NewBoolTag("replicated-run", replicatedRun))
	}
	return out
}
