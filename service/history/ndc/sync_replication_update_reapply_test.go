package ndc

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	updatepb "go.temporal.io/api/update/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	commonsr "go.temporal.io/server/common/syncreplication"
)

func srUpdateAccepted(id string, replicated bool) *historypb.HistoryEvent {
	req := &updatepb.Request{Meta: &updatepb.Meta{UpdateId: id}, Input: &updatepb.Input{Name: "u"}}
	if replicated {
		req.Input.Header = &commonpb.Header{Fields: map[string]*commonpb.Payload{
			commonsr.HeaderKey: commonsr.NewHeaderPayload(commonsr.Options{Mode: "sync", OnUnavailable: "fail"}),
		}}
	}
	return &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{
			WorkflowExecutionUpdateAcceptedEventAttributes: &historypb.WorkflowExecutionUpdateAcceptedEventAttributes{
				ProtocolInstanceId: id, AcceptedRequest: req,
			}}}
}

// UPD-6 (C) + TLA updates-model rules 1 and 3: an unconfirmed replicated update offered for reapply onto
// a CLOSED winner is dropped (no reset/reopen), idempotently, without an error; non-replicated updates
// onto a non-replicated closed run keep vanilla behaviour; a running winner is untouched; the "reapply"
// policy restores vanilla.
func TestDropUpdatesOntoClosedWinner(t *testing.T) {
	t.Parallel()
	ms := newChasmCallbacksMutableState(t)
	signal := &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED}
	repl, plain := srUpdateAccepted("u-repl", true), srUpdateAccepted("u-plain", false)
	in := []*historypb.HistoryEvent{repl, signal, plain}
	drop := func(events []*historypb.HistoryEvent, policy string) []*historypb.HistoryEvent {
		return DropUpdatesOntoClosedWinner(ms, events, policy, metrics.NoopMetricsHandler, log.NewTestLogger())
	}

	// Running winner: nothing dropped (reapply + UPD-5 dedupe handle it).
	require.Equal(t, in, drop(in, "drop"))

	ms.GetExecutionState().State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	ms.GetExecutionState().Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	require.False(t, ms.IsWorkflowExecutionRunning())

	// Closed, non-replicated winner: only the replicated (unconfirmed) update is dropped.
	require.Equal(t, []*historypb.HistoryEvent{signal, plain}, drop(in, "drop"))
	// Rule 1: repeated offers of the same id (each direction, again later) are dropped every time, no error.
	for range 3 {
		require.Equal(t, []*historypb.HistoryEvent{signal}, drop([]*historypb.HistoryEvent{repl, signal}, "drop"))
	}
	require.Len(t, in, 3, "input not modified")

	// Rule 3: a closed REPLICATED winner is never reopened for any update.
	ms.GetExecutionInfo().SyncReplicated = true
	out := drop(in, "drop")
	require.Equal(t, []*historypb.HistoryEvent{signal}, out)

	// Vanilla policy (UPD-6 A).
	require.Equal(t, in, drop(in, UpdateReapplyOntoClosedReapply))
}
