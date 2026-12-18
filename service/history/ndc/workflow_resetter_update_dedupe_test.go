package ndc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	updatepb "go.temporal.io/api/update/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/service/history/hsm"
)

// A losing branch's UPDATE_ACCEPTED (or UPDATE_ADMITTED) for an Update ID the winner already has must
// be skipped, not fail with "Update ID ... is already present in mutable state". The reset path (used
// to reapply onto a CLOSED winner) passes no update registry, so this is its only dedupe (UPD-5).
func TestReapplyEvents_SkipsUpdateIDAlreadyOnTarget(t *testing.T) {
	t.Parallel()
	const updateID = "update-already-run-on-winner"
	req := &updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "u"}}
	losing := []*historypb.HistoryEvent{
		{
			EventId: 20, Version: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{
				WorkflowExecutionUpdateAcceptedEventAttributes: &historypb.WorkflowExecutionUpdateAcceptedEventAttributes{
					ProtocolInstanceId: updateID, AcceptedRequest: req,
				},
			},
		},
		{
			EventId: 21, Version: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateAdmittedEventAttributes{
				WorkflowExecutionUpdateAdmittedEventAttributes: &historypb.WorkflowExecutionUpdateAdmittedEventAttributes{
					Request: req, Origin: enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY,
				},
			},
		},
	}
	for _, isReset := range []bool{true, false} {
		ms := newChasmCallbacksMutableState(t)
		// The winner already has the Update (e.g. the client retried it there after the failover).
		_, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(req, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
		require.NoError(t, err)
		before := ms.GetExecutionInfo().GetUpdateCount()

		applied, err := reapplyEvents(context.Background(), ms, nil, hsm.NewRegistry(), chasmworkflow.NewRegistry(),
			losing, nil, "", isReset, log.NewTestLogger())
		require.NoError(t, err, "isReset=%v", isReset)
		require.Empty(t, applied, "isReset=%v: nothing reapplied, the Update is applied at most once", isReset)
		require.Equal(t, before, ms.GetExecutionInfo().GetUpdateCount())
	}

	// A fresh ID is still reapplied (vanilla behaviour unchanged).
	ms := newChasmCallbacksMutableState(t)
	applied, err := reapplyEvents(context.Background(), ms, nil, hsm.NewRegistry(), chasmworkflow.NewRegistry(),
		losing[:1], nil, "", true, log.NewTestLogger())
	require.NoError(t, err)
	require.Len(t, applied, 1)
	require.Contains(t, ms.GetExecutionInfo().GetUpdateInfos(), updateID)
}

// The closed-target reapply path decides whether to RESET the run from the event list; duplicates of
// Updates already on the target must be dropped first, or the run is reopened for nothing (UPD-5).
func TestDropUpdateEventsAlreadyPresent(t *testing.T) {
	t.Parallel()
	ms := newChasmCallbacksMutableState(t)
	present := &updatepb.Request{Meta: &updatepb.Meta{UpdateId: "present"}, Input: &updatepb.Input{Name: "u"}}
	_, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(present, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	require.NoError(t, err)
	accepted := func(id string) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{
				WorkflowExecutionUpdateAcceptedEventAttributes: &historypb.WorkflowExecutionUpdateAcceptedEventAttributes{ProtocolInstanceId: id},
			}}
	}
	signal := &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED}
	in := []*historypb.HistoryEvent{accepted("present"), signal, accepted("fresh")}
	out := DropUpdateEventsAlreadyPresent(ms, in)
	require.Equal(t, []*historypb.HistoryEvent{signal, in[2]}, out)
	require.Len(t, in, 3, "input not modified")
	require.Empty(t, DropUpdateEventsAlreadyPresent(ms, []*historypb.HistoryEvent{accepted("present")}))
}
