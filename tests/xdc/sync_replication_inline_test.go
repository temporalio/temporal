package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/payloads"
)

// TLA tagFlush (found by the signals workstream, cc9ba77cc0), phase-1 regression: an activity result is
// buffered behind an in-flight workflow task; that task completes with ReturnNewWorkflowTask (every SDK
// sets it), which used to START the next workflow task inline and return it to the worker, bypassing
// the RecordWorkflowTaskStarted gate: the workflow saw an unconfirmed activity result. Now the inline
// path runs the gate; while the act-complete barrier is held the response carries no workflow task
// and the task is dispatched through the transfer queue only after confirmation.
func (s *SyncReplicationTestSuite) TestInlineNextWorkflowTaskDoesNotBypassGate() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "inline-wft-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}

	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.respondWFT(ctx, 0, first, syncActivityCommand("act-1", tq, "fail", 60_000))
	activity := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)

	// A second workflow task is in flight when the activity result arrives: the result is buffered.
	s.signalWorkflow(ctx, workflowSignal{Namespace: ns.Name, Execution: exec, SignalName: "poke"})
	inflight := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)

	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	_, err := s.clusters[0].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: ns.Name, TaskToken: activity.GetTaskToken(), Result: payloads.EncodeString("act-result"), Identity: "sync-replication-test",
	})
	s.Require().NoError(err)

	resp, err := s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: inflight.GetTaskToken(), Identity: "sync-replication-test", ReturnNewWorkflowTask: true,
	})
	s.Require().NoError(err)
	s.Empty(resp.GetWorkflowTask().GetTaskToken(),
		"the inline next workflow task would consume the unconfirmed activity result: it must not be returned")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "held: not dispatched through Matching either")

	up()
	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	var sawResult bool
	for _, e := range next.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
			sawResult = true
		}
	}
	s.True(sawResult, "released after confirmation, carrying the activity result")
}
