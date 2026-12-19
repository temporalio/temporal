package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/payloads"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/protobuf/types/known/anypb"
)

type heldWFTUpdateResult struct {
	outcome *updatepb.Outcome
	err     error
}

// Regression (found by the updates workstream): when RecordWorkflowTaskStarted holds a workflow task
// it used to return an error from inside the transaction. Failing the transaction clears the cached
// mutable state, which drops in-memory state such as admitted Workflow Updates (and a speculative
// workflow task): every held dispatch attempt aborted them ("workflow update was aborted"). The held
// path is now a no-op transaction that reports "held" after the lock is released.
func (s *SyncReplicationTestSuite) TestHeldWorkflowTaskKeepsAdmittedUpdates() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "held-wft-update-" + uuid.NewString()
	updateID := "u-" + uuid.NewString()

	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	// An (untagged) update is admitted in memory; its vehicle is the held first workflow task.
	done := make(chan heldWFTUpdateResult, 1)
	go func() {
		resp, err := s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         ns.Name,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x},
			WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
			Request: &updatepb.Request{
				Meta:  &updatepb.Meta{UpdateId: updateID, Identity: "sync-replication-test"},
				Input: &updatepb.Input{Name: "my-update", Args: payloads.EncodeString("in")},
			},
		})
		done <- heldWFTUpdateResult{outcome: resp.GetOutcome(), err: err}
	}()

	// Matching keeps trying to dispatch the held workflow task; each attempt is refused (held).
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 12*time.Second), "the first workflow task is held")
	select {
	case res := <-done:
		s.FailNow("the admitted update must survive held dispatch attempts", "outcome=%v err=%v", res.outcome, res.err)
	default:
	}

	up()
	s.completeHeldUpdate(ctx, ns.Name, tq, wfID, x, updateID, done)
}

// completeHeldUpdate polls the released workflow task, which must carry updateID, accepts and
// completes the update with "ok", and checks the caller got "ok" (never aborted).
func (s *SyncReplicationTestSuite) completeHeldUpdate(ctx context.Context, nsName string, tq *taskqueuepb.TaskQueue, wfID, x, updateID string, done <-chan heldWFTUpdateResult) {
	ns := bufferedEventsNamespace{Name: nsName}
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId())
	var msg *protocolpb.Message
	var req updatepb.Request
	for _, m := range task.GetMessages() {
		if m.GetBody().UnmarshalTo(&req) == nil && req.GetMeta().GetUpdateId() == updateID {
			msg = m
			break
		}
	}
	s.Require().NotNil(msg, "the released workflow task carries the update")
	acc, err := anypb.New(&updatepb.Acceptance{AcceptedRequestMessageId: msg.GetId(), AcceptedRequestSequencingEventId: msg.GetEventId(), AcceptedRequest: &req})
	s.Require().NoError(err)
	resp, err := anypb.New(&updatepb.Response{Meta: req.GetMeta(), Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: payloads.EncodeString("ok")}}})
	s.Require().NoError(err)
	protocol := func(id string) *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE, Attributes: &commandpb.Command_ProtocolMessageCommandAttributes{
			ProtocolMessageCommandAttributes: &commandpb.ProtocolMessageCommandAttributes{MessageId: id}}}
	}
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.GetTaskToken(), Identity: "sync-replication-test",
		Commands: []*commandpb.Command{protocol(updateID + "/accepted"), protocol(updateID + "/completed")},
		Messages: []*protocolpb.Message{
			{Id: updateID + "/accepted", ProtocolInstanceId: updateID, Body: acc},
			{Id: updateID + "/completed", ProtocolInstanceId: updateID, Body: resp},
		},
	})
	s.Require().NoError(err)
	select {
	case res := <-done:
		s.Require().NoError(res.err, "the update was not aborted")
		outcome := res.outcome
		if outcome == nil { // the long poll returned at an earlier stage (server-side wait timeout)
			poll, err := s.clusters[0].FrontendClient().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
				Namespace:  ns.Name,
				UpdateRef:  &updatepb.UpdateRef{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, UpdateId: updateID},
				WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
			})
			s.Require().NoError(err)
			outcome = poll.GetOutcome()
		}
		s.Equal("ok", decodeResult(outcome.GetSuccess()))
	case <-time.After(time.Minute):
		s.FailNow("update did not complete")
	}
}

// Same regression for a SPECULATIVE workflow task (the case the updates workstream hit): an update on an
// idle run creates a speculative workflow task that exists only in the cached mutable state. It is held
// (forced via syncrepl.wft.forceHeld for a few dispatch attempts) and must survive: before the fix the
// held path failed the transaction, cleared the cache and dropped it ("Workflow task not found").
func (s *SyncReplicationTestSuite) TestHeldSpeculativeWorkflowTaskSurvives() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "held-spec-wft-" + uuid.NewString()
	updateID := "u-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.respondWFT(ctx, 0, first) // idle: no pending workflow task

	captureHandler, ok := s.clusters[0].Host().GetMetricsHandler().(*metricstest.CaptureHandler)
	s.Require().True(ok, "cluster metrics handler does not support capture")
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)
	forced := injectFP(s, 0, ns.ID, syncreplication.WFTForceHeld)
	forced.On(failpoint.Times(6))
	done := make(chan heldWFTUpdateResult, 1)
	go func() {
		resp, err := s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         ns.Name,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
			WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
			Request: &updatepb.Request{
				Meta:  &updatepb.Meta{UpdateId: updateID, Identity: "sync-replication-test"},
				Input: &updatepb.Input{Name: "my-update", Args: payloads.EncodeString("in")},
			},
		})
		done <- heldWFTUpdateResult{outcome: resp.GetOutcome(), err: err}
	}()
	s.completeHeldUpdate(ctx, ns.Name, tq, wfID, r.runID, updateID, done)
	s.Empty(capture.Snapshot()[metrics.WorkflowExecutionUpdateAborted.Name()],
		"held dispatch attempts must not abort the admitted update (cached mutable state kept)")
}
