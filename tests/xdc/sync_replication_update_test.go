package xdc

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/anypb"
)

// Phase 2: replicated Workflow Updates (decisions UPD-1..UPD-8, docs/decisions-phase2.md).

type syncUpdateResult struct {
	outcome string // decoded success payload ("" if none)
	stage   enumspb.UpdateWorkflowExecutionLifecycleStage
	status  string
	err     error
}

func updateHeader(onUnavailable string, timeoutMs int64) *commonpb.Header {
	if onUnavailable == "" {
		return nil
	}
	return syncHeader(onUnavailable, timeoutMs)
}

// syncUpdate sends UpdateWorkflowExecution (wait for COMPLETED). onUnavailable "" = no replication header.
func (s *SyncReplicationTestSuite) syncUpdate(ctx context.Context, clusterIdx int, ns, wfID, updateID, onUnavailable string, timeoutMs int64) syncUpdateResult {
	var md metadata.MD
	resp, err := s.clusters[clusterIdx].FrontendClient().UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID},
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
		Request: &updatepb.Request{
			Meta:  &updatepb.Meta{UpdateId: updateID, Identity: "sync-replication-test"},
			Input: &updatepb.Input{Name: "sync-update", Header: updateHeader(onUnavailable, timeoutMs)},
		},
	}, grpc.Header(&md))
	return updateResultOf(resp.GetOutcome(), resp.GetStage(), md, err)
}

func updateResultOf(outcome *updatepb.Outcome, stage enumspb.UpdateWorkflowExecutionLifecycleStage, md metadata.MD, err error) syncUpdateResult {
	r := syncUpdateResult{err: err, stage: stage}
	if err == nil {
		if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
			r.status = v[0]
		}
		if p := outcome.GetSuccess(); p != nil {
			_ = payloads.Decode(p, &r.outcome)
		}
	}
	return r
}

// asyncUpdate runs syncUpdate in the background.
func (s *SyncReplicationTestSuite) asyncUpdate(ctx context.Context, clusterIdx int, ns, wfID, updateID, onUnavailable string, timeoutMs int64) <-chan syncUpdateResult {
	ch := make(chan syncUpdateResult, 1)
	go func() { ch <- s.syncUpdate(ctx, clusterIdx, ns, wfID, updateID, onUnavailable, timeoutMs) }()
	return ch
}

func (s *SyncReplicationTestSuite) awaitUpdate(ch <-chan syncUpdateResult, within time.Duration) syncUpdateResult {
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		s.FailNow("update did not return")
		return syncUpdateResult{}
	}
}

func updateRequestMsg(task *workflowservice.PollWorkflowTaskQueueResponse, updateID string) (*protocolpb.Message, *updatepb.Request) {
	for _, m := range task.GetMessages() {
		var req updatepb.Request
		if m.GetBody().UnmarshalTo(&req) == nil && req.GetMeta().GetUpdateId() == updateID {
			return m, &req
		}
	}
	return nil, nil
}

// updateAdmittedEvent returns the UpdateAdmitted event for updateID in the task's history (how a
// reapplied update reaches the worker), or nil.
func updateAdmittedEvent(task *workflowservice.PollWorkflowTaskQueueResponse, updateID string) *historypb.HistoryEvent {
	for _, e := range task.GetHistory().GetEvents() {
		if e.GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest().GetMeta().GetUpdateId() == updateID {
			return e
		}
	}
	return nil
}

// taskCarriesUpdate reports whether the task delivers updateID: as a protocol message or as an
// UpdateAdmitted event.
func taskCarriesUpdate(task *workflowservice.PollWorkflowTaskQueueResponse, updateID string) bool {
	m, _ := updateRequestMsg(task, updateID)
	return m != nil || updateAdmittedEvent(task, updateID) != nil
}

// completeUpdateTask answers a workflow task carrying updateID: accept + complete with result.
func (s *SyncReplicationTestSuite) completeUpdateTask(ctx context.Context, clusterIdx int, task *workflowservice.PollWorkflowTaskQueueResponse, updateID, result string, extra ...*commandpb.Command) {
	s.T().Helper()
	msg, req := updateRequestMsg(task, updateID)
	acceptance := &updatepb.Acceptance{AcceptedRequestMessageId: msg.GetId(), AcceptedRequestSequencingEventId: msg.GetEventId(), AcceptedRequest: req}
	if msg == nil {
		ev := updateAdmittedEvent(task, updateID)
		s.Require().NotNil(ev, "workflow task must carry update %s", updateID)
		req = ev.GetWorkflowExecutionUpdateAdmittedEventAttributes().GetRequest()
		// As the SDK does for an admitted-event update: the request is in history, not in the acceptance.
		acceptance = &updatepb.Acceptance{AcceptedRequestMessageId: updateID + "/request", AcceptedRequestSequencingEventId: ev.GetEventId()}
	}
	acc, err := anypb.New(acceptance)
	s.Require().NoError(err)
	done, err := anypb.New(&updatepb.Response{Meta: req.GetMeta(), Outcome: &updatepb.Outcome{
		Value: &updatepb.Outcome_Success{Success: payloads.EncodeString(result)},
	}})
	s.Require().NoError(err)
	commands := append([]*commandpb.Command{
		protocolCommand(updateID + "/accepted"), protocolCommand(updateID + "/completed"),
	}, extra...)
	_, err = s.clusters[clusterIdx].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.GetTaskToken(),
		Identity:  "sync-replication-test",
		Commands:  commands,
		Messages: []*protocolpb.Message{
			{Id: updateID + "/accepted", ProtocolInstanceId: updateID, Body: acc},
			{Id: updateID + "/completed", ProtocolInstanceId: updateID, Body: done},
		},
	})
	s.Require().NoError(err)
}

func protocolCommand(msgID string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE,
		Attributes: &commandpb.Command_ProtocolMessageCommandAttributes{
			ProtocolMessageCommandAttributes: &commandpb.ProtocolMessageCommandAttributes{MessageId: msgID},
		},
	}
}

func (s *SyncReplicationTestSuite) respondEmpty(ctx context.Context, clusterIdx int, task *workflowservice.PollWorkflowTaskQueueResponse, commands ...*commandpb.Command) {
	s.T().Helper()
	_, err := s.clusters[clusterIdx].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.GetTaskToken(), Identity: "sync-replication-test", Commands: commands,
	})
	s.Require().NoError(err)
}

func (s *SyncReplicationTestSuite) dbMutableState(ctx context.Context, clusterIdx int, ns, wfID, runID string) *persistencespb.WorkflowMutableState {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return nil
	}
	return resp.GetDatabaseMutableState()
}

// updateCompletedOn reports whether cluster idx has the update's completion recorded in mutable state.
func (s *SyncReplicationTestSuite) updateCompletedOn(ctx context.Context, clusterIdx int, ns, wfID, runID, updateID string) bool {
	ms := s.dbMutableState(ctx, clusterIdx, ns, wfID, runID)
	return ms.GetExecutionInfo().GetUpdateInfos()[updateID].GetCompletion() != nil
}

// updateEvents counts UPDATE_ACCEPTED / UPDATE_COMPLETED events for updateID, and returns the outcome
// payloads recorded in history (all of them: more than one would be a double application).
func (s *SyncReplicationTestSuite) updateEvents(ctx context.Context, clusterIdx int, ns, wfID, runID, updateID string) (accepted int, outcomes []string) {
	for _, e := range s.getWorkflowHistory(ctx, s.T(), clusterIdx, ns, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}) {
		if a := e.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil && a.GetProtocolInstanceId() == updateID {
			accepted++
		}
		if c := e.GetWorkflowExecutionUpdateCompletedEventAttributes(); c != nil && c.GetMeta().GetUpdateId() == updateID {
			var out string
			_ = payloads.Decode(c.GetOutcome().GetSuccess(), &out)
			outcomes = append(outcomes, out)
		}
	}
	return accepted, outcomes
}

// startIdleWorkflow sync-starts a workflow and completes its first workflow task with no commands.
func (s *SyncReplicationTestSuite) startIdleWorkflow(ctx context.Context, ns bufferedEventsNamespace, tq *taskqueuepb.TaskQueue, prefix string) (string, string) {
	wfID := prefix + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)
	s.respondEmpty(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second))
	return wfID, r.runID
}

// ---------------------------------------------------------------- tests

// UPD-1: a replicated update's response (CONFIRMED) is returned only once its outcome is on the
// passive. The async stream is blocked for the workflow, so only the barrier pull can deliver it. The
// update is delivered on a SPECULATIVE workflow task (no pending task when it arrived).
func (s *SyncReplicationTestSuite) TestUpdate_OutcomeOnPassiveBeforeResponse() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-")
	s.blockReplicationForWorkflow(1, wfID)

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 5000)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	r := s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.Equal("result-A", r.outcome)
	s.True(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"), "a CONFIRMED outcome must already be on the passive")

	// Untagged update on the same namespace: no status, not held.
	ch = s.asyncUpdate(ctx, 0, ns.Name, wfID, "u-plain", "", 0)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u-plain", "plain")
	r = s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(r.err)
	s.Empty(r.status, "an update without the header reports no replication status")
}

// UPD-1/UPD-2 + speculative WFT under a hold: the passive is down, so the update's outcome cannot be
// confirmed: the FAIL-mode caller gets ReplicationUnconfirmed (outcome unknown), the run's next
// workflow task -- here a SPECULATIVE one created by a second update -- is held, and a retry with the
// same update ID dedupes to the same outcome once the passive is back.
func (s *SyncReplicationTestSuite) TestUpdate_UnconfirmedHoldsNextWFTAndRetryDedupes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-held-")
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 800)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	r := s.awaitUpdate(ch, time.Minute)
	s.Require().Error(r.err)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.False(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"))

	// A second (untagged) update creates a speculative workflow task: it must not be dispatched while
	// u1's outcome is unconfirmed (UPD-2 A).
	ch2 := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u2", "", 0)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "next workflow task must be held until u1 is confirmed")

	up()
	retry := s.syncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.Equal("result-A", retry.outcome, "the retry dedupes to the recorded outcome")
	s.True(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"))

	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute), "u2", "result-2")
	s.Require().NoError(s.awaitUpdate(ch2, time.Minute).err)
	accepted, outcomes := s.updateEvents(ctx, 0, ns.Name, wfID, runID, "u1")
	s.Equal(1, accepted)
	s.Equal([]string{"result-A"}, outcomes, "applied exactly once")
}

// An update admitted while a workflow task is IN FLIGHT is delivered on the next workflow task; its
// outcome is still confirmed before the response (no buffered events block the barrier pull because
// the update's own accept/complete is written by the completing task, and the next task is held).
func (s *SyncReplicationTestSuite) TestUpdate_DuringInFlightWorkflowTask() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-upd-inflight-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second) // in flight
	s.blockReplicationForWorkflow(1, wfID)

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 10_000)
	time.Sleep(time.Second) // let the update be admitted behind the in-flight task (in-memory, no event)
	s.respondEmpty(ctx, 0, first)

	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.completeUpdateTask(ctx, 0, next, "u1", "result-A")
	res := s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(res.err)
	s.Equal(commonsr.StatusConfirmed, res.status)
	s.Equal("result-A", res.outcome)
	s.True(s.updateCompletedOn(ctx, 1, ns.Name, wfID, r.runID, "u1"))
}

// Forced failover after a CONFIRMED update: the outcome is not lost and is not re-executed: a retry
// (and a poll) on the new active returns the SAME outcome, no workflow task runs the update again.
func (s *SyncReplicationTestSuite) TestUpdate_ForcedFailoverAfterConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-failover-")
	s.blockReplicationForWorkflow(1, wfID) // only the barrier can carry the outcome

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 5000)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	r := s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	retry := s.syncUpdate(ctx, 1, ns.Name, wfID, "u1", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal("result-A", retry.outcome, "the confirmed outcome survives the failover")
	s.Equal(commonsr.StatusConfirmed, retry.status, "receiving-side release: the outcome came from the old active")

	var md metadata.MD
	poll, err := s.clusters[1].FrontendClient().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
		Namespace:  ns.Name,
		UpdateRef:  &updatepb.UpdateRef{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, UpdateId: "u1"},
		WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
	}, grpc.Header(&md))
	s.Require().NoError(err)
	pr := updateResultOf(poll.GetOutcome(), poll.GetStage(), md, nil)
	s.Equal("result-A", pr.outcome)
	s.Equal(commonsr.StatusConfirmed, pr.status)

	s.Nil(s.pollWFT(ctx, 1, ns.Name, tq, 5*time.Second), "the update is not re-executed on the new active")
	accepted, outcomes := s.updateEvents(ctx, 1, ns.Name, wfID, runID, "u1")
	s.Equal(1, accepted)
	s.Equal([]string{"result-A"}, outcomes)
}

// The passive applied the outcome but the confirmation was lost: ReplicationUnconfirmed; the retry with
// the same update ID dedupes (no second execution) and confirms from the passive's fast path.
func (s *SyncReplicationTestSuite) TestUpdate_AckLostRetryDedupes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-acklost-")
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, true) // apply, then lose the reply

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 800)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	r := s.awaitUpdate(ch, time.Minute)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	s.True(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"), "the passive applied it")

	up()
	retry := s.syncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.Equal("result-A", retry.outcome)
	accepted, outcomes := s.updateEvents(ctx, 0, ns.Name, wfID, runID, "u1")
	s.Equal(1, accepted)
	s.Equal([]string{"result-A"}, outcomes)
}

// UPD-3: passive degraded. FAIL: rejected before admission (no worker ever sees it); a known update
// ID still dedupes. ASYNC: admitted untagged, async_fallback.
func (s *SyncReplicationTestSuite) TestUpdate_DegradedPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, _ := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-degraded-")
	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "known", "fail", 5000)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "known", "k")
	s.Require().NoError(s.awaitUpdate(ch, time.Minute).err)

	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	r := s.syncUpdate(ctx, 0, ns.Name, wfID, "new", "fail", 2000)
	s.True(commonsr.IsUnavailableError(r.err), "want ReplicationUnavailable, got %v", r.err)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 3*time.Second), "a rejected update never reaches a worker")

	r = s.syncUpdate(ctx, 0, ns.Name, wfID, "known", "fail", 2000)
	s.Require().NoError(r.err, "a known update id is never rejected (dedupe first)")
	s.Equal("k", r.outcome)

	ch = s.asyncUpdate(ctx, 0, ns.Name, wfID, "async", "async", 2000)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "async", "a")
	r = s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusAsyncFallback, r.status)
}

// UPD-7: Update-with-Start with the header on the START operation only: the start is a sync start,
// the update is replicated too, and the multi-operation reply is CONFIRMED only once the run and the
// update's outcome are on the passive (stream blocked: only the barrier pull can deliver them).
func (s *SyncReplicationTestSuite) TestUpdate_UpdateWithStartSync() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-uws-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)

	type res struct {
		resp *workflowservice.ExecuteMultiOperationResponse
		md   metadata.MD
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		var md metadata.MD
		resp, err := s.clusters[0].FrontendClient().ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: ns.Name,
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				{Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{StartWorkflow: &workflowservice.StartWorkflowExecutionRequest{
					Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
					TaskQueue: tq, RequestId: uuid.NewString(), Identity: "sync-replication-test",
					WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
					Header:                   syncHeader("fail", 5000),
				}}},
				{Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{UpdateWorkflow: &workflowservice.UpdateWorkflowExecutionRequest{
					Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID},
					WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
					Request:    &updatepb.Request{Meta: &updatepb.Meta{UpdateId: "u1"}, Input: &updatepb.Input{Name: "sync-update"}},
				}}},
			},
		}, grpc.Header(&md))
		ch <- res{resp, md, err}
	}()
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	var out res
	select {
	case out = <-ch:
	case <-time.After(time.Minute):
		s.FailNow("update-with-start did not return")
	}
	s.Require().NoError(out.err)
	s.Equal([]string{commonsr.StatusConfirmed}, out.md.Get(commonsr.ResponseStatusHeader))
	runID := out.resp.GetResponses()[0].GetStartWorkflow().GetRunId()
	upd := out.resp.GetResponses()[1].GetUpdateWorkflow()
	var got string
	s.Require().NoError(payloads.Decode(upd.GetOutcome().GetSuccess(), &got))
	s.Equal("result-A", got)
	s.True(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"), "start + outcome on the passive")
}

// UPD-5: forced failover with an UNCONFIRMED update on the old active (its response was never
// returned); the client retries it on the new active, which runs it and then CLOSES the workflow.
// When the old active rejoins, its losing branch's UPDATE_ACCEPTED is reapplied onto the closed
// winner (reset path, no registry): it must be skipped by Update ID -- not fail with "Update ID
// already present" -- and both clusters converge with the update applied once.
func (s *SyncReplicationTestSuite) TestUpdate_ReapplyOnLosingBranchDedupes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-reapply-")
	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)

	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 800)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	s.Require().True(commonsr.IsUnconfirmedError(s.awaitUpdate(ch, time.Minute).err))
	s.Require().False(s.updateCompletedOn(ctx, 1, ns.Name, wfID, runID, "u1"))

	// Forced failover while the old active's update never reached the new active.
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	// The new active cannot confirm with the old one (it would pull from the losing branch): use no
	// header for the retry here -- what matters is that the update runs on the winner under the SAME id.
	ch = s.asyncUpdate(ctx, 1, ns.Name, wfID, "u1", "", 0)
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.completeUpdateTask(ctx, 1, task, "u1", "result-B", completeWorkflowCommand())
	rb := s.awaitUpdate(ch, time.Minute)
	s.Require().NoError(rb.err)
	s.Equal("result-B", rb.outcome)

	// Old active rejoins: let its blocked tasks and the stream through; the losing branch's events are
	// reapplied to the (closed) winner.
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		msB := s.dbMutableState(ctx, 1, ns.Name, wfID, runID)
		msA := s.dbMutableState(ctx, 0, ns.Name, wfID, runID)
		require.NotNil(t, msA)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, msB.GetExecutionState().GetStatus())
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, msA.GetExecutionState().GetStatus(), "old active converges on the winner")
		require.Equal(t, s.currentRun(ctx, 1, ns.Name, wfID), s.currentRun(ctx, 0, ns.Name, wfID))
		// The winner recorded the old active's losing branch (the backfill that triggers the reapply
		// succeeded). Before UPD-5 this replication task failed forever with "Update ID u1 is already
		// present in mutable state" and the winner kept a single version history.
		require.Len(t, msB.GetExecutionInfo().GetVersionHistories().GetHistories(), 2, "losing branch backfilled on the winner")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	s.Equal(runID, s.currentRun(ctx, 1, ns.Name, wfID), "the closed winner is not reset to re-run u1")
	_, outcomes := s.updateEvents(ctx, 1, ns.Name, wfID, runID, "u1")
	s.Equal([]string{"result-B"}, outcomes, "u1 applied once on the final branch")
}

// INV-UPD-1 (e2e TestUpdate_LostAckRetryDedupes / TestUpdate_UnconfirmedOntoClosedWinnerDropped): while the passive
// stays unreachable -- the PERF-4 member breaker opens, PassiveDegraded turns true, retries take the
// "dedupe_before_degraded" path or are suppressed by the breaker cooldown -- EVERY attempt of a FAIL update (the first
// and each retry with the same update id, as the SDK's gRPC retry sends them) gets a definitive
// ReplicationUnconfirmed reply within its barrier timeout plus slack. None is left without a reply, none is answered
// ReplicationUnavailable (that would claim "not admitted" for an update that ran).
func (s *SyncReplicationTestSuite) TestUpdate_UnconfirmedRetriesAnsweredWhileBreakerOpen() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.startIdleWorkflow(ctx, ns, tq, "sync-upd-breaker-")
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)

	const barrierMs = 800
	ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", barrierMs)
	s.completeUpdateTask(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "u1", "result-A")
	r := s.awaitUpdate(ch, time.Minute)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "first attempt: want ReplicationUnconfirmed, got %v", r.err)

	// Open the PERF-4 member breaker the way the e2e partition did: more failed barriers to the member (sync starts
	// in the same namespace) until a FAIL start is rejected "passive replica is degraded" (member unreachable).
	s.Eventually(func() bool {
		r := s.syncStart(ctx, 0, ns.Name, "sync-upd-breaker-trip-"+uuid.NewString(), uuid.NewString(), tq, "fail", 300)
		return r.err != nil && strings.Contains(r.err.Error(), "degraded")
	}, time.Minute, 50*time.Millisecond, "the member breaker opens while the passive is down")

	// The SDK retries Unavailable("ReplicationUnconfirmed") with a growing backoff: 8 retries span the breaker's
	// open/cooldown window and its probes.
	for i := 0; i < 8; i++ {
		start := time.Now()
		ch := s.asyncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", barrierMs)
		r := s.awaitUpdate(ch, barrierMs*time.Millisecond+5*time.Second)
		s.Require().Error(r.err, "retry %d", i)
		s.Require().True(commonsr.IsUnconfirmedError(r.err), "retry %d: want ReplicationUnconfirmed, got %v", i, r.err)
		s.Less(time.Since(start), barrierMs*time.Millisecond+5*time.Second, "retry %d answered within its timeout", i)
		time.Sleep(time.Duration(200*(i+1)) * time.Millisecond)
	}

	up()
	s.Eventually(func() bool {
		retry := s.syncUpdate(ctx, 0, ns.Name, wfID, "u1", "fail", 5000)
		return retry.err == nil && retry.status == commonsr.StatusConfirmed && retry.outcome == "result-A"
	}, time.Minute, time.Second, "after the passive is back the same update id confirms the recorded outcome")
	accepted, outcomes := s.updateEvents(ctx, 0, ns.Name, wfID, runID, "u1")
	s.Equal(1, accepted)
	s.Equal([]string{"result-A"}, outcomes, "applied exactly once")
}
