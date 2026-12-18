package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/persistence/serialization"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
)

// INV-CHAOS1 (chaos finding CHAOS-1): a CONFIRMED replicated signal was delivered twice.
//
// The run R1 reached the new active A (cluster 1) through the sync barrier's pull while the replication
// stream's FIRST SyncVersionedTransition task for R1 (IsFirstSync, full history from event 1) was delayed.
// By the time that task was applied on A, A was active and R1 was no longer A's current run (A had
// reset it). The first-sync handler rebuilt R1 from scratch and called CreateWorkflow, which took the
// zombie / bypass-current path and reapplied EVERY reapplicable event of R1 (from event 1) to A's
// current run BEFORE discovering that R1 already existed. The current run shares R1's prefix, so the
// signal landed twice (on the closed-current variant, via the events-reapplication reset).
//
// Signals are sent without a request id (as the chaos harness's SDK client did), so SIG-4's
// request-id dedupe cannot hide the duplicate.

// invChaos1Setup: R1 SignalWithStart-ed on cluster 0 (CONFIRMED, no request id) with cluster 1's stream
// tasks for the workflow held, then a failover to cluster 1 and a reset of R1 there.
// Returns the namespace, workflow id, R1, the reset run and the held stream tasks.
func (s *SyncReplicationTestSuite) invChaos1Setup(ctx context.Context, stripRequestIDs bool) (bufferedEventsNamespace, *taskqueuepb.TaskQueue, string, string, string, <-chan *blockedReplicationTask) {
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "inv-chaos1-" + uuid.NewString()
	var transform []func(*replicationspb.ReplicationTask) error
	if stripRequestIDs {
		transform = append(transform, stripSignalRequestIDs)
	}
	blocked := s.blockReplicationForWorkflow(1, wfID, transform...)

	r := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, "", tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)
	r1 := r.runID
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, r1)
	s.Require().True(exists, "CONFIRMED: R1 is in cluster 1's own database (barrier pull; stream held)")
	h := s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r1})
	s.Require().Equal(1, countSignalsNamed(h, "sws"))

	s.failoverToNewActiveCluster(ctx, ns.Name)

	// The new active runs a workflow task, then resets R1 to it: the reset run shares R1's prefix
	// (including the signal) and becomes current; R1 is terminated and no longer current.
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Require().Equal(r1, task.GetWorkflowExecution().GetRunId())
	s.respondWFT(ctx, 1, task)
	resetResp, err := s.clusters[1].FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 ns.Name,
		WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r1},
		Reason:                    "inv-chaos1",
		WorkflowTaskFinishEventId: task.GetStartedEventId() + 1,
		RequestId:                 uuid.NewString(),
	})
	s.Require().NoError(err)
	reset := resetResp.GetRunId()
	s.Require().NotEqual(r1, reset)
	s.Require().Equal(reset, s.currentRun(ctx, 1, ns.Name, wfID))
	h = s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: reset})
	s.Require().Equal(1, countSignalsNamed(h, "sws"), "the reset run carries the signal once, in its shared prefix")
	return ns, tq, wfID, r1, reset, blocked
}

// stripSignalRequestIDs removes the request ids of the signal events a SyncVersionedTransition task
// carries, so the late task looks like the chaos run's (an SDK client that sends no request id):
// request-id dedupe (SIG-4) then cannot hide a reapply of the prefix, only INV-CHAOS1's existence check can.
func stripSignalRequestIDs(task *replicationspb.ReplicationTask) error {
	artifact := task.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
	if artifact == nil {
		return nil
	}
	serializer := serialization.NewSerializer()
	for i, blob := range artifact.GetEventBatches() {
		events, err := serializer.DeserializeEvents(blob)
		if err != nil {
			return err
		}
		for _, e := range events {
			if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				a.RequestId = ""
			}
		}
		if artifact.EventBatches[i], err = serializer.SerializeEvents(events); err != nil {
			return err
		}
	}
	return nil
}

// releaseHeldTasks runs every held stream task for the workflow (including tasks that arrive while
// draining) and returns once none has arrived for quiet.
func releaseHeldTasks(ctx context.Context, blocked <-chan *blockedReplicationTask, quiet time.Duration) int {
	n := 0
	for {
		select {
		case t := <-blocked:
			t.run()
			n++
		case <-time.After(quiet):
			return n
		case <-ctx.Done():
			return n
		}
	}
}

func countSignalsNamed(history []*historypb.HistoryEvent, name string) int {
	n := 0
	for _, e := range history {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED &&
			e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == name {
			n++
		}
	}
	return n
}

// requireDeliveredOnce: on both clusters, the workflow's current run has the signal exactly once.
func (s *SyncReplicationTestSuite) invChaos1RequireDeliveredOnce(ctx context.Context, ns bufferedEventsNamespace, wfID string) {
	time.Sleep(5 * time.Second) //nolint:forbidigo // a reapply-driven duplicate (or reset) would appear in this window
	cur := s.currentRun(ctx, 1, ns.Name, wfID)
	h := s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: cur})
	s.Equal(1, countSignalsNamed(h, "sws"), "CONFIRMED signal delivered exactly once in the current run %s on the active", cur)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, cur, s.currentRun(ctx, 0, ns.Name, wfID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	h = s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: cur})
	s.Equal(1, countSignalsNamed(h, "sws"), "and on the passive")
}

// Closed current run (the chaos shape): the late first-sync task's reapply hits a CLOSED current run,
// so the reapply resets it and the reset run receives the prefix signal again.
func (s *SyncReplicationTestSuite) TestInvChaos1_LateFirstSyncTaskOntoClosedResetRun() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns, tq, wfID, r1, reset, blocked := s.invChaos1Setup(ctx, false)

	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Require().Equal(reset, task.GetWorkflowExecution().GetRunId())
	s.respondWFT(ctx, 1, task, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	})
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.statusOn(ctx, 1, ns.Name, wfID, reset))

	s.Positive(releaseHeldTasks(ctx, blocked, 10*time.Second), "R1's delayed stream tasks reach cluster 1")
	s.invChaos1RequireDeliveredOnce(ctx, ns, wfID)
	s.NotEqual(r1, s.currentRun(ctx, 1, ns.Name, wfID))
}

// Running current run: the late first-sync task's reapply hits the RUNNING reset run directly.
func (s *SyncReplicationTestSuite) TestInvChaos1_LateFirstSyncTaskOntoRunningResetRun() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns, _, wfID, _, reset, blocked := s.invChaos1Setup(ctx, false)

	s.Positive(releaseHeldTasks(ctx, blocked, 10*time.Second), "R1's delayed stream tasks reach cluster 1")
	s.invChaos1RequireDeliveredOnce(ctx, ns, wfID)
	s.Equal(reset, s.currentRun(ctx, 1, ns.Name, wfID), "nothing resets the running reset run")
}

// The chaos shape exactly: the late first-sync task's signal carries no request id (closed current run).
func (s *SyncReplicationTestSuite) TestInvChaos1_LateFirstSyncTaskNoRequestIDOntoClosedResetRun() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns, tq, wfID, _, reset, blocked := s.invChaos1Setup(ctx, true)

	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Require().Equal(reset, task.GetWorkflowExecution().GetRunId())
	s.respondWFT(ctx, 1, task, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	})
	s.Positive(releaseHeldTasks(ctx, blocked, 10*time.Second), "R1's delayed stream tasks reach cluster 1")
	s.invChaos1RequireDeliveredOnce(ctx, ns, wfID)
	s.Equal(reset, s.currentRun(ctx, 1, ns.Name, wfID), "the closed reset run is not reset again")
}

// INV-CHAOS1 shape 2 (chaos seed 5103): a replicated signal with request id X is committed on the old
// active A but not confirmed (B unreachable); after a forced failover the new active B writes X again
// (the sender's transfer task re-ran there) and that write is itself UNCONFIRMED (A unreachable), then
// confirmed by a same-id retry (dedupe). Only then does A's branch reach B. The losing copy of X must be
// dropped by the request-id dedupe (SIG-4), not reapplied.
func (s *SyncReplicationTestSuite) TestInvChaos1_SameRequestIDUnconfirmedOnNewActiveThenReapplied() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "inv-chaos1-sameid-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	up1 := s.passiveDown(1, ns.ID, false)
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "x", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up1()
	up0 := s.passiveDown(0, ns.ID, false)
	r = s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "x", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "B's own write of X is unconfirmed: %v", r.err)
	up0()
	await.Require(ctx, s.T(), func(t *await.T) {
		rr := s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "x", "fail", 2000)
		require.NoError(t, rr.err)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))

	s.Positive(releaseHeldTasks(ctx, blocked, 10*time.Second), "A's branch reaches B")
	time.Sleep(5 * time.Second) //nolint:forbidigo // a reapply-driven duplicate would appear in this window
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	h := s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, exec)
	s.Equal(1, countSignalsWithRequestID(h, reqID), "X delivered once on the new active")
	s.Equal(1, countSignalsNamed(h, "x"))
}

// INV-CHAOS1 shape 2, exact: X is a SignalExternal request id. After the new active B delivers X (the
// sender's SignalExecutionTask re-ran there), that task removes X from the target's recorded request ids
// (RemoveSignalMutableState, transfer_queue_active_task_executor.go). When A's losing copy of X then
// reaches B, the request-id dedupe no longer knows X and the signal is reapplied a second time.
func (s *SyncReplicationTestSuite) TestInvChaos1_SignalExternalCleanupThenLosingCopyReapplied() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "inv-chaos1-sigext-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	up1 := s.passiveDown(1, ns.ID, false)
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "x", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up1()
	r = s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "x", "fail", 5000)
	s.Require().NoError(r.err)
	// What the sender's transfer task does after a successful SignalExternal delivery.
	_, err := s.clusters[1].HistoryClient().RemoveSignalMutableState(ctx, &historyservice.RemoveSignalMutableStateRequest{
		NamespaceId:       ns.ID,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
		RequestId:         reqID,
	})
	s.Require().NoError(err)

	s.Positive(releaseHeldTasks(ctx, blocked, 10*time.Second), "A's branch reaches B")
	time.Sleep(5 * time.Second) //nolint:forbidigo // a reapply-driven duplicate would appear in this window
	h := s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID})
	s.Equal(1, countSignalsWithRequestID(h, reqID), "X delivered once on the new active")
}
