package xdc

import (
	"context"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
)

// IC-G1 / SURF-C-ICG1 (ClientOps.tla counterexample, rule tagReapplyTerm). An asynchronously started run;
// a replicated terminate on A that stays UNCONFIRMED; a forced failover to B (which never got it) and B
// makes progress; A's losing branch is reapplied onto B, which terminates the run there. That reapplied
// close must be HELD (G20 close barrier) until A confirms it: result waiters and visibility must not see
// "terminated" before, or a second failover back to A could reopen an observed-closed run
// (ObservedCloseIsFinal).
func (s *SyncReplicationTestSuite) TestClientOps_ReappliedTerminateCloseHeld() {
	s.reappliedTerminate(false)
}

// Negative control: with tagReapplyTerm planted off, the reapplied (unconfirmed) close IS observed.
func (s *SyncReplicationTestSuite) TestClientOps_ReappliedTerminateCloseHeld_NegativeControl() {
	s.reappliedTerminate(true)
}

func (s *SyncReplicationTestSuite) reappliedTerminate(plantBug bool) {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	if plantBug {
		injectFP(s, 1, ns.ID, syncreplication.PlantedSkipTagReapplyTerm).On()
	}
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-icg1-")
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	blocked := s.blockReplicationForWorkflow(1, wfID)

	// 1. replicated terminate on A, unconfirmed (B never gets it)
	upB := s.passiveDown(1, ns.ID, false)
	r := s.replTerminate(ctx, 0, ns.Name, wfID, runID, "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	upB()
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.statusOn(ctx, 1, ns.Name, wfID, runID))

	// 2. forced failover to B; B progresses on its own branch
	s.failoverToNewActiveCluster(ctx, ns.Name)
	s.signalWorkflowOn(ctx, 1, ns.Name, wfID, "b-progress")

	// 3. A (now passive) cannot confirm B's barriers; a result waiter watches B
	downA := s.passiveDown(0, ns.ID, false)
	waiter := s.closeWaiter(ctx, 1, ns.Name, exec)

	// 4. A's losing branch reaches B and is reapplied: the run terminates on B
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 1, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(500*time.Millisecond)))
	if plantBug {
		select {
		case res := <-waiter:
			s.Require().NoError(res.err)
			s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, res.event.GetEventType(),
				"negative control: the untagged reapplied close is observed while A cannot confirm it")
		case <-time.After(time.Minute):
			s.FailNow("negative control did not fire: the untagged close was not observed")
		}
		downA()
		return
	}
	ms := s.dbMutableState(ctx, 1, ns.Name, wfID, runID)
	s.True(ms.GetExecutionInfo().GetSyncReplicated(), "tagReapplyTerm: the winner run is marked replicated")
	s.Contains(ms.GetExecutionInfo().GetReplicationBarriers(), commonsr.KeyClose, "the reapplied close is a held close (G20)")

	// 5. while unconfirmed: nobody observes the close
	select {
	case res := <-waiter:
		s.FailNow("a result waiter observed the reapplied (unconfirmed) close", "%v %v", res.event, res.err)
	case <-time.After(6 * time.Second):
	}
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 1, ns.Name, wfID, runID),
		"visibility must not show the reapplied termination before it is confirmed")

	// 6. A confirms: the close is released
	downA()
	select {
	case res := <-waiter:
		s.Require().NoError(res.err)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, res.event.GetEventType())
	case <-time.After(2 * time.Minute):
		s.FailNow("the confirmed close was never delivered to the waiter")
	}
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 0, ns.Name, wfID, runID), "and A has it")
}

// SURF-C-ICG1 provenance: a PLAIN (async-only) terminate that is reapplied after a forced failover must NOT be
// held hostage by sync replication: with the passive (A) unable to confirm anything, the reapplied close is
// still delivered to result waiters and visibility (no behavior the workflow never opted into).
func (s *SyncReplicationTestSuite) TestClientOps_ReappliedAsyncTerminateNotHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-icg1-async-")
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	blocked := s.blockReplicationForWorkflow(1, wfID)

	_, err := s.clusters[0].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: exec, Reason: "plain async terminate"})
	s.Require().NoError(err)
	s.False(s.dbMutableState(ctx, 0, ns.Name, wfID, runID).GetExecutionInfo().GetSyncReplicated())

	s.failoverToNewActiveCluster(ctx, ns.Name)
	s.signalWorkflowOn(ctx, 1, ns.Name, wfID, "b-progress")
	downA := s.passiveDown(0, ns.ID, false) // A can never confirm
	defer downA()
	waiter := s.closeWaiter(ctx, 1, ns.Name, exec)
	drainBlocked(blocked)

	select {
	case res := <-waiter:
		s.Require().NoError(res.err)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, res.event.GetEventType())
	case <-time.After(90 * time.Second):
		s.FailNow("the reapplied ASYNC terminate's close was held (an async workflow must never wait for sync confirmation)")
	}
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.visStatus(ctx, 1, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}
