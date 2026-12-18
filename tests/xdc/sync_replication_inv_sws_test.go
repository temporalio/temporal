package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	commonsr "go.temporal.io/server/common/syncreplication"
)

// dbMutableStateOn reads a run's mutable state from a cluster's own database (no forwarding); nil if absent.
func (s *SyncReplicationTestSuite) dbMutableStateOn(ctx context.Context, clusterIdx int, ns, workflowID, runID string) *persistencespb.WorkflowMutableState {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return nil
	}
	return resp.GetDatabaseMutableState()
}

// INV-SWS-1: SignalWithStart (FAIL) that only signals an existing run that was started PLAIN (async, no
// barrier) while the replication stream to B is blocked. CONFIRMED is only correct if, at reply time,
// B's own database holds the signal AND the whole prefix (the plain start, the first workflow task).
// With the stream blocked, the only way B can have them is the barrier's EnsureReplicated pull, which
// completes before the reply.
func (s *SyncReplicationTestSuite) TestInvSWS_ExistingPlainRunConfirmedCoversPrefix() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "inv-sws-existing-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID) // nothing for this workflow reaches B by the stream

	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)})
	s.Nil(s.dbMutableStateOn(ctx, 1, ns.Name, wfID, runID), "precondition: the plain start is not on B")

	reqID := uuid.NewString()
	r := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(runID, r.runID, "signal-only SWS")
	s.Equal(commonsr.StatusConfirmed, r.status)

	// The run is idle (no poller): A makes no transition after the SWS transaction.
	msA := s.dbMutableStateOn(ctx, 0, ns.Name, wfID, runID)
	msB := s.dbMutableStateOn(ctx, 1, ns.Name, wfID, runID)
	s.Require().NotNil(msA)
	s.Require().NotNil(msB, "CONFIRMED: the run (its plain start) is on B")
	s.EqualValues(1, msB.GetExecutionInfo().GetSignalCount(), "CONFIRMED: the signal is on B")
	s.Contains(msB.GetSignalRequestedIds(), reqID, "CONFIRMED: the SWS request id is recorded on B")
	s.Equal(msA.GetNextEventId(), msB.GetNextEventId(), "B has every event A has (the whole prefix)")
	s.Equal(msA.GetExecutionInfo().GetTransitionHistory(), msB.GetExecutionInfo().GetTransitionHistory(),
		"B's transition history reaches the signal's transition")
}

// INV-SWS-2: same, but B cannot confirm (passive down, stream blocked): the FAIL reply must never be
// CONFIRMED (nor ASYNC_FALLBACK, RT-4), and B must not have the signal.
func (s *SyncReplicationTestSuite) TestInvSWS_ExistingPlainRunPassiveDownNeverConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "inv-sws-down-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)

	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)})
	up := s.passiveDown(1, ns.ID, false)
	defer up()

	r := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 2000)
	s.Require().Error(r.err, "status %q", r.status)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	msB := s.dbMutableStateOn(ctx, 1, ns.Name, wfID, runID)
	s.True(msB == nil || msB.GetExecutionInfo().GetSignalCount() == 0, "the signal is not on B")
}
