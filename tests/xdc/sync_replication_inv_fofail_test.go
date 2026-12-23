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
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/types/known/durationpb"
)

// INV-FOFAIL-1 (e2e TestFailover_ForcedMidWorkflow_NoForgottenDispatch, morning run on 9a2440bac3).
//
// A replicated FAIL-mode activity is dispatched and started on A. A is lost (it can neither confirm nor
// receive replication) and the namespace is failed over to B. The activity's StartToClose fires on B, the
// retry runs on B and completes there. That completion is written by B at B's failover version, so its
// author is B (derived from the version, gate.go BarrierAuthor) and the receiving-side release (G13/G17)
// does not apply: the workflow task reacting to the result needs A's confirmation and stays HELD while A
// is unreachable (design §5.5, the two-cluster limit). Once A is back it confirms and the run completes on
// B with no operator action.
//
// Before 688431176a the completion barrier inherited the dispatch barrier's origin (A), so B released its
// own unconfirmed result receiver-side; the e2e test only passed because of that bug.
func (s *SyncReplicationTestSuite) TestForcedFailover_OwnActivityResultHeldUntilOldActiveReturns() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "inv-fofail-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}

	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{
		retriedSyncActivityCommand("ship", tq, 5*time.Second),
	}})
	atA := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute) // started on A, never completed there
	s.Require().NotNil(atA)
	await.Require(ctx, s.T(), func(t *await.T) {
		ms := s.dbMutableState(ctx, 1, ns.Name, wfID, r.runID)
		require.NotNil(t, ms, "B has the run")
		require.Len(t, ms.GetActivityInfos(), 1, "B has the scheduled activity (dispatch was confirmed)")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(500*time.Millisecond)))

	// A is lost: it confirms nothing and receives nothing.
	upA := s.passiveDown(0, ns.ID, false)
	blockedA := s.blockReplicationForWorkflow(0, wfID)
	s.failoverToNewActiveCluster(ctx, ns.Name)

	// The attempt started on A times out on B; the retry is dispatched by B and completes there.
	atB := s.pollATEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(wfID, atB.GetWorkflowExecution().GetWorkflowId())
	_, err := s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		TaskToken: atB.GetTaskToken(), Identity: "inv-fofail",
	})
	s.Require().NoError(err)

	// The result was written by B: its completion barrier's author is B, so it needs A. Held.
	ms := s.dbMutableState(ctx, 1, ns.Name, wfID, r.runID)
	s.Require().NotNil(ms)
	var complete bool
	for key, b := range ms.GetExecutionInfo().GetReplicationBarriers() {
		if strings.HasPrefix(key, "act-complete/") {
			complete = true
			s.Equal(int64(2), b.GetVersionedTransition().GetNamespaceFailoverVersion(),
				"the completion is written at B's failover version (author = B)")
		}
	}
	s.Require().True(complete, "B holds an act-complete barrier")
	s.Nil(s.pollWFT(ctx, 1, ns.Name, tq, 20*time.Second),
		"two-cluster limit: B's own result is not released while the only other member (A) cannot confirm")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 1, ns.Name, wfID, r.runID))

	// A returns: it confirms and B releases without any operator action.
	upA()
	drainBlocked(blockedA)
	reaction := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(wfID, reaction.GetWorkflowExecution().GetWorkflowId())
	s.respondWFT(ctx, 1, reaction, completeWithResult("done"))
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.visStatus(ctx, 1, ns.Name, wfID, r.runID), "close released on B")
		_, _, statusA := s.runOnCluster(ctx, 0, ns.ID, wfID, r.runID)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, statusA, "A converged")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	scheduled := 0
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, exec) {
		if e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			scheduled++
		}
	}
	s.Equal(1, scheduled, "one scheduling instance (no forgotten re-issue)")
}

// retriedSyncActivityCommand: a FAIL-mode replicated activity with a short StartToClose and room to retry.
func retriedSyncActivityCommand(activityID string, tq *taskqueuepb.TaskQueue, startToClose time.Duration) *commandpb.Command {
	cmd := syncActivityCommand(activityID, tq, "fail", 60_000)
	a := cmd.GetScheduleActivityTaskCommandAttributes()
	a.StartToCloseTimeout = durationpb.New(startToClose)
	a.ScheduleToCloseTimeout = durationpb.New(5 * time.Minute)
	a.RetryPolicy = &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 50}
	return cmd
}
