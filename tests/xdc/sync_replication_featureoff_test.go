package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
)

// INV-1: the kill switch (history.enableSyncReplication) is OFF on a replicated namespace while the
// passive is unreachable. Contract (SDK-1 / SURF-C-SDK1, fail closed):
//   - FAIL activity: never dispatched; ActivityTaskFailed(ReplicationUnavailable, non-retryable) is in
//     history, so the workflow sees a typed failure and can handle it (here it completes normally).
//   - ASYNC activity and plain activity: run unheld (dispatched although the passive is down).
func (s *SyncReplicationTestSuite) TestFeatureOff_FailClosedActivityAsyncAndPlainUnheld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "feature-off-" + uuid.NewString()

	// Start while the feature is still on (so the run exists and is confirmed), then flip it off.
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.EnableSyncReplication, false)()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	defer up()

	s.respondWFT(ctx, 0, first,
		syncActivityCommand("act-fail", tq, "fail", 2000),
		syncActivityCommand("act-async", tq, "async", 2000),
		scheduleActivityCommand("act-plain", tq, 5*time.Minute),
	)

	// ASYNC and plain run unheld: both are dispatched with the passive down.
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		at := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)
		got[at.GetActivityId()] = true
		s.completeActivityTask(ctx, at)
	}
	s.Equal(map[string]bool{"act-async": true, "act-plain": true}, got, "ASYNC and plain activities are dispatched unheld")
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 3*time.Second), "the FAIL activity is never dispatched")

	// History: FAIL activity failed ReplicationUnavailable, never started; the workflow can react.
	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	var failedAct int64
	started := map[int64]bool{}
	sched := map[string]int64{}
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}) {
		switch e.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			sched[e.GetActivityTaskScheduledEventAttributes().GetActivityId()] = e.GetEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			started[e.GetActivityTaskStartedEventAttributes().GetScheduledEventId()] = true
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
			a := e.GetActivityTaskFailedEventAttributes()
			info := a.GetFailure().GetApplicationFailureInfo()
			s.Equal(commonsr.ActivityUnavailableFailureType, info.GetType())
			s.True(info.GetNonRetryable())
			s.Contains(a.GetFailure().GetMessage(), "NOT_ENABLED")
			failedAct = a.GetScheduledEventId()
		}
	}
	s.Require().NotZero(failedAct, "FAIL activity failed with ReplicationUnavailable in history")
	s.Equal(sched["act-fail"], failedAct)
	s.False(started[failedAct], "the rejected activity was never started")
	s.True(started[sched["act-async"]] && started[sched["act-plain"]])
	s.respondWFT(ctx, 0, next, completeWorkflowCommand())
	_, _, status := s.runOnCluster(ctx, 0, ns.ID, wfID, r.runID)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, status, "workflow handled the failure and completed")
}
