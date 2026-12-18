package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/types/known/durationpb"
)

// SURF-C-4: a schedule whose StartWorkflow action carries the replication header starts every run as
// a sync start (the scheduler passes the action header and a stable request id to its starts). The
// scheduled run is replicated (start barrier, sync_replicated) and is on the passive.
func (s *SyncReplicationTestSuite) TestSchedule_ScheduledRunIsSyncStart() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	sid := "surfc-sched-" + uuid.NewString()
	wid := "surfc-sched-wf-" + uuid.NewString()
	_, err := s.clusters[0].FrontendClient().CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
		Namespace:  ns.Name,
		ScheduleId: sid,
		Schedule: &schedulepb.Schedule{
			Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId:   wid,
				WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
				TaskQueue:    tq,
				Header:       syncHeader("fail", 5000),
			}}},
		},
		InitialPatch: &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{}},
		Identity:     "surfc",
		RequestId:    uuid.NewString(),
	})
	s.Require().NoError(err)

	var started *commonpb.WorkflowExecution
	await.Require(ctx, s.T(), func(t *await.T) {
		desc, err := s.clusters[0].FrontendClient().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: ns.Name, ScheduleId: sid})
		require.NoError(t, err)
		acts := desc.GetInfo().GetRecentActions()
		require.NotEmpty(t, acts)
		started = &commonpb.WorkflowExecution{WorkflowId: acts[0].GetStartWorkflowResult().GetWorkflowId(), RunId: acts[0].GetStartWorkflowResult().GetRunId()}
		require.NotEmpty(t, started.GetRunId())
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(500*time.Millisecond)))

	ms := s.dbMutableState(ctx, 0, ns.Name, started.GetWorkflowId(), started.GetRunId())
	s.True(ms.GetExecutionInfo().GetSyncReplicated(), "the scheduled run is a replicated (sync-started) run")
	s.Contains(ms.GetExecutionInfo().GetReplicationBarriers(), commonsr.KeyStart)
	s.Equal(started.GetRunId(), s.currentRun(ctx, 1, ns.Name, started.GetWorkflowId()), "and it is on the passive")
}
