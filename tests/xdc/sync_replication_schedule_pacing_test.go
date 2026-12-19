package xdc

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testhooks"
	"google.golang.org/protobuf/types/known/durationpb"
)

// INV-CHAOS3 (CHAOS-3): a schedule whose action is a FAIL sync start, while the passive cannot
// confirm (passive down, stream blocked). Every attempt is Unconfirmed: the run is committed on the
// active, its outcome unknown. The scheduler must
//   - retry it (SURF-C-4), backed off: a bounded number of attempts per minute, not a hot loop;
//   - reuse the action's request id, so once the passive is back a retry dedupes onto the run
//     committed by the first attempt and the action is recorded with that run (no second run).
func (s *SyncReplicationTestSuite) TestSchedule_UnconfirmedStartBackedOffThenConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	sid := "chaos3-sched-" + uuid.NewString()
	wid := "chaos3-sched-wf-" + uuid.NewString()

	// Hold every replication task of the scheduled runs (their ids are wid + "-" + nominal time)
	// on B until released.
	var (
		mu        sync.Mutex
		runWFID   string
		release   = make(chan struct{})
		releaseFn = sync.OnceFunc(func() { close(release) })
	)
	s.T().Cleanup(releaseFn)
	s.clusters[1].InjectHook(s.T(), testhooks.NewHook(testhooks.HistoryReplicationTaskInterceptor,
		func(task *replicationspb.ReplicationTask, execute func() error) error {
			id := workflowIDFromReplicationTask(task)
			if !strings.HasPrefix(id, wid+"-") {
				return execute()
			}
			mu.Lock()
			runWFID = id
			mu.Unlock()
			<-release
			return execute()
		}), testhooks.GlobalScope)
	up := s.passiveDown(1, ns.ID, false)
	s.T().Cleanup(up)

	captureHandler, ok := s.clusters[0].Host().GetMetricsHandler().(*metricstest.CaptureHandler)
	s.Require().True(ok, "cluster metrics handler does not support capture")
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)
	attempts := func() int {
		n := 0
		for _, rec := range capture.Snapshot()[metrics.ScheduleActionErrors.Name()] {
			if rec.Tags["namespace"] == ns.Name {
				n++
			}
		}
		return n
	}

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
				Header:       syncHeader("fail", 2000),
			}}},
		},
		InitialPatch: &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{}},
		Identity:     "chaos3",
		RequestId:    uuid.NewString(),
	})
	s.Require().NoError(err)

	// One minute with the passive lost. The invoker's own backoff (1s initial, x2, 20% jitter) plus
	// the 2s barrier per attempt allows about 6 attempts; the chaos run saw ~7 per second.
	window := time.Minute
	time.Sleep(window)
	n := attempts()
	s.T().Logf("INV-CHAOS3: %d start attempts in %s with the passive lost", n, window)
	s.GreaterOrEqual(n, 3, "Unconfirmed is retried (SURF-C-4), not dropped after one attempt")
	s.LessOrEqual(n, 10, "retries are backed off: a bounded number of attempts per minute")

	mu.Lock()
	scheduledWFID := runWFID
	mu.Unlock()
	s.Require().NotEmpty(scheduledWFID, "the first attempt committed a run on A")
	committedRun := s.currentRun(ctx, 0, ns.Name, scheduledWFID)
	s.Require().NotEmpty(committedRun)
	desc, err := s.clusters[0].FrontendClient().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: ns.Name, ScheduleId: sid})
	s.Require().NoError(err)
	s.Empty(desc.GetInfo().GetRecentActions(), "nothing is recorded while unconfirmed")

	// The passive returns: the next retry confirms, deduped onto the committed run.
	up()
	releaseFn()
	await.Require(ctx, s.T(), func(t *await.T) {
		desc, err := s.clusters[0].FrontendClient().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: ns.Name, ScheduleId: sid})
		require.NoError(t, err)
		acts := desc.GetInfo().GetRecentActions()
		require.Len(t, acts, 1)
		require.Equal(t, scheduledWFID, acts[0].GetStartWorkflowResult().GetWorkflowId())
		require.Equal(t, committedRun, acts[0].GetStartWorkflowResult().GetRunId(), "the retry dedupes onto the first attempt's run")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	s.Equal(committedRun, s.currentRun(ctx, 0, ns.Name, scheduledWFID), "no second run was started")
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, committedRun, s.currentRun(ctx, 1, ns.Name, scheduledWFID), "and it is on the passive")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}
