package scheduler_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/testsuite"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const seamWorkflowIDPrefix = "seam-wf-"

// TestMigrationSeam_ActionContinuity joins the two halves of a V1->V2
// migration: the real V1 workflow runs until it migrates, its captured
// CreateFromMigrationStateRequest is fed to the real V2 scheduler, and the
// combined action history must have every tick started exactly once and on
// time.
//
// Migration is enabled through dynamic config between ticks, without a
// signal, as in a production rollout. V1 then notices it at its next timer
// wake, which is a tick, so the due action is buffered but not yet started
// when V1 hands off.
func TestMigrationSeam_ActionContinuity(t *testing.T) {
	const (
		interval = time.Minute
		// Bug-class lateness is a whole interval; anything well under that is
		// scheduling noise.
		maxStartDelay = 10 * time.Second
		v2Ticks       = 3
	)
	createTime := time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)
	firstTick := createTime.Add(interval)
	migrationTick := firstTick.Add(interval)

	for _, tc := range []struct {
		name   string
		policy enumspb.ScheduleOverlapPolicy
		// Whether V1 still lists the previous run as running at migration, which
		// sends V2 through SchedulerCallbacksTask instead of kicking directly.
		running bool
	}{
		{"skip/idle", enumspb.SCHEDULE_OVERLAP_POLICY_SKIP, false},
		{"buffer_one/idle", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, false},
		{"buffer_all/idle", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL, false},
		{"terminate_other/idle", enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER, false},
		{"cancel_other/idle", enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER, false},
		{"allow_all/idle", enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL, false},
		{"skip/running", enumspb.SCHEDULE_OVERLAP_POLICY_SKIP, true},
		{"buffer_one/running", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, true},
		{"buffer_all/running", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL, true},
		{"terminate_other/running", enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER, true},
		{"cancel_other/running", enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sched := seamSchedule(interval, tc.policy)

			req, migratedAt, v1Starts := runV1UntilMigration(t, sched, createTime, migrationTick, tc.running)

			// Guard against a vacuous pass: the hand-off must carry the due
			// tick as an unstarted start, or this test isn't exercising the seam.
			require.Equal(t, migrationTick, migratedAt, "V1 must migrate at a tick")
			require.True(t, hasPendingStart(req, migrationTick),
				"hand-off must carry the due tick %s as a pending start", migrationTick)
			require.NotContains(t, v1Starts, migrationTick, "V1 must not start the due tick itself")
			require.Equal(t, tc.running, hasOpenRun(req), "hand-off open-run state")

			horizon := migrationTick.Add(v2Ticks * interval)
			v2Starts := runV2Until(t, req, migratedAt, horizon)

			for nominal := range v2Starts {
				require.NotContains(t, v1Starts, nominal, "tick %s started by both V1 and V2", nominal)
			}
			for tick := firstTick; tick.Before(horizon); tick = tick.Add(interval) {
				actual, ok := v1Starts[tick]
				if !ok {
					actual, ok = v2Starts[tick]
				}
				require.True(t, ok, "tick %s was never started (migrated at %s)", tick, migratedAt)
				require.Less(t, actual.Sub(tick), maxStartDelay,
					"tick %s started at %s (migrated at %s)", tick, actual, migratedAt)
			}
		})
	}
}

func seamSchedule(interval time.Duration, policy enumspb.ScheduleOverlapPolicy) *schedulepb.Schedule {
	return &schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(interval)}},
		},
		Action: &schedulepb.ScheduleAction{
			Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId:   strings.TrimSuffix(seamWorkflowIDPrefix, "-"),
					WorkflowType: &commonpb.WorkflowType{Name: "seam-wf-type"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: "seam-tq"},
				},
			},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: policy,
			CatchupWindow: durationpb.New(5 * time.Minute),
		},
	}
}

// runV1UntilMigration runs the V1 workflow from createTime, enables migration
// half an interval before migrationTick, and returns the captured hand-off
// request, the time V1 sent it, and the ticks V1 started keyed by nominal time.
func runV1UntilMigration(
	t *testing.T,
	sched *schedulepb.Schedule,
	createTime, migrationTick time.Time,
	running bool,
) (*schedulerpb.CreateFromMigrationStateRequest, time.Time, map[time.Time]time.Time) {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.SetStartTime(createTime)

	starts := make(map[time.Time]time.Time)
	env.OnActivity(new(scheduler.V1Activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			starts[nominalFromWorkflowID(t, req.GetRequest().GetWorkflowId())] = env.Now().UTC()
			return &schedulespb.StartWorkflowResponse{
				RunId:         uuid.NewString(),
				RealStartTime: timestamppb.New(env.Now()),
			}, nil
		})

	// V1 watches a run only while a start is buffered behind it, so it learns
	// of the completion only through a refresh, as sent by DescribeSchedule.
	env.OnActivity(new(scheduler.V1Activities).WatchWorkflow, mock.Anything, mock.Anything).Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)
	if !running {
		env.RegisterDelayedCallback(func() {
			env.SignalWorkflow(scheduler.SignalNameRefresh, nil)
		}, migrationTick.Sub(createTime)-45*time.Second)
	}

	var req *schedulerpb.CreateFromMigrationStateRequest
	var migratedAt time.Time
	env.OnActivity(new(scheduler.V1Activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Once().Return(
		func(_ context.Context, r *schedulerpb.CreateFromMigrationStateRequest) error {
			req = r
			migratedAt = env.Now().UTC()
			return nil
		})

	// Flip the flag without a signal: V1 must pick it up on its own timer wake.
	enabled := false
	env.RegisterDelayedCallback(func() { enabled = true }, migrationTick.Sub(createTime)-30*time.Second)

	env.ExecuteWorkflow(
		scheduler.SchedulerWorkflowWithMigration(
			func() bool { return enabled },
			func() bool { return true },
		),
		&schedulespb.StartScheduleArgs{
			Schedule: sched,
			State: &schedulespb.InternalState{
				Namespace:     schedulertest.Namespace,
				NamespaceId:   schedulertest.NamespaceID,
				ScheduleId:    schedulertest.ScheduleID,
				ConflictToken: scheduler.InitialConflictToken,
			},
		},
	)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.NotNil(t, req, "V1 never migrated")
	return req, migratedAt, starts
}

// runV2Until creates the V2 scheduler from the hand-off and steps it to the
// horizon, returning the ticks V2 itself started keyed by nominal time.
func runV2Until(
	t *testing.T,
	req *schedulerpb.CreateFromMigrationStateRequest,
	migratedAt, horizon time.Time,
) map[time.Time]time.Time {
	t.Helper()
	d := schedulertest.NewDriverFromMigration(t, req,
		schedulertest.WithStartTime(migratedAt),
		schedulertest.WithMaxRunDuration(5*time.Second),
	)

	starts := make(map[time.Time]time.Time)
	record := func(workflowID, runID string, startTime *timestamppb.Timestamp) {
		// The driver's start stub returns this RunId; imported V1 runs keep theirs.
		if runID != "run-id" {
			return
		}
		nominal := nominalFromWorkflowID(t, workflowID)
		if prev, ok := starts[nominal]; !ok || startTime.AsTime().Before(prev) {
			starts[nominal] = startTime.AsTime()
		}
	}
	collect := func() {
		d.ReadScheduler(func(s *chasmscheduler.Scheduler, ctx chasm.Context) {
			for _, a := range s.Info.GetRecentActions() {
				record(a.GetStartWorkflowResult().GetWorkflowId(), a.GetStartWorkflowResult().GetRunId(), a.GetActualTime())
			}
			for _, b := range s.Invoker.Get(ctx).GetBufferedStarts() {
				if b.GetRunId() != "" {
					record(b.GetWorkflowId(), b.GetRunId(), b.GetStartTime())
				}
			}
		})
	}

	// RecentActions is capped, so collect after every step.
	for range 500 {
		collect()
		if !d.Now().Before(horizon) || !d.Step() {
			break
		}
	}
	collect()
	require.False(t, d.Now().Before(horizon), "V2 stopped at %s before reaching %s", d.Now(), horizon)
	return starts
}

func hasPendingStart(req *schedulerpb.CreateFromMigrationStateRequest, nominal time.Time) bool {
	for _, b := range req.GetState().GetInvokerState().GetBufferedStarts() {
		if b.GetNominalTime().AsTime().Equal(nominal) && b.GetRunId() == "" {
			return true
		}
	}
	return false
}

func hasOpenRun(req *schedulerpb.CreateFromMigrationStateRequest) bool {
	for _, b := range req.GetState().GetInvokerState().GetBufferedStarts() {
		if b.GetRunId() != "" && b.GetCompleted() == nil {
			return true
		}
	}
	return false
}

// Both V1 and V2 name scheduled runs "<base>-<nominal RFC3339>".
func nominalFromWorkflowID(t *testing.T, id string) time.Time {
	t.Helper()
	ts, ok := strings.CutPrefix(id, seamWorkflowIDPrefix)
	require.True(t, ok, "unexpected workflow ID %q", id)
	nominal, err := time.Parse(time.RFC3339, ts)
	require.NoError(t, err)
	return nominal.UTC()
}
