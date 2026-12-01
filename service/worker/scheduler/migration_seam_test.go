package scheduler_test

import (
	"context"
	"slices"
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
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	seamWorkflowIDPrefix = "seam-wf-"
	seamInterval         = time.Minute
	// Bug-class lateness is a whole interval; anything well under that is
	// scheduling noise.
	seamMaxStartDelay = 10 * time.Second
	// The driver's start stub returns this RunId for every V2 start.
	v2RunID = "run-id"
)

var (
	seamCreateTime = time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)
	seamFirstTick  = seamCreateTime.Add(seamInterval)
	seamSecondTick = seamFirstTick.Add(seamInterval)
	// Ticks are checked on [seamFirstTick, seamHorizon).
	seamHorizon = seamSecondTick.Add(3 * seamInterval)
)

// TestMigrationSeamV1ToV2_ActionContinuity joins the two halves of a V1->V2
// migration: the real V1 workflow runs until it migrates, its captured
// CreateFromMigrationStateRequest is fed to the real V2 scheduler, and the
// combined action history must have every tick started exactly once and on
// time.
//
// Migration is enabled through dynamic config between ticks, without a
// signal, as in a production rollout. V1 then notices it at its next timer
// wake, which is a tick, so the due action is buffered but not yet started
// when V1 hands off.
func TestMigrationSeamV1ToV2_ActionContinuity(t *testing.T) {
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
			env, v1Starts := newV1Env(t, seamCreateTime)

			// V1 watches a run only while a start is buffered behind it, so it
			// learns of the completion only through a refresh, as sent by
			// DescribeSchedule.
			if !tc.running {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(scheduler.SignalNameRefresh, nil)
				}, seamSecondTick.Sub(seamCreateTime)-45*time.Second)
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
			env.RegisterDelayedCallback(func() { enabled = true }, seamSecondTick.Sub(seamCreateTime)-30*time.Second)

			env.ExecuteWorkflow(
				scheduler.SchedulerWorkflowWithMigration(
					func() bool { return enabled },
					func() bool { return true },
				),
				&schedulespb.StartScheduleArgs{
					Schedule: seamSchedule(tc.policy),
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

			// Guard against a vacuous pass: the hand-off must carry the due
			// tick as an unstarted start, or this test isn't exercising the seam.
			require.Equal(t, seamSecondTick, migratedAt, "V1 must migrate at a tick")
			require.True(t, hasPendingStart(req, seamSecondTick),
				"hand-off must carry the due tick %s as a pending start", seamSecondTick)
			require.NotContains(t, v1Starts, seamSecondTick, "V1 must not start the due tick itself")
			require.Equal(t, tc.running, hasOpenRun(req), "hand-off open-run state")

			d := schedulertest.NewDriverFromMigration(t, req,
				schedulertest.WithStartTime(migratedAt),
				schedulertest.WithMaxRunDuration(5*time.Second),
			)
			v2Starts, collect := recordV2Starts(t, d)
			for range 500 {
				collect()
				if !d.Now().Before(seamHorizon) || !d.Step() {
					break
				}
			}
			collect()
			require.False(t, d.Now().Before(seamHorizon), "V2 stopped at %s before %s", d.Now(), seamHorizon)

			requireContinuity(t, v1Starts, v2Starts, migratedAt)
		})
	}
}

// TestMigrationSeamV2ToV1_ActionContinuity is the reverse hand-off: the real
// V2 scheduler runs until it migrates to a workflow, the StartScheduleArgs it
// sends to history are fed to the real V1 workflow, and the combined action
// history must have every tick started exactly once and on time.
func TestMigrationSeamV2ToV1_ActionContinuity(t *testing.T) {
	type timing string
	const (
		// After the first tick's run completed, before the next tick.
		idle timing = "idle"
		// The first tick's run is still open.
		running timing = "running"
		// At the second tick, after the generator buffered it but before the
		// invoker started it.
		due timing = "due"
	)
	for _, p := range []struct {
		name   string
		policy enumspb.ScheduleOverlapPolicy
	}{
		{"skip", enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
		{"buffer_one", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE},
		{"buffer_all", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL},
		{"terminate_other", enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER},
		{"cancel_other", enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER},
		{"allow_all", enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
	} {
		policy := p.policy
		for _, when := range []timing{idle, running, due} {
			t.Run(p.name+"/"+string(when), func(t *testing.T) {
				d := schedulertest.NewDriver(t,
					schedulertest.WithSchedule(seamSchedule(policy)),
					schedulertest.WithStartTime(seamCreateTime),
				)
				var args *schedulespb.StartScheduleArgs
				d.History.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, r *historyservice.StartWorkflowExecutionRequest, _ ...grpc.CallOption) (*historyservice.StartWorkflowExecutionResponse, error) {
						args = &schedulespb.StartScheduleArgs{}
						require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(r.GetStartRequest().GetInput(), args))
						return &historyservice.StartWorkflowExecutionResponse{RunId: "v1-scheduler-run"}, nil
					})
				v2Starts, collect := recordV2Starts(t, d)

				for range 50 {
					collect()
					if _, ok := v2Starts[seamFirstTick]; ok || !d.Step() {
						break
					}
				}
				require.Contains(t, v2Starts, seamFirstTick, "V2 never started the first tick")
				if when != running {
					d.CompleteWorkflow()
				}
				if when == due {
					require.True(t, d.StepPure())
					require.Equal(t, seamSecondTick, d.Now(), "next pure task should be the second tick")
					require.True(t, v2HasPendingStart(d, seamSecondTick),
						"the second tick must be buffered but unstarted at migration")
				}

				require.NoError(t, d.MigrateToWorkflow())
				for range 50 {
					collect()
					if args != nil || !d.Step() {
						break
					}
				}
				collect()
				require.NotNil(t, args, "V2 never started the V1 workflow")
				migratedAt := d.Now()
				d.ReadScheduler(func(s *chasmscheduler.Scheduler, _ chasm.Context) {
					require.True(t, s.Closed, "V2 must close after handing off")
				})
				if when == due {
					require.True(t, slices.ContainsFunc(args.GetState().GetBufferedStarts(), func(b *schedulespb.BufferedStart) bool {
						return b.GetNominalTime().AsTime().Equal(seamSecondTick)
					}), "hand-off must carry the due tick %s as a pending start", seamSecondTick)
				}
				if when == running && policy != enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL {
					require.NotEmpty(t, args.GetInfo().GetRunningWorkflows(), "hand-off must carry the open run")
				}

				env, v1Starts := newV1Env(t, migratedAt)
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(scheduler.SignalNameForceCAN, nil)
				}, seamHorizon.Sub(migratedAt))
				env.ExecuteWorkflow(
					scheduler.SchedulerWorkflowWithMigration(
						func() bool { return false },
						func() bool { return false },
					),
					args,
				)
				require.True(t, env.IsWorkflowCompleted())
				require.True(t, workflow.IsContinueAsNewError(env.GetWorkflowError()),
					"V1 should run until the forced continue-as-new, got %v", env.GetWorkflowError())

				requireContinuity(t, v2Starts, v1Starts, migratedAt)
			})
		}
	}
}

func seamSchedule(policy enumspb.ScheduleOverlapPolicy) *schedulepb.Schedule {
	return &schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(seamInterval)}},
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

// newV1Env returns a V1 workflow test env whose action activities succeed,
// and the ticks V1 started keyed by nominal time.
func newV1Env(t *testing.T, start time.Time) (*testsuite.TestWorkflowEnvironment, map[time.Time]time.Time) {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.SetStartTime(start)

	starts := make(map[time.Time]time.Time)
	env.OnActivity(new(scheduler.V1Activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			nominal := nominalFromWorkflowID(t, req.GetRequest().GetWorkflowId())
			require.NotContains(t, starts, nominal, "V1 started tick %s twice", nominal)
			starts[nominal] = env.Now().UTC()
			return &schedulespb.StartWorkflowResponse{
				RunId:         uuid.NewString(),
				RealStartTime: timestamppb.New(env.Now()),
			}, nil
		})
	env.OnActivity(new(scheduler.V1Activities).WatchWorkflow, mock.Anything, mock.Anything).Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)
	env.OnActivity(new(scheduler.V1Activities).TerminateWorkflow, mock.Anything, mock.Anything).Return(nil).Maybe()
	env.OnActivity(new(scheduler.V1Activities).CancelWorkflow, mock.Anything, mock.Anything).Return(nil).Maybe()
	return env, starts
}

// recordV2Starts returns the ticks the driver's V2 scheduler started, keyed by
// nominal time, and a collect func to call after every step (RecentActions is
// capped).
func recordV2Starts(t *testing.T, d *schedulertest.Driver) (map[time.Time]time.Time, func()) {
	t.Helper()
	starts := make(map[time.Time]time.Time)
	record := func(workflowID, runID string, startTime *timestamppb.Timestamp) {
		// Imported V1 runs keep their own RunId.
		if runID != v2RunID {
			return
		}
		nominal := nominalFromWorkflowID(t, workflowID)
		if prev, ok := starts[nominal]; !ok || startTime.AsTime().Before(prev) {
			starts[nominal] = startTime.AsTime().UTC()
		}
	}
	collect := func() {
		d.ReadScheduler(func(s *chasmscheduler.Scheduler, ctx chasm.Context) {
			for _, a := range s.Info.GetRecentActions() {
				record(a.GetStartWorkflowResult().GetWorkflowId(), a.GetStartWorkflowResult().GetRunId(), a.GetActualTime())
			}
			if s.Closed {
				return
			}
			for _, b := range s.Invoker.Get(ctx).GetBufferedStarts() {
				if b.GetRunId() != "" {
					record(b.GetWorkflowId(), b.GetRunId(), b.GetStartTime())
				}
			}
		})
	}
	return starts, collect
}

// requireContinuity requires every tick on [seamFirstTick, seamHorizon) to be
// started exactly once, by either side, within seamMaxStartDelay.
func requireContinuity(t *testing.T, before, after map[time.Time]time.Time, migratedAt time.Time) {
	t.Helper()
	for nominal := range after {
		require.NotContains(t, before, nominal, "tick %s started on both sides of the migration", nominal)
	}
	for tick := seamFirstTick; tick.Before(seamHorizon); tick = tick.Add(seamInterval) {
		actual, ok := before[tick]
		if !ok {
			actual, ok = after[tick]
		}
		require.True(t, ok, "tick %s was never started (migrated at %s)", tick, migratedAt)
		require.Less(t, actual.Sub(tick), seamMaxStartDelay,
			"tick %s started at %s (migrated at %s)", tick, actual, migratedAt)
	}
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

func v2HasPendingStart(d *schedulertest.Driver, nominal time.Time) bool {
	found := false
	d.ReadScheduler(func(s *chasmscheduler.Scheduler, ctx chasm.Context) {
		for _, b := range s.Invoker.Get(ctx).GetBufferedStarts() {
			if b.GetNominalTime().AsTime().Equal(nominal) && b.GetRunId() == "" {
				found = true
			}
		}
	})
	return found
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
