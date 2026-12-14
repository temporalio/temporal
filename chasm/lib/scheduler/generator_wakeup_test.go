package scheduler_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/testing/testlogger"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"pgregory.net/rapid"
)

func TestGeneratorNextWakeupTimeStaysAtPendingJitteredFire(t *testing.T) {
	t.Parallel()
	createdAt := time.Date(2026, 10, 26, 21, 59, 59, 0, time.UTC)
	fire := time.Date(2026, 10, 26, 22, 8, 0, 459000000, time.UTC)
	followingFire := time.Date(2026, 10, 26, 22, 22, 43, 38000000, time.UTC)
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(createdAt)
	logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
	realProcessor := scheduler.NewSpecProcessor(defaultConfig(), metrics.NoopMetricsHandler, logger, newLegacySpecBuilder(0, 0))

	// Record real output; a previously queued timer could hide an incorrect new wakeup time.
	type output struct {
		nextWakeupTime time.Time
		actions        int
	}
	var outputs []output
	processor := scheduler.NewMockSpecProcessor(gomock.NewController(t))
	processor.EXPECT().NextTime(gomock.Any(), gomock.Any()).DoAndReturn(realProcessor.NextTime).AnyTimes()
	processor.EXPECT().ProcessTimeRange(
		gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
	).DoAndReturn(func(
		s *scheduler.Scheduler, start, end time.Time, policy enumspb.ScheduleOverlapPolicy,
		workflowID, backfillID string, manual bool, limit *int,
	) (*scheduler.ProcessedTimeRange, error) {
		result, err := realProcessor.ProcessTimeRange(s, start, end, policy, workflowID, backfillID, manual, limit)
		if err == nil {
			outputs = append(outputs, output{result.NextWakeupTime, len(result.BufferedStarts)})
		}
		return result, err
	}).AnyTimes()
	schedule := defaultSchedule()
	schedule.Spec.Interval[0].Interval = durationpb.New(15 * time.Minute)
	schedule.Spec.Jitter = durationpb.New(10 * time.Minute)
	generatorPath, err := chasm.DefaultPathEncoder.Encode(nil, []string{"Generator"})
	require.NoError(t, err)
	var timerDeadlines []time.Time
	observeTimers := func(config *engineTestConfig) {
		config.engineOpts = append(config.engineOpts, chasmtest.WithInvariantCheck(func(_ *testing.T, node *chasm.Node, _ chasm.RootComponent) {
			timerDeadlines = nil
			generator := node.Snapshot(nil).Nodes[generatorPath]
			for _, task := range generator.GetMetadata().GetComponentAttributes().GetPureTasks() {
				timerDeadlines = append(timerDeadlines, task.GetScheduledTime().AsTime())
			}
		}))
	}
	env := newSchedulerTestEngine(t, schedule, withEngineTimeSource(timeSource), withEngineSpecProcessor(processor), observeTimers)
	requireTimerDeadline := func(expected time.Time) {
		require.NotEmpty(t, timerDeadlines)
		for _, deadline := range timerDeadlines {
			require.Equal(t, expected, deadline, "every persisted generator timer must use the expected wakeup time")
		}
	}

	// Fire times are fixed for namespace "ns-id" and schedule "sched-id", not computed by the code under test.
	expected := []output{
		{fire, 0},          // Creation: the 22:00 nominal slot is still in the future.
		{fire, 0},          // 22:02: inside its jitter delay.
		{fire, 0},          // 22:04: another empty wakeup must return the same deadline.
		{fire, 0},          // 22:06: still waiting for the same slot.
		{followingFire, 1}, // At the fire time, generate it and advance to the next slot.
	}
	require.Equal(t, expected[:1], outputs)
	requireTimerDeadline(fire)
	for i, now := range []time.Time{
		time.Date(2026, 10, 26, 22, 2, 0, 0, time.UTC),
		time.Date(2026, 10, 26, 22, 4, 0, 0, time.UTC),
		time.Date(2026, 10, 26, 22, 6, 0, 0, time.UTC),
	} {
		timeSource.Update(now)
		require.NoError(t, env.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
			s.Generator.Get(ctx).Generate(ctx)
			return nil
		}))
		require.Equal(t, expected[:i+2], outputs, "empty wakeup at %s", now)
		requireTimerDeadline(fire)
	}

	// A second delivery must neither regenerate the action nor recalculate a wakeup.
	timeSource.Update(fire)
	for range 2 {
		_, err := env.engine.FirePureTasks(env.rootRef, fire)
		require.NoError(t, err)
		require.Equal(t, expected, outputs)
		requireTimerDeadline(followingFire)
	}
}

func TestDescribePendingJitteredActionAfterMutation(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 10, 26, 21, 59, 59, 0, time.UTC)
	fire := time.Date(2026, 10, 26, 22, 8, 0, 459000000, time.UTC)
	ts := clock.NewEventTimeSource()
	ts.Update(created)
	schedule := defaultSchedule()
	schedule.Spec.Interval[0].Interval = durationpb.New(15 * time.Minute)
	schedule.Spec.Interval[0].Phase = durationpb.New(12 * time.Minute)
	schedule.Spec.Jitter = durationpb.New(10 * time.Minute)
	env := newSchedulerTestEngine(t, schedule, withEngineTimeSource(ts))

	// Persist the generator as an older server would: only the action watermark exists.
	require.NoError(t, env.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
		s.Generator.Get(ctx).LastProcessedTaskTime = nil
		return nil
	}))

	checkNext := func(expected time.Time) {
		t.Helper()
		require.NoError(t, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
			resp, err := s.Describe(ctx, &schedulerpb.DescribeScheduleRequest{}, newLegacySpecBuilder(0, 0))
			require.NoError(t, err)
			times := resp.FrontendResponse.Info.FutureActionTimes
			require.NotEmpty(t, times)
			require.Equal(t, expected, times[0].AsTime())
			return nil
		}))
	}

	// Move the first nominal time from 22:12 to 22:00. Its new fire time
	// is still in the future, and the old cached forecast cannot satisfy the assertion.
	ts.Update(created.Add(4 * time.Minute))
	require.NoError(t, env.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
		require.Nil(t, s.Generator.Get(ctx).LastProcessedTaskTime)
		require.Equal(t, created, s.Generator.Get(ctx).LastProcessedTime.AsTime())
		updated := common.CloneProto(s.Schedule)
		updated.Spec.Interval[0].Phase = nil
		_, err := s.Update(ctx, &schedulerpb.UpdateScheduleRequest{
			FrontendRequest: &workflowservice.UpdateScheduleRequest{Schedule: updated},
		})
		return err
	}))
	checkNext(fire)

	ts.Update(created.Add(6 * time.Minute))
	require.NoError(t, env.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
		require.Equal(t, created.Add(4*time.Minute), s.Generator.Get(ctx).LastProcessedTaskTime.AsTime())
		_, err := s.Patch(ctx, &schedulerpb.PatchScheduleRequest{
			FrontendRequest: &workflowservice.PatchScheduleRequest{Patch: &schedulepb.SchedulePatch{}},
		})
		return err
	}))
	checkNext(fire)

	ts.Update(fire)
	for range 2 {
		_, err := env.engine.FirePureTasks(env.rootRef, fire)
		require.NoError(t, err)
	}
	require.NoError(t, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		starts := s.Invoker.Get(ctx).BufferedStarts
		require.Len(t, starts, 1)
		require.Equal(t, fire, starts[0].ActualTime.AsTime())
		return nil
	}))
	checkNext(time.Date(2026, 10, 26, 22, 22, 43, 38000000, time.UTC))
}

// Mutations that leave the spec unchanged must preserve the advertised pending
// fire and produce exactly one automatic start at that time.
func TestJitteredFireSurvivesNoOpMutations(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		interval := rapid.IntRange(2, 600).Draw(rt, "intervalSeconds")
		nominal := time.Unix(1_800_000_000+int64(rapid.IntRange(0, 3600).Draw(rt, "offsetSeconds")), 0).UTC()
		ts := clock.NewEventTimeSource()
		ts.Update(nominal.Add(-time.Second))
		sched := defaultSchedule()
		sched.Spec.Interval[0].Interval = durationpb.New(time.Duration(interval) * time.Second)
		sched.Spec.Interval[0].Phase = durationpb.New(time.Duration(nominal.Unix()%int64(interval)) * time.Second)
		sched.Spec.Jitter = durationpb.New(time.Duration(rapid.IntRange(1, 2*interval).Draw(rt, "jitterSeconds")) * time.Second)
		env := newSchedulerTestEngine(t, sched, withEngineTimeSource(ts))

		// Use the pre-mutation forecast as the oracle.
		var fire, following time.Time
		require.NoError(rt, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
			times := s.Generator.Get(ctx).GetFutureActionTimes()
			require.GreaterOrEqual(rt, len(times), 2)
			fire, following = times[0].AsTime(), times[1].AsTime()
			return nil
		}))
		if !fire.After(nominal) {
			rt.Skip("no jitter window for this seed")
		}
		now := nominal
		for range rapid.IntRange(1, 5).Draw(rt, "mutations") {
			now = now.Add(time.Duration(rapid.Int64Range(0, int64(fire.Sub(now))-1).Draw(rt, "delayNanos")))
			ts.Update(now)
			update := rapid.Bool().Draw(rt, "update")
			require.NoError(rt, env.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
				if update {
					_, err := s.Update(ctx, &schedulerpb.UpdateScheduleRequest{
						FrontendRequest: &workflowservice.UpdateScheduleRequest{Schedule: common.CloneProto(s.Schedule)},
					})
					return err
				}
				_, err := s.Patch(ctx, &schedulerpb.PatchScheduleRequest{
					FrontendRequest: &workflowservice.PatchScheduleRequest{Patch: &schedulepb.SchedulePatch{}},
				})
				return err
			}))
			require.NoError(rt, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
				times := s.Generator.Get(ctx).GetFutureActionTimes()
				require.NotEmpty(rt, times)
				require.Equal(rt, fire, times[0].AsTime())
				require.Empty(rt, s.Invoker.Get(ctx).BufferedStarts)
				return nil
			}))
		}
		ts.Update(fire)
		for range 2 {
			_, err := env.engine.FirePureTasks(env.rootRef, fire)
			require.NoError(rt, err)
		}
		require.NoError(rt, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
			starts := s.Invoker.Get(ctx).BufferedStarts
			require.Len(rt, starts, 1)
			require.Equal(rt, nominal, starts[0].GetNominalTime().AsTime())
			require.Equal(rt, fire, starts[0].GetActualTime().AsTime())
			times := s.Generator.Get(ctx).GetFutureActionTimes()
			require.NotEmpty(rt, times)
			require.Equal(rt, following, times[0].AsTime())
			return nil
		}))
	})
}
