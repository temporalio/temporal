package scheduler_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestMigrationFromV1_DueActionStartsImmediately covers the V1 hand-off where
// migration runs in the same loop iteration that buffered a due action, before
// V1 started it. The action reaches V2 as a pending BufferedStart while the
// high water mark already covers its time, so the Generator has nothing new to
// enqueue. V2 must still start it right away rather than waiting for the next
// tick, where it would be started an interval late (SKIP) or replaced by the
// next action and silently dropped (TERMINATE_OTHER).
func TestMigrationFromV1_DueActionStartsImmediately(t *testing.T) {
	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			due := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

			sched := schedulertest.DefaultSchedule()
			sched.Policies.OverlapPolicy = policy

			// V1 state as of executeMigration: the due action is buffered, the
			// high water mark is at it, and nothing is running.
			req := migration.LegacyToCreateFromMigrationStateRequest(
				sched,
				&schedulepb.ScheduleInfo{CreateTime: timestamppb.New(due.Add(-time.Hour))},
				&schedulespb.InternalState{
					Namespace:         schedulertest.Namespace,
					NamespaceId:       schedulertest.NamespaceID,
					ScheduleId:        schedulertest.ScheduleID,
					ConflictToken:     1,
					LastProcessedTime: timestamppb.New(due),
					BufferedStarts: []*schedulespb.BufferedStart{{
						NominalTime: timestamppb.New(due),
						ActualTime:  timestamppb.New(due),
					}},
				},
				nil,
				nil,
				due,
			)

			d := schedulertest.NewDriverFromMigration(t, req, schedulertest.WithStartTime(due))

			// Step until the due action shows up as started, noting the clock at
			// that step. Non-ALLOW_ALL starts keep their RunId on the BufferedStart;
			// ALLOW_ALL starts are recorded only in RecentActions.
			var startTime *time.Time
			for range 20 {
				started := false
				d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
					for _, start := range s.Invoker.Get(ctx).GetBufferedStarts() {
						if start.GetNominalTime().AsTime().Equal(due) && start.GetRunId() != "" {
							started = true
						}
					}
					for _, action := range s.Info.GetRecentActions() {
						if action.GetScheduleTime().AsTime().Equal(due) {
							started = true
						}
					}
				})
				if started {
					now := d.Now()
					startTime = &now
					break
				}
				if !d.Step() {
					break
				}
			}

			require.NotNil(t, startTime, "migrated due action was never started")
			require.True(t, startTime.Before(due.Add(schedulertest.DefaultInterval)),
				"migrated due action started at %s, want before the next tick at %s",
				startTime, due.Add(schedulertest.DefaultInterval))
		})
	}
}
