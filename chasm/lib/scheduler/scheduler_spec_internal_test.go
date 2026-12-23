package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	legacy "go.temporal.io/server/service/worker/scheduler"
)

func TestCompiledSpecConfigChange(t *testing.T) {
	t.Parallel()
	s := &Scheduler{SchedulerState: &schedulerpb.SchedulerState{
		Schedule: &schedulepb.Schedule{Spec: &schedulepb.ScheduleSpec{CronString: []string{"@hourly"}}},
	}}
	var budget int
	b := legacy.NewSpecBuilder(func() int { return 0 }, func() int { return 0 }).
		WithSearchBudget(func() int { return budget })
	var previous *legacy.CompiledSpec
	for _, setting := range []int{-1, 0, -1} {
		budget = setting
		current, err := s.getCompiledSpec(b)
		require.NoError(t, err)
		require.NotSame(t, previous, current)
		if budget == 0 {
			budget = 1
		}
		cached, err := s.getCompiledSpec(b)
		require.NoError(t, err)
		require.Same(t, current, cached)
		previous = current
	}
	require.Zero(t, s.ConflictToken)
}
