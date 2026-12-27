package schedulertest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/common/dynamicconfig"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// EnableGeneratorMutationJitterFix gates only the Update/Patch and pause paths;
// the empty-wakeup fix behind EnableGeneratorJitterFix stays on when it's off.
func TestGeneratorMutationJitterFixKillswitch(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	nominal := start.Add(15 * time.Minute)
	sched := schedulertest.DefaultSchedule()
	sched.Spec.Interval[0].Interval = durationpb.New(15 * time.Minute)
	sched.Spec.Jitter = durationpb.New(10 * time.Minute)
	sched.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL

	compiled, err := legacyscheduler.NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(0)).
		NewCompiledSpec(sched.Spec)
	require.NoError(t, err)
	next, err := compiled.GetNextTime(schedulertest.NamespaceID+"-"+schedulertest.ScheduleID, nominal.Add(-time.Second))
	require.NoError(t, err)
	require.Equal(t, nominal, next.Nominal)
	fire := next.Next
	require.Greater(t, fire.Sub(nominal), 2*time.Second, "mutations need room inside the jitter delay")
	mutateAt := nominal.Add(fire.Sub(nominal) / 2)
	wantID := "scheduled-wf-" + nominal.Format(time.RFC3339)

	for _, tc := range []struct {
		name       string
		mutate     func(*schedulertest.Driver) error
		mutationOn bool
		fires      bool
	}{
		{name: "no mutation, switch off", mutationOn: false, fires: true},
		{name: "update, switch on", mutate: updateUnchanged(sched), mutationOn: true, fires: true},
		{name: "update, switch off", mutate: updateUnchanged(sched), mutationOn: false, fires: false},
		{name: "pause then unpause, switch on", mutate: pauseThenUnpause, mutationOn: true, fires: true},
		{name: "pause then unpause, switch off", mutate: pauseThenUnpause, mutationOn: false, fires: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := schedulertest.NewDriver(t,
				schedulertest.WithStartTime(start),
				schedulertest.WithSchedule(proto.CloneOf(sched)),
				schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) {
					tw.EnableGeneratorMutationJitterFix = tc.mutationOn
				})),
			)
			d.RunUntil(mutateAt)
			if tc.mutate != nil {
				require.NoError(t, tc.mutate(d))
			}
			d.RunUntil(fire.Add(time.Second))

			fired := false
			for _, s := range d.Starts() {
				fired = fired || s.WorkflowID == wantID
			}
			require.Equal(t, tc.fires, fired)
		})
	}
}

func updateUnchanged(sched *schedulepb.Schedule) func(*schedulertest.Driver) error {
	return func(d *schedulertest.Driver) error { return d.Update(proto.CloneOf(sched)) }
}

func pauseThenUnpause(d *schedulertest.Driver) error {
	if err := d.Pause(); err != nil {
		return err
	}
	d.RunUntil(d.Now().Add(time.Second))
	return d.Unpause()
}
