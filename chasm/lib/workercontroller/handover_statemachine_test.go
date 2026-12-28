package workercontroller

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The freeze deletes every group task, so an abort re-issues each group's pending work, however recent.
func TestWorkflowMigrationAbortRedrivesGroups(t *testing.T) {
	recent := time.Minute
	ago := func(d time.Duration) *timestamppb.Timestamp { return timestamppb.New(testNow.Add(-d)) }
	for _, tc := range []struct {
		name  string
		setup func(*ScalingGroup)
		want  []string
	}{
		{"backing off", func(g *ScalingGroup) {
			g.Status, g.Attempt, g.NextAttemptTime = workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, 1, timestamppb.New(testNow.Add(recent))
		}, []string{"backoff"}},
		{"backoff due", func(g *ScalingGroup) {
			g.Status, g.Attempt, g.NextAttemptTime = workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, 1, ago(recent)
		}, []string{"resize"}},
		{"scaling", func(g *ScalingGroup) {
			g.Status, g.Attempt, g.ResizeScheduledTime = workercontrollerpb.SCALING_GROUP_STATUS_SCALING, 1, ago(recent)
		}, []string{"resize"}},
		{"invoking", func(g *ScalingGroup) {
			g.InflightInvokeId, g.InflightInvokeAttempt, g.InvokeScheduledTime = 7, 1, ago(recent)
		}, []string{"invoke"}},
		{"idle", func(*ScalingGroup) {}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, g, ctx := newDecisionTest(t, fakeAlgo{})
			tc.setup(g)
			w.Status = workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW
			require.NoError(t, TransitionWorkflowMigrationAborted.Apply(w, ctx, EventWorkflowMigrationAborted{ValidationInterval: time.Hour}))
			var got []string
			for _, task := range ctx.Tasks {
				switch task.Payload.(type) {
				case *workercontrollerpb.ResizeTask:
					got = append(got, "resize")
				case *workercontrollerpb.InvokeTask:
					got = append(got, "invoke")
				case *workercontrollerpb.ScalingGroupBackoffTask:
					got = append(got, "backoff")
				default:
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// Replayed task-adds have no receipt time to time from.
func TestReplayedTaskAddsHaveNoOrigin(t *testing.T) {
	w, group, ctx := newDecisionTest(t, fakeAlgo{actions: []scalingalgorithm.ScalingAction{
		{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(3))},
		{Action: scalingalgorithm.ActionTypeInvokeWorker},
	}})
	require.NoError(t, w.applyQueuedTaskAdds(ctx, 0, []*workercontrollerpb.TaskAddEvent{{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}}, ""))
	require.NotZero(t, group.InflightInvokeId)
	require.Nil(t, group.ResizeOrigin)
	require.Nil(t, group.InvokeOrigin)
}

// A migrated instance arms no cadence until activated; then a past-due poll fires now.
func TestMigratedConstructorArmsTimersOnActivation(t *testing.T) {
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return testNow }}}
	m := NewWorkerControllerInstanceFromMigration(ctx, &workercontrollerpb.WorkerControllerInstanceState{NextPollTime: timestamppb.New(testNow.Add(-time.Hour))}, nil, "run-1", testNow.Add(time.Minute))
	require.Equal(t, workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION, m.Status)
	var timers []string
	for _, task := range ctx.Tasks {
		switch task.Payload.(type) {
		case *workercontrollerpb.ActivationDeadlineTask, *workercontrollerpb.MetricsPollTimerTask, *workercontrollerpb.ValidateSpecTask:
			timers = append(timers, fmt.Sprintf("%T", task.Payload))
		default:
		}
	}
	require.Equal(t, []string{"*workercontrollerpb.ActivationDeadlineTask"}, timers)
	require.NoError(t, TransitionMigrationActivated.Apply(m, ctx, EventMigrationActivated{ValidationInterval: testValidationInterval}))
	require.Equal(t, testNow, m.NextPollTime.AsTime())
	require.Equal(t, testNow.Add(testValidationInterval), m.NextValidationTime.AsTime())
	require.Nil(t, m.ActivationDeadline)
}

func TestMigrationActivatedStampsLastUpdateTime(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return now }}}
	w := rootAt(workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION)
	w.ConflictToken = []byte("from-workflow")

	require.NoError(t, TransitionMigrationActivated.Apply(w, ctx, EventMigrationActivated{ValidationInterval: testValidationInterval}))
	require.Equal(t, now, w.LastUpdateTime.AsTime())
	require.Equal(t, []byte("from-workflow"), w.ConflictToken, "in-flight updates keep matching")
}

func TestHandoverRootTransitions(t *testing.T) {
	run := func(apply func(*WorkerControllerInstance, chasm.MutableContext) error) func(chasm.MutableContext, workercontrollerpb.WciStatus) (workercontrollerpb.WciStatus, error) {
		return func(ctx chasm.MutableContext, from workercontrollerpb.WciStatus) (workercontrollerpb.WciStatus, error) {
			w := rootAt(from)
			err := apply(w, ctx)
			return w.Status, err
		}
	}
	checkTransitions(t, allWciStatuses, []transitionCase[workercontrollerpb.WciStatus]{
		{
			name: "migrate_to_workflow", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_RUNNING}, dest: workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW,
			wantTasks: []string{"*workercontrollerpb.MigrateToWorkflowTask"},
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionMigrateToWorkflow.Apply(w, ctx, EventMigrateToWorkflow{Token: "chasm:1"})
			}),
		},
		{
			name: "workflow_activated", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW}, dest: workercontrollerpb.WCI_STATUS_MIGRATED,
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionWorkflowActivated.Apply(w, ctx, EventWorkflowActivated{})
			}),
		},
		{
			name: "workflow_migration_aborted", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW}, dest: workercontrollerpb.WCI_STATUS_RUNNING,
			wantTasks: []string{"*workercontrollerpb.MetricsPollTimerTask", "*workercontrollerpb.ValidateSpecTask"},
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionWorkflowMigrationAborted.Apply(w, ctx, EventWorkflowMigrationAborted{ValidationInterval: testValidationInterval})
			}),
		},
		{
			name: "migration_activated", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION}, dest: workercontrollerpb.WCI_STATUS_RUNNING,
			wantTasks: []string{"*workercontrollerpb.MetricsPollTimerTask", "*workercontrollerpb.ValidateSpecTask"},
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionMigrationActivated.Apply(w, ctx, EventMigrationActivated{ValidationInterval: testValidationInterval})
			}),
		},
		{
			name: "pending_migration_aborted", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION}, dest: workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED,
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionPendingMigrationAborted.Apply(w, ctx, EventPendingMigrationAborted{})
			}),
		},
	})
}
