package controllerclient

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm/lib/workercontroller"
)

func TestCreateFromWorkflowState(t *testing.T) {
	svc := &fakeService{}
	expire := time.Unix(1_000, 0).UTC()
	err := New(Params{Service: svc}).CreateFromWorkflowState(t.Context(), &iface.WorkerControllerInstanceWorkflowArgs{
		NamespaceId: "ns-id", DeploymentName: "dep", BuildId: "build",
		State: &iface.WorkerControllerInstanceLocalState{PendingTaskAddSignals: []*iface.SignalTaskAddRequest{{}}},
	}, "run-1", expire)
	require.NoError(t, err)
	require.Equal(t, wciclient.GenerateWorkerControllerInstanceWorkflowID(testVersion), svc.migration.GetInstanceId())
	require.Equal(t, "run-1", svc.migration.GetMigrationToken())
	require.Equal(t, expire, svc.migration.GetExpireTime().AsTime())

	svc.err = overTheWire(workercontroller.ErrProviderNotSupportedOnCHASM)
	err = New(Params{Service: svc}).CreateFromWorkflowState(t.Context(), &iface.WorkerControllerInstanceWorkflowArgs{DeploymentName: "dep", BuildId: "build"}, "run-1", expire)
	require.ErrorIs(t, err, wciclient.ErrProviderNotSupportedOnCHASM, "the workflow stays a workflow")
}

func TestRegionScopedSpecsReachCHASMOnHandover(t *testing.T) {
	svc := &fakeService{}
	regional := iface.ScalingGroupSpec{RegionIds: []string{"us-east-1"}, Compute: iface.ComputeProviderSpec{ProviderType: "test-invoke"}}
	require.NoError(t, New(Params{Service: svc}).CreateFromWorkflowState(t.Context(), &iface.WorkerControllerInstanceWorkflowArgs{
		NamespaceId: "ns-id", DeploymentName: "dep", BuildId: "build",
		State: &iface.WorkerControllerInstanceLocalState{Spec: &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{"g": regional}}},
	}, "run-1", time.Unix(1_000, 0)))
	require.Equal(t, []string{"us-east-1"}, svc.migration.GetState().GetScalingGroupSpecs()["g"].GetRegionIds())
}

func TestActivateAndAbortMigration(t *testing.T) {
	args := &iface.WorkerControllerInstanceWorkflowArgs{NamespaceId: "ns-id", DeploymentName: "dep", BuildId: "build"}
	svc := &fakeService{}
	c := New(Params{Service: svc})

	require.NoError(t, c.ActivateMigration(t.Context(), args, "run-1", []*iface.SignalTaskAddRequest{{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil}))
	require.Equal(t, "run-1", svc.activate.GetMigrationToken())
	require.Equal(t, wciclient.GenerateWorkerControllerInstanceWorkflowID(testVersion), svc.activate.GetInstanceId())
	require.Len(t, svc.activate.GetPendingTaskAdds(), 1, "nil task-adds are dropped")
	require.EqualValues(t, 1, svc.activate.GetFirstTaskAddSeq(), "numbered by position in the run's queue")
	require.Empty(t, svc.activate.GetAlgorithmStatuses())

	withStatus := *args
	withStatus.State = &iface.WorkerControllerInstanceLocalState{ScalingStatus: map[string]iface.ScalingAlgorithmStatus{"g": {"v": 1}}}
	require.NoError(t, c.ActivateMigration(t.Context(), &withStatus, "run-1", nil))
	require.Contains(t, svc.activate.GetAlgorithmStatuses(), "g", "statuses as of the run's freeze")

	require.NoError(t, c.AbortMigration(t.Context(), args, "run-1"))
	require.Equal(t, "run-1", svc.abort.GetMigrationToken())

	// Definitive: the target is gone, so the workflow keeps the WCI.
	for _, gone := range []error{workercontroller.ErrMigrationNotPending, serviceerror.NewNotFound("missing")} {
		svc.err = overTheWire(gone)
		require.ErrorIs(t, c.ActivateMigration(t.Context(), args, "run-1", nil), wciclient.ErrMigrationAborted)
	}
	// Ambiguous: anything else.
	svc.err = overTheWire(serviceerror.NewUnavailable("shard moved"))
	err := c.ActivateMigration(t.Context(), args, "run-1", nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, wciclient.ErrMigrationAborted)
}

func TestRecordTaskAdds(t *testing.T) {
	args := &iface.WorkerControllerInstanceWorkflowArgs{NamespaceId: "ns-id", DeploymentName: "dep", BuildId: "build"}
	adds := []*iface.SignalTaskAddRequest{{TaskQueueName: "q", NoSyncMatchSignalsSinceLast: 3}}
	tests := []struct {
		name    string
		err     error
		wantErr bool
	}{
		{name: "delivered"},
		{name: "gone", err: serviceerror.NewNotFound("not found")},
		{name: "closed", err: workercontroller.ErrClosed},
		{name: "unavailable", err: serviceerror.NewUnavailable("shard moved"), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeService{err: tc.err}
			err := New(Params{Service: svc}).RecordTaskAdds(t.Context(), args, adds)
			require.Equal(t, tc.wantErr, err != nil, "nowhere to deliver is success; anything else retries: %v", err)
			require.Equal(t, "q", svc.taskAdd.GetEvent().GetTaskQueueName())
			require.EqualValues(t, 3, svc.taskAdd.GetEvent().GetNoSyncMatchSignalsSinceLast())
		})
	}
}
