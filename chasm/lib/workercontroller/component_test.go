package workercontroller

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
)

func TestSearchAttributes(t *testing.T) {
	values := func(w *WorkerControllerInstance) map[string]string {
		out := map[string]string{}
		for _, kv := range w.SearchAttributes(nil) {
			out[kv.Alias] = fmt.Sprint(kv.Value)
		}
		return out
	}
	newInstance := func(status workercontrollerpb.WciStatus) *WorkerControllerInstance {
		return &WorkerControllerInstance{WorkerControllerInstanceState: &workercontrollerpb.WorkerControllerInstanceState{
			DeploymentName: "dep", BuildId: "b1", Status: status,
		}}
	}

	for status, want := range map[workercontrollerpb.WciStatus]string{
		workercontrollerpb.WCI_STATUS_RUNNING:               "Running",
		workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION:    "PendingActivation",
		workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW: "MigratingToWorkflow",
		workercontrollerpb.WCI_STATUS_MIGRATED:              "Migrated",
		workercontrollerpb.WCI_STATUS_DELETED:               "Deleted",
		workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED:     "MigrationAborted",
	} {
		require.Equal(t, want, values(newInstance(status))["WorkerControllerInstanceStatus"], status.String())
	}

	w := newInstance(workercontrollerpb.WCI_STATUS_RUNNING)
	got := values(w)
	require.Equal(t, "dep", got["WorkerDeploymentName"])
	require.Equal(t, "dep:b1", got["WorkerDeploymentVersion"])
	require.NotContains(t, got, "WCIValidationStatus", "unset before the first validation")
	require.NotContains(t, got, "WCIComputeProviders", "no groups, no providers")

	w.ValidationStatus = &workercontrollerpb.ValidationStatus{Result: workercontrollerpb.VALIDATION_RESULT_FAILED}
	w.ScalingGroupSpecs = map[string]*workercontrollerpb.ScalingGroupSpec{
		"a": {Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "aws-lambda"}},
		"b": {Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "aws-ecs"}},
		"c": {Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "aws-lambda"}},
	}
	got = values(w)
	require.Equal(t, "failed", got["WCIValidationStatus"])
	require.Equal(t, "[aws-ecs aws-lambda]", got["WCIComputeProviders"], "deduplicated and sorted")
}

func TestRunningListQuery(t *testing.T) {
	require.Equal(t, "WorkerControllerInstanceStatus = 'Running'", RunningListQuery)
}
