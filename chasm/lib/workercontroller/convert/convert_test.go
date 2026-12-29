package convert

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestTaskAddRoundTrip(t *testing.T) {
	req := &iface.SignalTaskAddRequest{
		TaskQueueName:               "tq",
		TaskQueueType:               enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		IsSyncMatch:                 true,
		SyncMatchSignalsSinceLast:   3,
		NoSyncMatchSignalsSinceLast: 7,
	}
	require.Equal(t, req, TaskAddToWorkflow(TaskAddToCHASM(req)))
}

func TestSpecRoundTrip(t *testing.T) {
	payload := &commonpb.Payload{Data: []byte(`{"a":1}`)}
	for name, spec := range map[string]iface.ScalingGroupSpec{
		"no scaling": {
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   iface.ComputeProviderSpec{ProviderType: "aws-lambda", Config: payload},
		},
		"scaling and regions": {
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY},
			RegionIds: []string{"us-east-1"},
			Compute:   iface.ComputeProviderSpec{ProviderType: "nexus", NexusEndpoint: "ep"},
			Scaling:   &iface.ScalingAlgorithmSpec{ScalingAlgorithm: "no-sync-match", Config: payload},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := SpecToWorkflow(SpecToCHASM(spec))
			protorequire.ProtoEqual(t, spec.Compute.Config, got.Compute.Config)
			got.Compute.Config, spec.Compute.Config = nil, nil
			if spec.Scaling != nil {
				protorequire.ProtoEqual(t, spec.Scaling.Config, got.Scaling.Config)
				got.Scaling.Config, spec.Scaling.Config = nil, nil
			}
			require.Equal(t, spec, got)
		})
	}
}

func TestValidationRoundTrip(t *testing.T) {
	for _, v := range []*iface.ValidationStatus{
		nil,
		{},
		{Status: iface.ValidationResultSuccess, LastValidationTime: time.Unix(100, 5).UTC()},
		{Status: iface.ValidationResultFailed, ErrMessage: "bad"},
	} {
		pb, err := ValidationToCHASM(v)
		require.NoError(t, err)
		got, err := ValidationToWorkflow(pb)
		require.NoError(t, err)
		require.Equal(t, v, got)
	}
}

func TestUnknownValidationResultFails(t *testing.T) {
	_, err := ValidationToCHASM(&iface.ValidationStatus{Status: "bogus"})
	require.Error(t, err)
	_, err = ValidationToWorkflow(&workercontrollerpb.ValidationStatus{Result: workercontrollerpb.ValidationResult(99)})
	require.Error(t, err)
}
