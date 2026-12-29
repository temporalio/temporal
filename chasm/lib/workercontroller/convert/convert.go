// Package convert maps WCI specs, task-adds and validation statuses between the workflow and CHASM types.
package convert

import (
	"fmt"
	"slices"

	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TaskAddToCHASM converts a workflow task-add signal; also used by RecordTaskAdd callers.
func TaskAddToCHASM(req *iface.SignalTaskAddRequest) *workercontrollerpb.TaskAddEvent {
	return &workercontrollerpb.TaskAddEvent{
		TaskQueueName:               req.TaskQueueName,
		TaskQueueType:               req.TaskQueueType,
		IsSyncMatch:                 req.IsSyncMatch,
		SyncMatchSignalsSinceLast:   int32(req.SyncMatchSignalsSinceLast),
		NoSyncMatchSignalsSinceLast: int32(req.NoSyncMatchSignalsSinceLast),
	}
}

// TaskAddToWorkflow is the inverse of TaskAddToCHASM.
func TaskAddToWorkflow(event *workercontrollerpb.TaskAddEvent) *iface.SignalTaskAddRequest {
	return &iface.SignalTaskAddRequest{
		TaskQueueName:               event.GetTaskQueueName(),
		TaskQueueType:               event.GetTaskQueueType(),
		IsSyncMatch:                 event.GetIsSyncMatch(),
		SyncMatchSignalsSinceLast:   int(event.GetSyncMatchSignalsSinceLast()),
		NoSyncMatchSignalsSinceLast: int(event.GetNoSyncMatchSignalsSinceLast()),
	}
}

// SpecToCHASM converts an iface group spec to the CHASM proto.
func SpecToCHASM(spec iface.ScalingGroupSpec) *workercontrollerpb.ScalingGroupSpec {
	out := &workercontrollerpb.ScalingGroupSpec{
		TaskTypes: slices.Clone(spec.TaskTypes),
		RegionIds: slices.Clone(spec.RegionIds),
		Compute: &workercontrollerpb.ComputeProviderSpec{
			ProviderType:  string(spec.Compute.ProviderType),
			Config:        common.CloneProto(spec.Compute.Config),
			NexusEndpoint: spec.Compute.NexusEndpoint,
		},
	}
	if spec.Scaling != nil {
		out.Scaling = &workercontrollerpb.ScalingAlgorithmSpec{
			ScalingAlgorithm: string(spec.Scaling.ScalingAlgorithm),
			Config:           common.CloneProto(spec.Scaling.Config),
		}
	}
	return out
}

// SpecToWorkflow converts a CHASM group spec to the iface type the scaling algorithms use.
func SpecToWorkflow(spec *workercontrollerpb.ScalingGroupSpec) iface.ScalingGroupSpec {
	out := iface.ScalingGroupSpec{
		TaskTypes: slices.Clone(spec.GetTaskTypes()),
		RegionIds: slices.Clone(spec.GetRegionIds()),
		Compute: iface.ComputeProviderSpec{
			ProviderType:  iface.ComputeProviderType(spec.GetCompute().GetProviderType()),
			Config:        common.CloneProto(spec.GetCompute().GetConfig()),
			NexusEndpoint: spec.GetCompute().GetNexusEndpoint(),
		},
	}
	if spec.GetScaling() != nil {
		out.Scaling = &iface.ScalingAlgorithmSpec{
			ScalingAlgorithm: iface.ScalingAlgorithmType(spec.GetScaling().GetScalingAlgorithm()),
			Config:           common.CloneProto(spec.GetScaling().GetConfig()),
		}
	}
	return out
}

// ValidationToCHASM is the inverse of ValidationToWorkflow.
func ValidationToCHASM(v *iface.ValidationStatus) (*workercontrollerpb.ValidationStatus, error) {
	if v == nil {
		return nil, nil
	}
	out := &workercontrollerpb.ValidationStatus{ErrMessage: v.ErrMessage}
	if !v.LastValidationTime.IsZero() {
		out.LastValidationTime = timestamppb.New(v.LastValidationTime)
	}
	switch v.Status {
	case "":
		out.Result = workercontrollerpb.VALIDATION_RESULT_UNSPECIFIED
	case iface.ValidationResultSuccess:
		out.Result = workercontrollerpb.VALIDATION_RESULT_SUCCESS
	case iface.ValidationResultFailed:
		out.Result = workercontrollerpb.VALIDATION_RESULT_FAILED
	default:
		return nil, fmt.Errorf("unknown validation result %q", v.Status)
	}
	return out, nil
}

// ValidationToWorkflow converts the CHASM validation status to the workflow (and version-workflow signal) type.
func ValidationToWorkflow(v *workercontrollerpb.ValidationStatus) (*iface.ValidationStatus, error) {
	if v == nil {
		return nil, nil
	}
	out := &iface.ValidationStatus{ErrMessage: v.GetErrMessage()}
	if v.GetLastValidationTime() != nil {
		out.LastValidationTime = v.GetLastValidationTime().AsTime()
	}
	switch v.GetResult() {
	case workercontrollerpb.VALIDATION_RESULT_UNSPECIFIED:
		out.Status = ""
	case workercontrollerpb.VALIDATION_RESULT_SUCCESS:
		out.Status = iface.ValidationResultSuccess
	case workercontrollerpb.VALIDATION_RESULT_FAILED:
		out.Status = iface.ValidationResultFailed
	default:
		return nil, fmt.Errorf("unknown validation result %v", v.GetResult())
	}
	return out, nil
}
