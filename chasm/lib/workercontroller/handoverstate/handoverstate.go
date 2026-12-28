// Package handoverstate converts a whole WCI's state between the workflow and CHASM representations, for handovers.
package handoverstate

import (
	"fmt"
	"maps"
	"slices"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/sdk"
)

// AppliedSizeUnknown marks a group whose applied size the workflow never recorded.
const AppliedSizeUnknown = -1

// WorkflowStateToCHASM converts workflow args into a CreateFromMigrationStateRequest. instanceID is
// the routing business ID.
func WorkflowStateToCHASM(instanceID string, args *iface.WorkerControllerInstanceWorkflowArgs) (*workercontrollerpb.CreateFromMigrationStateRequest, error) {
	local := args.State
	if local == nil {
		local = &iface.WorkerControllerInstanceLocalState{}
	}

	state := &workercontrollerpb.WorkerControllerInstanceState{
		DeploymentName:       args.DeploymentName,
		BuildId:              args.BuildId,
		Status:               workercontrollerpb.WCI_STATUS_RUNNING,
		CreateTime:           common.CloneProto(local.CreateTime),
		ConflictToken:        slices.Clone(local.ConflictToken),
		LastModifierIdentity: local.LastModifierIdentity,
		NextPollTime:         common.CloneProto(local.NextPollTime),
	}
	if local.Spec != nil {
		state.ScalingGroupSpecs = make(map[string]*workercontrollerpb.ScalingGroupSpec, len(local.Spec.ScalingGroupSpecs))
		for id, spec := range local.Spec.ScalingGroupSpecs {
			state.ScalingGroupSpecs[id] = convert.SpecToCHASM(spec)
		}
	}
	validation, err := convert.ValidationToCHASM(local.ValidationStatus)
	if err != nil {
		return nil, err
	}
	state.ValidationStatus = validation

	statuses, err := StatusesToCHASM(local.ScalingStatus)
	if err != nil {
		return nil, err
	}
	// One group per spec or status entry, so a status without a spec still round-trips.
	groupIDs := slices.Concat(slices.Collect(maps.Keys(state.ScalingGroupSpecs)), slices.Collect(maps.Keys(local.ScalingStatus)))
	groups := make(map[string]*workercontrollerpb.ScalingGroupState, len(groupIDs))
	for _, id := range groupIDs {
		if _, ok := groups[id]; ok {
			continue
		}
		group := &workercontrollerpb.ScalingGroupState{
			Id:          id,
			Status:      workercontrollerpb.SCALING_GROUP_STATUS_IDLE,
			AppliedSize: AppliedSizeUnknown,
		}
		group.AlgorithmStatus = statuses[id]
		groups[id] = group
	}

	pending := make([]*workercontrollerpb.TaskAddEvent, 0, len(local.PendingTaskAddSignals))
	for _, req := range local.PendingTaskAddSignals {
		if req != nil {
			pending = append(pending, convert.TaskAddToCHASM(req))
		}
	}

	return &workercontrollerpb.CreateFromMigrationStateRequest{
		NamespaceId:     args.NamespaceId,
		InstanceId:      instanceID,
		State:           state,
		ScalingGroups:   groups,
		PendingTaskAdds: pending,
	}, nil
}

// StatusesToCHASM encodes the workflow's per-group algorithm statuses.
func StatusesToCHASM(statuses map[string]iface.ScalingAlgorithmStatus) (map[string]*commonpb.Payload, error) {
	out := make(map[string]*commonpb.Payload, len(statuses))
	for id, status := range statuses {
		payload, err := sdk.PreferProtoDataConverter.ToPayload(status)
		if err != nil {
			return nil, fmt.Errorf("encode scaling status %q: %w", id, err)
		}
		out[id] = payload
	}
	return out, nil
}

// CHASMStateToWorkflow converts CHASM state into workflow args. Group runtime fields (status,
// attempts, pending invokes) have no workflow equivalent and are dropped.
func CHASMStateToWorkflow(
	namespaceName string,
	namespaceID string,
	state *workercontrollerpb.WorkerControllerInstanceState,
	groups map[string]*workercontrollerpb.ScalingGroupState,
) (*iface.WorkerControllerInstanceWorkflowArgs, error) {
	local := &iface.WorkerControllerInstanceLocalState{
		CreateTime:           common.CloneProto(state.GetCreateTime()),
		ConflictToken:        slices.Clone(state.GetConflictToken()),
		LastModifierIdentity: state.GetLastModifierIdentity(),
		NextPollTime:         common.CloneProto(state.GetNextPollTime()),
	}
	if state.GetScalingGroupSpecs() != nil {
		local.Spec = &iface.WorkerControllerInstanceSpec{
			ScalingGroupSpecs: make(map[string]iface.ScalingGroupSpec, len(state.GetScalingGroupSpecs())),
		}
		for id, spec := range state.GetScalingGroupSpecs() {
			local.Spec.ScalingGroupSpecs[id] = convert.SpecToWorkflow(spec)
		}
	}
	validation, err := convert.ValidationToWorkflow(state.GetValidationStatus())
	if err != nil {
		return nil, err
	}
	local.ValidationStatus = validation

	for id, group := range groups {
		if group.GetAlgorithmStatus() == nil {
			continue
		}
		var status iface.ScalingAlgorithmStatus
		if err := sdk.PreferProtoDataConverter.FromPayload(group.GetAlgorithmStatus(), &status); err != nil {
			return nil, fmt.Errorf("decode scaling status %q: %w", id, err)
		}
		if local.ScalingStatus == nil {
			local.ScalingStatus = make(map[string]iface.ScalingAlgorithmStatus, len(groups))
		}
		local.ScalingStatus[id] = status
	}

	return &iface.WorkerControllerInstanceWorkflowArgs{
		NamespaceName:  namespaceName,
		NamespaceId:    namespaceID,
		DeploymentName: state.GetDeploymentName(),
		BuildId:        state.GetBuildId(),
		State:          local,
	}, nil
}
