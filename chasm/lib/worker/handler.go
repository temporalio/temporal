package worker

import (
	"context"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
)

type handler struct {
	workerstatepb.UnimplementedWorkerServiceServer
}

func newHandler() *handler {
	return &handler{}
}

// RecordHeartbeat creates or renews the shared lease for the group.
//
//   - Heartbeats update the existing open run.
//   - When the lease expires, we close the current run.
//   - When we receive a heartbeat later, it reuses the grouping key to create a new run with no accepted version.
func (h *handler) RecordHeartbeat(ctx context.Context, req *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
	// TODO: Once activity binding tracking is added, avoid creating or renewing
	// runs for groups with no tracked activities. Let the lease timer expire.
	// If a later heartbeat reports activity bindings, create a new run.
	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetWorkerGroupingKey()},
		func(chasm.MutableContext, *workerstatepb.RecordHeartbeatRequest) (*WorkerGroup, error) {
			return newWorkerGroup(), nil
		},
		(*WorkerGroup).recordHeartbeat,
		req,
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
	)
	if err != nil {
		return nil, err
	}
	response := result.UpdateOutput
	if response.GetStatus() == enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED {
		// The ACK token is the group's ref after the write, which identifies the run and the state that includes this
		// version.
		response.AckToken = result.ExecutionRef
	}
	return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: response}, nil
}
