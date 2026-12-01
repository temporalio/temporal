package worker

import (
	"context"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
)

type handler struct {
	workerstatepb.UnimplementedWorkerServiceServer

	config *Config
}

func newHandler(config *Config) *handler {
	return &handler{config: config}
}

// RecordHeartbeat creates or renews the shared lease for the group.
//
//   - Heartbeats update the existing open run.
//   - When the lease expires, we close the current run.
//   - When we receive a heartbeat later, it reuses the grouping key to create a new run.
func (h *handler) RecordHeartbeat(ctx context.Context, req *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
	// TODO: Once activity binding tracking is added, avoid creating or renewing
	// runs for groups with no tracked activities. Let the lease timer expire.
	// If a later heartbeat reports activity bindings, create a new run.
	_, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetWorkerGroupingKey()},
		func(chasm.MutableContext, *workerstatepb.RecordHeartbeatRequest) (*WorkerGroup, error) {
			return newWorkerGroup(), nil
		},
		func(group *WorkerGroup, mctx chasm.MutableContext, req *workerstatepb.RecordHeartbeatRequest) (chasm.NoValue, error) {
			// TODO: Read the heartbeat timeout from the request once SDKs send it,
			// and enforce the minimum allowed timeout. Use the minimum for now.
			heartbeatTimeout := h.config.MinHeartbeatTimeout(mctx.NamespaceEntry().Name().String())
			return nil, group.recordHeartbeat(mctx, req.GetFrontendRequest().GetWorkerHeartbeat(), heartbeatTimeout)
		},
		req,
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
	)
	if err != nil {
		return nil, err
	}
	return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: &workflowservice.RecordWorkerHeartbeatResponse{}}, nil
}
