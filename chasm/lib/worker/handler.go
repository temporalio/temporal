package worker

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
)

var errReadPreviousHeartbeatState = errors.New("read the previous worker group's heartbeat state")

var errNoBindingReport = errors.New("no durable binding report")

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
//   - When we receive a heartbeat later, it reuses the grouping key to create a new run.
func (h *handler) RecordHeartbeat(ctx context.Context, req *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
	// TODO: Once activity binding tracking is added, avoid creating or renewing
	// runs for groups with no tracked activities. Let the lease timer expire.
	// If a later heartbeat reports activity bindings, create a new run.
	key := chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetWorkerGroupingKey()}
	var previousState *workerstatepb.WorkerGroupState
	var readPrevious bool
	start := func(chasm.MutableContext, *workerstatepb.RecordHeartbeatRequest) (*WorkerGroup, error) {
		// Read outside the start callback, where CHASM may already hold the execution lease.
		if timeout := req.GetFrontendRequest().GetHeartbeatTimeout(); timeout.AsDuration() < 0 {
			if err := timeout.CheckValid(); err != nil {
				return nil, serviceerror.NewInvalidArgument("invalid worker heartbeat timeout")
			}
			return nil, errNoBindingReport
		}
		if !readPrevious {
			return nil, errReadPreviousHeartbeatState
		}
		group := newWorkerGroup()
		if previousState != nil {
			if previousState.GetStatus() != workerstatepb.WORKER_GROUP_STATUS_INACTIVE {
				return nil, serviceerror.NewUnavailable("worker group expired while reading its heartbeat state")
			}
			// A token from before opt-out cannot establish the discarded baseline.
			// Keep the report unacknowledged until the SDK can establish a baseline.
			if previousState.GetLeaseDisabled() && len(req.GetFrontendRequest().GetVersion().GetLastAckToken()) != 0 {
				return nil, errNoBindingReport
			}
			// The expired run owns recovery for its bindings. The new run inherits only
			// the acknowledgment state and applies the SDK's unacknowledged changes.
			group.AcceptedHeartbeatVersion = previousState.GetAcceptedHeartbeatVersion()
			group.HeartbeatAckToken = previousState.GetHeartbeatAckToken()
			group.HeartbeatAckKey = previousState.GetHeartbeatAckKey()
		}
		return group, nil
	}
	update := func() (*workerstatepb.RecordHeartbeatResponse, error) {
		result, err := chasm.UpdateWithStartExecution(
			ctx, key, start, (*WorkerGroup).recordHeartbeat, req,
			chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
		)
		if errors.Is(err, errNoBindingReport) {
			return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: &workflowservice.RecordWorkerHeartbeatResponse{}}, nil
		}
		if err != nil {
			return nil, err
		}
		return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: result.UpdateOutput}, nil
	}

	response, err := update()
	if !errors.Is(err, errReadPreviousHeartbeatState) {
		return response, err
	}
	previousState, err = chasm.ReadComponent(ctx, chasm.NewComponentRef[*WorkerGroup](key),
		func(group *WorkerGroup, _ chasm.Context, _ chasm.NoValue) (*workerstatepb.WorkerGroupState, error) {
			return common.CloneProto(group.WorkerGroupState), nil
		}, nil)
	if _, notFound := errors.AsType[*serviceerror.NotFound](err); err != nil && !notFound {
		return nil, err
	}
	if version := req.GetFrontendRequest().GetVersion().GetCurrentVersion(); version > 0 &&
		previousState.GetStatus() == workerstatepb.WORKER_GROUP_STATUS_INACTIVE {
		if replay, ok := heartbeatReplay(previousState, version); ok {
			return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: replay}, nil
		}
	}
	readPrevious = true
	return update()
}
