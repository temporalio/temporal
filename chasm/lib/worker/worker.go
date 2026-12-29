// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
)

const (
	libraryName        = "worker"
	groupComponentName = "group"
)

var (
	Archetype                     = chasm.FullyQualifiedName(libraryName, groupComponentName)
	_         chasm.RootComponent = (*WorkerGroup)(nil)
)

// WorkerGroup is a CHASM root whose Business ID is the SDK's worker grouping key.
// All workers in the group share one lease.
type WorkerGroup struct {
	chasm.UnimplementedComponent
	*workerstatepb.WorkerGroupState

	// ActivitiesPerWorker stores each worker's activity task tokens by worker instance key.
	ActivitiesPerWorker chasm.Map[string, set.Set[string]]
}

// newWorkerGroup creates an active group without a lease.
func newWorkerGroup() *WorkerGroup {
	return &WorkerGroup{
		WorkerGroupState: &workerstatepb.WorkerGroupState{
			Status: workerstatepb.WORKER_GROUP_STATUS_ACTIVE,
		},
	}
}

func (g *WorkerGroup) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if g.Status == workerstatepb.WORKER_GROUP_STATUS_INACTIVE {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (g *WorkerGroup) ContextMetadata(_ chasm.Context) map[string]string {
	// TODO: Populate request context metadata for the worker group.
	return nil
}

func (g *WorkerGroup) Terminate(
	ctx chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, transitionLeaseExpired.Apply(g, ctx, eventLeaseExpired{})
}

func (g *WorkerGroup) StateMachineState() workerstatepb.WorkerGroupStatus {
	return g.Status
}

func (g *WorkerGroup) SetStateMachineState(status workerstatepb.WorkerGroupStatus) {
	g.Status = status
}

// recordHeartbeat updates bindings, acknowledgment state, and the shared lease in one transaction.
func (g *WorkerGroup) recordHeartbeat(
	ctx chasm.MutableContext,
	req *workerstatepb.RecordHeartbeatRequest,
) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
	heartbeat := req.GetFrontendRequest()
	version := heartbeat.GetVersion()
	response := &workflowservice.RecordWorkerHeartbeatResponse{}
	// Disabling lease tracking with a negative timeout isn't supported yet.
	if heartbeat.GetHeartbeatTimeout().AsDuration() < 0 {
		return nil, serviceerror.NewInvalidArgument("negative worker heartbeat timeouts are not supported")
	}
	// TODO: Use the heartbeat timeout the SDK requests once overrides are supported.
	leaseDuration := configFromContext(ctx).MinHeartbeatTimeout(ctx.NamespaceEntry().Name().String())

	currentVersion := version.GetCurrentVersion()
	if version != nil {
		if currentVersion <= 0 {
			return nil, serviceerror.NewInvalidArgument("heartbeat version must be positive")
		}
		if replay, ok := heartbeatReplay(g.WorkerGroupState, currentVersion); ok {
			if replay.GetStatus() == enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED {
				// A lost response can cause exact retries for longer than the lease.
				return replay, transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{leaseDuration: leaseDuration})
			}
			return replay, nil
		}
		if lastAck := version.GetLastAckToken(); len(lastAck) != 0 && !g.validHeartbeatAckToken(lastAck) {
			return nil, serviceerror.NewFailedPrecondition("heartbeat acknowledgment does not match this worker group")
		}
	}

	if err := transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{leaseDuration: leaseDuration}); err != nil {
		return nil, err
	}

	// Check every worker's bindings before applying any, so that a bad binding rejects the whole request.
	workers := heartbeat.GetWorkerHeartbeat()
	mutations := make([]set.Mutation[string], len(workers))
	for i, worker := range workers {
		mutation, err := activityBindingMutation(worker)
		if err != nil {
			return nil, err
		}

		if version == nil && !mutation.IsEmpty() {
			return nil, serviceerror.NewInvalidArgument("activity bindings require a heartbeat version")
		}
		mutations[i] = mutation
	}

	for i, worker := range workers {
		if err := g.applyActivityBindings(ctx, worker.GetWorkerInstanceKey(), mutations[i]); err != nil {
			return nil, err
		}
	}

	if version != nil {
		// The report is cumulative from the SDK's last ACK, which may lag the server's version.
		if len(g.GetHeartbeatAckKey()) == 0 {
			g.HeartbeatAckKey = []byte(rand.Text())
		}
		g.AcceptedHeartbeatVersion = currentVersion
		g.HeartbeatAckToken = heartbeatAckToken(g.GetHeartbeatAckKey(), currentVersion)
		response.Status = enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED
		response.AckToken = bytes.Clone(g.GetHeartbeatAckToken())
	}

	return response, nil
}

func heartbeatReplay(state *workerstatepb.WorkerGroupState, version int64) (*workflowservice.RecordWorkerHeartbeatResponse, bool) {
	switch {
	case version < state.GetAcceptedHeartbeatVersion():
		// Stale requests succeed without an ACK because the stored token belongs to a newer request.
		return &workflowservice.RecordWorkerHeartbeatResponse{}, true
	case version == state.GetAcceptedHeartbeatVersion():
		if len(state.GetHeartbeatAckToken()) == 0 {
			return &workflowservice.RecordWorkerHeartbeatResponse{}, true
		}
		return &workflowservice.RecordWorkerHeartbeatResponse{
			Status:   enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED,
			AckToken: bytes.Clone(state.GetHeartbeatAckToken()),
		}, true
	default:
		return nil, false
	}
}

func (g *WorkerGroup) validHeartbeatAckToken(token []byte) bool {
	if len(g.GetHeartbeatAckKey()) == 0 || len(token) != 8+sha256.Size {
		return false
	}
	version := int64(binary.BigEndian.Uint64(token))
	return version > 0 && version <= g.GetAcceptedHeartbeatVersion() &&
		hmac.Equal(token, heartbeatAckToken(g.GetHeartbeatAckKey(), version))
}

func heartbeatAckToken(key []byte, version int64) []byte {
	token := binary.BigEndian.AppendUint64(nil, uint64(version))
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(token)
	return mac.Sum(token)
}

// activityBindingMutation turns one worker's reported bindings into a mutation. The bindings are applied
// in order, so only the last operation on each task token matters.
func activityBindingMutation(heartbeat *workerpb.WorkerHeartbeat) (set.Mutation[string], error) {
	lastOperation := make(map[string]workerpb.TaskBinding_Operation)

	for _, binding := range heartbeat.GetActivityInfo().GetDelta().GetBindings() {
		operation := binding.GetOperation()
		if operation != workerpb.TaskBinding_OPERATION_ADD && operation != workerpb.TaskBinding_OPERATION_REMOVE {
			continue
		}

		if heartbeat.GetWorkerInstanceKey() == "" || len(binding.GetTaskToken()) == 0 {
			return set.Mutation[string]{}, serviceerror.NewInvalidArgument("activity binding requires a worker instance key and task token")
		}

		token := string(binding.GetTaskToken())
		// A later operation on the same token replaces an earlier one.
		lastOperation[token] = operation
	}

	var mutation set.Mutation[string]
	for token, operation := range lastOperation {
		if operation == workerpb.TaskBinding_OPERATION_ADD {
			mutation.Add = append(mutation.Add, token)
		} else {
			mutation.Remove = append(mutation.Remove, token)
		}
	}

	return mutation, nil
}

// applyActivityBindings applies one worker's mutation, creating its set on the first addition.
func (g *WorkerGroup) applyActivityBindings(ctx chasm.MutableContext, workerKey string, mutation set.Mutation[string]) error {
	if mutation.IsEmpty() {
		return nil
	}

	activities, ok := g.ActivitiesPerWorker[workerKey]
	if !ok {
		// Optimization: delay creating a worker until it has any activities.
		if len(mutation.Add) == 0 {
			return nil
		}

		if g.ActivitiesPerWorker == nil {
			g.ActivitiesPerWorker = make(chasm.Map[string, set.Set[string]])
		}
		activities = chasm.NewComponentField(ctx, set.NewStringSet())
		g.ActivitiesPerWorker[workerKey] = activities
	}

	return activities.Get(ctx).Update(ctx, mutation)
}
