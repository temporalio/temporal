// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
	"encoding/binary"
	"time"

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

// recordHeartbeat renews the shared lease and applies the activity bindings each worker reports, once per version. An
// older version than the one already accepted changes nothing.
func (g *WorkerGroup) recordHeartbeat(
	ctx chasm.MutableContext,
	req *workerstatepb.RecordHeartbeatRequest,
) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
	heartbeat := req.GetFrontendRequest()
	if err := validateHeartbeat(heartbeat); err != nil {
		return nil, err
	}
	version := heartbeat.GetVersion().GetCurrentVersion()
	mutations, err := activityBindingMutations(heartbeat.GetWorkerHeartbeat(), version)
	if err != nil {
		return nil, err
	}

	var renewLease, applyBindings, acknowledge bool
	switch accepted := g.AcceptedHeartbeatVersion; {
	case version == 0:
		// Unversioned heartbeats have no bindings.
		renewLease, applyBindings, acknowledge = true, false, false
	case accepted == 0:
		// The first versioned heartbeat of this run, from a new worker group or after a lease expiry. The run doesn't
		// know which versions an expired run accepted, so it accepts any version.
		renewLease, applyBindings, acknowledge = true, true, true
	case version < accepted:
		// A newer version was already acknowledged and renewed the lease, so an older request changes nothing.
		renewLease, applyBindings, acknowledge = false, false, false
	case version == accepted:
		// An exact retry. Its bindings were already applied.
		renewLease, applyBindings, acknowledge = true, false, true
	case version > accepted:
		renewLease, applyBindings, acknowledge = true, true, true
	}

	if renewLease {
		if err := transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{
			leaseDuration: leaseDuration(ctx, heartbeat),
		}); err != nil {
			return nil, err
		}
	}
	if applyBindings {
		if err := g.acceptVersion(ctx, heartbeat.GetWorkerHeartbeat(), mutations, version); err != nil {
			return nil, err
		}
	}
	if !acknowledge {
		return &workflowservice.RecordWorkerHeartbeatResponse{}, nil
	}
	// The token is opaque to the SDK, so it's just the version.
	return &workflowservice.RecordWorkerHeartbeatResponse{
		Status:   enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED,
		AckToken: binary.BigEndian.AppendUint64(nil, uint64(version)),
	}, nil
}

// acceptVersion applies each worker's bindings and records version as accepted.
func (g *WorkerGroup) acceptVersion(
	ctx chasm.MutableContext,
	heartbeats []*workerpb.WorkerHeartbeat,
	mutations []set.Mutation[string],
	version int64,
) error {
	for i, heartbeat := range heartbeats {
		if err := g.applyActivityBindings(ctx, heartbeat.GetWorkerInstanceKey(), mutations[i]); err != nil {
			return err
		}
	}
	g.AcceptedHeartbeatVersion = version
	return nil
}

func validateHeartbeat(heartbeat *workflowservice.RecordWorkerHeartbeatRequest) error {
	if heartbeat.GetHeartbeatTimeout().AsDuration() < 0 {
		return serviceerror.NewInvalidArgument("negative worker heartbeat timeouts are not supported")
	}
	if heartbeat.GetVersion().GetCurrentVersion() < 0 {
		return serviceerror.NewInvalidArgument("heartbeat version can't be negative")
	}
	return nil
}

// leaseDuration returns the heartbeat timeout the SDK requests, but no less than the namespace minimum. Unset or zero
// uses the minimum.
func leaseDuration(ctx chasm.MutableContext, heartbeat *workflowservice.RecordWorkerHeartbeatRequest) time.Duration {
	minimum := configFromContext(ctx).MinHeartbeatTimeout(ctx.NamespaceEntry().Name().String())
	return max(heartbeat.GetHeartbeatTimeout().AsDuration(), minimum)
}

// activityBindingMutations checks every worker's bindings before any are applied, so that a bad binding rejects the
// whole request. Bindings require a version so that a retried or older request isn't applied again.
func activityBindingMutations(heartbeats []*workerpb.WorkerHeartbeat, version int64) ([]set.Mutation[string], error) {
	mutations := make([]set.Mutation[string], len(heartbeats))
	for i, heartbeat := range heartbeats {
		mutation, err := activityBindingMutation(heartbeat)
		if err != nil {
			return nil, err
		}
		if version == 0 && !mutation.IsEmpty() {
			return nil, serviceerror.NewInvalidArgument("activity bindings require a heartbeat version")
		}
		mutations[i] = mutation
	}
	return mutations, nil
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
