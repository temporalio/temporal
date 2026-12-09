// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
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

	// ActivitySets stores each worker's activity task tokens by worker instance key.
	ActivitySets chasm.Map[string, set.Set[string]]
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

// recordHeartbeat renews the shared lease.
// TODO: When tracking activity bindings, handle ordering so that older heartbeats
// cannot undo newer activity updates and retried heartbeats are not applied twice.
func (g *WorkerGroup) recordHeartbeat(
	ctx chasm.MutableContext,
	req *workerstatepb.RecordHeartbeatRequest,
) (chasm.NoValue, error) {
	config := configFromContext(ctx)
	// TODO: Use the heartbeat timeout validated by Frontend once SDKs send it.
	// Use the minimum allowed timeout for now.
	leaseDuration := config.MinHeartbeatTimeout(ctx.NamespaceEntry().Name().String())
	// TODO: Apply the activity bindings when the server accepts versioned heartbeat reports.
	return nil, transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{
		leaseDuration: leaseDuration,
	})
}

// taskTokenKey preserves the raw bytes of an activity attempt's token as its set key.
var taskTokenKey set.KeyFunc[[]byte, string] = func(token []byte) string { return string(token) }

// applyActivityBindings applies mutations by worker instance key. Empty mutations leave the
// worker's nodes untouched.
func (g *WorkerGroup) applyActivityBindings(
	ctx chasm.MutableContext,
	byWorker map[string]set.Mutation[string],
) error {
	for workerKey, mutation := range byWorker {
		if mutation.IsEmpty() {
			continue
		}
		field, ok := g.ActivitySets[workerKey]
		if !ok {
			if len(mutation.Add) == 0 {
				continue
			}
			if g.ActivitySets == nil {
				g.ActivitySets = make(chasm.Map[string, set.Set[string]])
			}
			field = chasm.NewComponentField(ctx, set.NewStringSet())
			g.ActivitySets[workerKey] = field
		}
		if err := field.Get(ctx).Update(ctx, mutation); err != nil {
			return err
		}
	}
	return nil
}
