// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	libraryName         = "worker"
	groupComponentName  = "group"
	workerComponentName = "worker"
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

	// Workers is keyed by worker_instance_key.
	Workers chasm.Map[string, *Worker]
}

// Worker holds the activity attempts reported by one member of a WorkerGroup.
type Worker struct {
	chasm.UnimplementedComponent
	State       *emptypb.Empty
	ActivitySet chasm.Field[set.Set[string]]
}

func (w *Worker) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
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
	// TODO: Apply activity bindings once temporalio/api#907 adds them to WorkerHeartbeat.
	return nil, transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{
		leaseDuration: leaseDuration,
	})
}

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
		field, ok := g.Workers[workerKey]
		if !ok {
			if g.Workers == nil {
				g.Workers = make(chasm.Map[string, *Worker])
			}
			field = chasm.NewComponentField(ctx, &Worker{
				State:       &emptypb.Empty{},
				ActivitySet: chasm.NewComponentField(ctx, set.NewStringSet()),
			})
			g.Workers[workerKey] = field
		}
		if err := field.Get(ctx).ActivitySet.Get(ctx).Update(ctx, mutation); err != nil {
			return err
		}
	}
	return nil
}
