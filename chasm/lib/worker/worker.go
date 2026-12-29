// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/protobuf/proto"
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

	// RescheduleBatches is keyed by batch index within the expired run.
	RescheduleBatches chasm.Map[int, *rescheduleBatch]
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
	return chasm.TerminateComponentResponse{}, transitionTerminated.Apply(g, ctx, chasm.NoValue(nil))
}

func (g *WorkerGroup) StateMachineState() workerstatepb.WorkerGroupStatus {
	return g.Status
}

func (g *WorkerGroup) SetStateMachineState(status workerstatepb.WorkerGroupStatus) {
	g.Status = status
}

// recordHeartbeat renews the shared lease and applies the activity bindings each worker reports. Each accepted report
// gets an ACK token, which the SDK sends back with its next report.
func (g *WorkerGroup) recordHeartbeat(
	ctx chasm.MutableContext,
	req *workerstatepb.RecordHeartbeatRequest,
) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
	heartbeat := req.GetFrontendRequest()
	if err := validateHeartbeat(heartbeat); err != nil {
		return nil, err
	}
	mutations, err := activityBindingMutations(heartbeat.GetWorkerHeartbeat())
	if err != nil {
		return nil, err
	}
	runID := ctx.ExecutionKey().RunID
	sdkToken, err := decodeAckToken(heartbeat.GetVersion().GetLastAckToken(), runID)
	if err != nil {
		return nil, err
	}

	// The first report of this run, from a new worker group or after a lease expiry. The SDK's token, if it has one,
	// is from an expired run, which already rescheduled what it held. Accept the report whatever its token.
	if g.AckSequence == 0 {
		if err := g.renewLease(ctx, heartbeat); err != nil {
			return nil, err
		}
		return g.acceptReport(ctx, heartbeat, mutations, runID)
	}

	// The SDK's token is from an earlier run: it never got this run's first ACK, so the report repeats changes already
	// applied. Re-applying them is fine, because each task's state is its last operation.
	if sdkToken.runID != runID {
		if err := g.renewLease(ctx, heartbeat); err != nil {
			return nil, err
		}
		return g.acceptReport(ctx, heartbeat, mutations, runID)
	}

	if err := g.renewLease(ctx, heartbeat); err != nil {
		return nil, err
	}
	order := compareAckTokens(sdkToken, ackToken{runID: runID, sequence: g.AckSequence})

	// The SDK has an ACK this run never issued, such as after a failover, so the report may be missing changes. Don't
	// apply or acknowledge it.
	if order == ackTokenAhead {
		return &workflowservice.RecordWorkerHeartbeatResponse{}, nil
	}

	// The SDK has the latest ACK, so the report holds exactly the changes since then.
	if order == ackTokenCurrent {
		return g.acceptReport(ctx, heartbeat, mutations, runID)
	}

	// The SDK's token is behind: later ACKs were lost, so the report repeats changes already applied. Re-applying them
	// is fine, because each task's state is its last operation.
	return g.acceptReport(ctx, heartbeat, mutations, runID)
}

func (g *WorkerGroup) renewLease(ctx chasm.MutableContext, heartbeat *workflowservice.RecordWorkerHeartbeatRequest) error {
	return transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{leaseDuration: leaseDuration(ctx, heartbeat)})
}

// acceptReport applies each worker's bindings and issues this run's next ACK token.
func (g *WorkerGroup) acceptReport(
	ctx chasm.MutableContext,
	heartbeat *workflowservice.RecordWorkerHeartbeatRequest,
	mutations []set.Mutation[string],
	runID string,
) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
	for i, worker := range heartbeat.GetWorkerHeartbeat() {
		if err := g.applyActivityBindings(ctx, worker.GetWorkerInstanceKey(), mutations[i]); err != nil {
			return nil, err
		}
	}
	g.AckSequence++
	token, err := ackToken{runID: runID, sequence: g.AckSequence}.encode()
	if err != nil {
		return nil, err
	}
	return &workflowservice.RecordWorkerHeartbeatResponse{
		Status:   enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED,
		AckToken: token,
	}, nil
}

// ackToken identifies an accepted report: the run that accepted it and its sequence number in that run.
type ackToken struct {
	runID    string
	sequence int64
}

// decodeAckToken decodes the SDK's last ACK token. An empty token means the SDK has no ACK yet, so its report holds
// every change since the run started: sequence 0 of this run.
func decodeAckToken(data []byte, runID string) (ackToken, error) {
	if len(data) == 0 {
		return ackToken{runID: runID}, nil
	}
	var token workerstatepb.HeartbeatAckToken
	if err := proto.Unmarshal(data, &token); err != nil {
		return ackToken{}, serviceerror.NewInvalidArgument("malformed heartbeat ACK token")
	}
	return ackToken{runID: token.GetRunId(), sequence: token.GetSequence()}, nil
}

func (t ackToken) encode() ([]byte, error) {
	return proto.Marshal(&workerstatepb.HeartbeatAckToken{RunId: t.runID, Sequence: t.sequence})
}

// ackTokenOrder says how the SDK's token relates to the latest token of the same run.
type ackTokenOrder int

const (
	ackTokenBehind ackTokenOrder = iota
	ackTokenCurrent
	ackTokenAhead
)

func compareAckTokens(sdk, latest ackToken) ackTokenOrder {
	switch {
	case sdk.sequence < latest.sequence:
		return ackTokenBehind
	case sdk.sequence == latest.sequence:
		return ackTokenCurrent
	default:
		return ackTokenAhead
	}
}

func validateHeartbeat(heartbeat *workflowservice.RecordWorkerHeartbeatRequest) error {
	if heartbeat.GetHeartbeatTimeout().AsDuration() < 0 {
		return serviceerror.NewInvalidArgument("negative worker heartbeat timeouts are not supported")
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
// whole request.
func activityBindingMutations(heartbeats []*workerpb.WorkerHeartbeat) ([]set.Mutation[string], error) {
	mutations := make([]set.Mutation[string], len(heartbeats))
	for i, heartbeat := range heartbeats {
		mutation, err := activityBindingMutation(heartbeat)
		if err != nil {
			return nil, err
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

// createRescheduleBatches moves eligible bindings into durable reschedule batches as the group closes.
// Each batch holds tokens for one History shard, so its request goes to a single shard.
func (g *WorkerGroup) createRescheduleBatches(ctx chasm.MutableContext, numShards int32) error {
	namespaceID := ctx.ExecutionKey().NamespaceID
	serializer := tasktoken.NewSerializer()
	tokensByShard := make(map[int32][]rescheduleToken)
	for _, field := range g.ActivitiesPerWorker {
		bindings, err := field.Get(ctx).Read(ctx)
		if err != nil {
			return err
		}
		for _, binding := range bindings {
			// History rejects a batch with any token it can't use.
			token, err := serializer.DeserializeRescheduleActivityTaskToken(namespaceID, []byte(binding))
			if err != nil {
				continue
			}
			businessID := tasktoken.BusinessID(token)
			shardID := common.WorkflowIDToHistoryShard(namespaceID, businessID, numShards)
			tokensByShard[shardID] = append(tokensByShard[shardID], rescheduleToken{
				businessID: businessID,
				token:      token,
				data:       []byte(binding),
			})
		}
	}
	// After expiry the batches own rescheduling. Release the source nodes in this transaction.
	g.ActivitiesPerWorker = nil
	if len(tokensByShard) == 0 {
		return nil
	}
	g.RescheduleBatches = make(chasm.Map[int, *rescheduleBatch])
	for _, shardID := range slices.Sorted(maps.Keys(tokensByShard)) {
		tokens := tokensByShard[shardID]
		slices.SortFunc(tokens, compareRescheduleTokens)
		tokens = slices.CompactFunc(tokens, func(a, b rescheduleToken) bool { return bytes.Equal(a.data, b.data) })
		for chunk := range slices.Chunk(tokens, tasktoken.MaxRescheduleActivityTaskTokens) {
			data := make([][]byte, len(chunk))
			for i, token := range chunk {
				data[i] = token.data
			}
			batch := &rescheduleBatch{State: &workerstatepb.RescheduleBatchState{ShardId: shardID, TaskTokens: data}}
			g.RescheduleBatches[len(g.RescheduleBatches)] = chasm.NewComponentField(ctx, batch)
			ctx.AddTask(batch, chasm.TaskAttributes{}, &workerstatepb.RescheduleBatchTask{})
		}
	}
	return nil
}

// rescheduleToken is an activity task token to reschedule, with the fields it is sorted by.
type rescheduleToken struct {
	businessID string
	token      *tokenspb.Task
	data       []byte
}

// compareRescheduleTokens orders tokens by workflow ID, run ID and activity ID, so that a batch holds each workflow's
// tokens together and History can reschedule them in one update. Standalone activities sort by their business ID.
// Identical tokens end up next to each other.
func compareRescheduleTokens(a, b rescheduleToken) int {
	return cmp.Or(
		strings.Compare(a.businessID, b.businessID),
		strings.Compare(a.token.GetRunId(), b.token.GetRunId()),
		strings.Compare(a.token.GetActivityId(), b.token.GetActivityId()),
		bytes.Compare(a.data, b.data),
	)
}

// rescheduleBatch is detached so that its task can run after the WorkerGroup closes.
type rescheduleBatch struct {
	chasm.UnimplementedComponent
	State *workerstatepb.RescheduleBatchState
}

func (b *rescheduleBatch) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if len(b.State.GetTaskTokens()) == 0 {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (b *rescheduleBatch) loadTokens(_ chasm.Context, _ chasm.NoValue) (*workerstatepb.RescheduleBatchState, error) {
	return common.CloneProto(b.State), nil
}

func (b *rescheduleBatch) complete(_ chasm.MutableContext, _ chasm.NoValue) (chasm.NoValue, error) {
	b.State = &workerstatepb.RescheduleBatchState{}
	return nil, nil
}

// retain keeps only the tokens that History could not reschedule, so that the next attempt retries just those.
func (b *rescheduleBatch) retain(_ chasm.MutableContext, failedTokens [][]byte) (chasm.NoValue, error) {
	b.State.TaskTokens = failedTokens
	return nil, nil
}
