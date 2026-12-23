// Package worker tracks liveness for workers that share a lease.
// Workers with the same worker_grouping_key share a lease under one WorkerGroup.
package worker

import (
	"bytes"
	"cmp"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"slices"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	libraryName        = "worker"
	groupComponentName = "group"
)

var (
	Archetype                       = chasm.FullyQualifiedName(libraryName, groupComponentName)
	ArchetypeID                     = chasm.GenerateTypeID(Archetype)
	_           chasm.RootComponent = (*WorkerGroup)(nil)
)

// WorkerGroup is a CHASM root whose Business ID is the SDK's worker grouping key.
// All workers in the group share one lease.
type WorkerGroup struct {
	chasm.UnimplementedComponent
	*workerstatepb.WorkerGroupState

	// ActivitySets stores each worker's activity task tokens by worker instance key.
	ActivitySets chasm.Map[string, set.Set[string]]

	// RecoveryBatches is keyed by batch index within the expired run.
	RecoveryBatches chasm.Map[int, *recoveryBatch]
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

// recordHeartbeat updates bindings, acknowledgment state, and the shared lease in one transaction.
func (g *WorkerGroup) recordHeartbeat(
	ctx chasm.MutableContext,
	req *workerstatepb.RecordHeartbeatRequest,
) (*workflowservice.RecordWorkerHeartbeatResponse, error) {
	heartbeat := req.GetFrontendRequest()
	version := heartbeat.GetVersion()
	response := &workflowservice.RecordWorkerHeartbeatResponse{}
	ns := ctx.NamespaceEntry()
	config := configFromContext(ctx)
	leaseDuration := config.MinHeartbeatTimeout(ns.Name().String())
	if timeout := heartbeat.GetHeartbeatTimeout(); timeout != nil {
		if err := timeout.CheckValid(); err != nil {
			return nil, serviceerror.NewInvalidArgument("invalid worker heartbeat timeout")
		}
		if requested := timeout.AsDuration(); requested < 0 {
			leaseDuration = requested
		} else {
			leaseDuration = max(leaseDuration, requested)
		}
	}

	singleCluster := ns.ReplicationPolicy() != namespace.ReplicationPolicyMultiCluster
	currentVersion := version.GetCurrentVersion()
	if singleCluster && version != nil {
		if currentVersion <= 0 {
			return nil, serviceerror.NewInvalidArgument("heartbeat version must be positive")
		}
		if replay, ok := heartbeatReplay(g.WorkerGroupState, currentVersion); ok {
			if replay.GetStatus() == enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED && leaseDuration >= 0 {
				// A lost response can cause exact retries for longer than the lease.
				return replay, transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{leaseDuration: leaseDuration})
			}
			return replay, nil
		}
		if lastAck := version.GetLastAckToken(); len(lastAck) != 0 && !g.validHeartbeatAckToken(lastAck) {
			return nil, serviceerror.NewFailedPrecondition("heartbeat acknowledgment does not match this worker group")
		}
	}

	if leaseDuration < 0 {
		// Close without triggering lease-expiry recovery. Fence delayed reports,
		// but do not acknowledge activity changes made while tracking is disabled.
		g.Status = workerstatepb.WORKER_GROUP_STATUS_INACTIVE
		g.LeaseDisabled = true
		g.ActivitySets = nil
		g.AcceptedHeartbeatVersion = max(g.GetAcceptedHeartbeatVersion(), currentVersion)
		g.HeartbeatAckToken = nil
		return response, nil
	}
	if err := transitionActiveHeartbeat.Apply(g, ctx, eventHeartbeatReceived{leaseDuration: leaseDuration}); err != nil {
		return nil, err
	}
	if !singleCluster {
		return response, nil
	}
	mutations, err := activityBindingMutations(heartbeat.GetWorkerHeartbeat())
	if err != nil {
		return nil, err
	}
	if version == nil && len(mutations) != 0 {
		return nil, serviceerror.NewInvalidArgument("activity bindings require a heartbeat version")
	}
	if err := g.applyActivityBindings(ctx, mutations); err != nil {
		return nil, err
	}
	if err := g.checkBindingSizes(ctx, mutations, config.MaxBindingBytesPerWorker(ns.Name().String())); err != nil {
		return nil, err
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

// Only workers touched by this report can have grown.
func (g *WorkerGroup) checkBindingSizes(ctx chasm.Context, mutations map[string]set.Mutation[string], limit int) error {
	for key := range mutations {
		field, exists := g.ActivitySets[key]
		if !exists {
			continue
		}
		keys, err := field.Get(ctx).Read(ctx)
		if err != nil {
			return err
		}
		var size int
		for _, token := range keys {
			size += protowire.SizeTag(1) + protowire.SizeBytes(len(token))
		}
		if size > limit {
			return serviceerror.NewResourceExhaustedf(enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_STORAGE_LIMIT,
				"activity bindings for one worker (%d bytes) exceed the %d-byte limit", size, limit)
		}
	}
	return nil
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

func activityBindingMutations(heartbeats []*workerpb.WorkerHeartbeat) (map[string]set.Mutation[string], error) {
	lastOperation := make(map[string]map[string]workerpb.TaskBinding_Operation)
	for _, heartbeat := range heartbeats {
		workerKey := heartbeat.GetWorkerInstanceKey()
		for _, binding := range heartbeat.GetActivityInfo().GetDelta().GetBindings() {
			operation := binding.GetOperation()
			if operation != workerpb.TaskBinding_OPERATION_ADD && operation != workerpb.TaskBinding_OPERATION_REMOVE {
				continue
			}
			token := binding.GetTaskToken()
			if workerKey == "" || len(token) == 0 {
				return nil, serviceerror.NewInvalidArgument("activity binding requires a worker instance key and task token")
			}
			operations, ok := lastOperation[workerKey]
			if !ok {
				operations = make(map[string]workerpb.TaskBinding_Operation)
				lastOperation[workerKey] = operations
			}
			operations[string(token)] = operation
		}
	}
	byWorker := make(map[string]set.Mutation[string], len(lastOperation))
	for workerKey, operations := range lastOperation {
		// Put each token in exactly one list so the set's remove-wins rule preserves the last operation.
		var mutation set.Mutation[string]
		for token, operation := range operations {
			if operation == workerpb.TaskBinding_OPERATION_ADD {
				mutation.Add = append(mutation.Add, token)
			} else {
				mutation.Remove = append(mutation.Remove, token)
			}
		}
		byWorker[workerKey] = mutation
	}
	return byWorker, nil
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
		field, ok := g.ActivitySets[workerKey]
		if !ok {
			if len(mutation.Add) == 0 {
				continue
			}
			if g.ActivitySets == nil {
				g.ActivitySets = make(chasm.Map[string, set.Set[string]])
			}
			field = chasm.NewComponentField(ctx, set.New[string]())
			g.ActivitySets[workerKey] = field
		}
		if err := field.Get(ctx).Update(ctx, mutation); err != nil {
			return err
		}
	}
	return nil
}

// scheduleActivityRecovery moves eligible bindings into durable recovery batches as the group closes.
// Each batch holds tokens for one History shard, so its request goes to a single shard.
func (g *WorkerGroup) scheduleActivityRecovery(ctx chasm.MutableContext, numShards int32) error {
	namespaceID := ctx.ExecutionKey().NamespaceID
	serializer := tasktoken.NewSerializer()
	tokensByShard := make(map[int32][]recoveryToken)
	for _, field := range g.ActivitySets {
		bindings, err := field.Get(ctx).Read(ctx)
		if err != nil {
			return err
		}
		for _, binding := range bindings {
			// History rejects a batch with any token it can't use.
			token, err := serializer.DeserializeForceRescheduleActivityToken(namespaceID, []byte(binding))
			if err != nil {
				continue
			}
			businessID := tasktoken.BusinessID(token)
			shardID := common.WorkflowIDToHistoryShard(namespaceID, businessID, numShards)
			tokensByShard[shardID] = append(tokensByShard[shardID], recoveryToken{
				businessID: businessID,
				token:      token,
				data:       []byte(binding),
			})
		}
	}
	// After expiry the batches own recovery. Release the source nodes in this transaction.
	g.ActivitySets = nil
	if len(tokensByShard) == 0 {
		return nil
	}
	g.RecoveryBatches = make(chasm.Map[int, *recoveryBatch])
	for _, shardID := range slices.Sorted(maps.Keys(tokensByShard)) {
		tokens := tokensByShard[shardID]
		slices.SortFunc(tokens, compareRecoveryTokens)
		tokens = slices.CompactFunc(tokens, func(a, b recoveryToken) bool { return bytes.Equal(a.data, b.data) })
		for chunk := range slices.Chunk(tokens, tasktoken.MaxForceRescheduleActivityTokens) {
			data := make([][]byte, len(chunk))
			for i, token := range chunk {
				data[i] = token.data
			}
			batch := &recoveryBatch{State: &workerstatepb.RecoveryBatchState{ShardId: shardID, TaskTokens: data}}
			g.RecoveryBatches[len(g.RecoveryBatches)] = chasm.NewComponentField(ctx, batch)
			ctx.AddTask(batch, chasm.TaskAttributes{}, &workerstatepb.RecoverActivitiesTask{})
		}
	}
	return nil
}

// recoveryToken is an activity task token to recover, with the fields it is sorted by.
type recoveryToken struct {
	businessID string
	token      *tokenspb.Task
	data       []byte
}

// compareRecoveryTokens orders tokens by workflow ID, run ID and activity ID, so that a batch holds each workflow's
// tokens together and History can fail them in one update. Standalone activities sort by their business ID.
// Identical tokens end up next to each other.
func compareRecoveryTokens(a, b recoveryToken) int {
	return cmp.Or(
		strings.Compare(a.businessID, b.businessID),
		strings.Compare(a.token.GetRunId(), b.token.GetRunId()),
		strings.Compare(a.token.GetActivityId(), b.token.GetActivityId()),
		bytes.Compare(a.data, b.data),
	)
}

// recoveryBatch is detached so that its task can run after the WorkerGroup closes.
type recoveryBatch struct {
	chasm.UnimplementedComponent
	State *workerstatepb.RecoveryBatchState
}

func (b *recoveryBatch) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if len(b.State.GetTaskTokens()) == 0 {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (b *recoveryBatch) loadTokens(_ chasm.Context, _ chasm.NoValue) (*workerstatepb.RecoveryBatchState, error) {
	return common.CloneProto(b.State), nil
}

func (b *recoveryBatch) complete(_ chasm.MutableContext, _ chasm.NoValue) (chasm.NoValue, error) {
	b.State = &workerstatepb.RecoveryBatchState{}
	return nil, nil
}

// retain keeps only the tokens that History could not reschedule, so that the next attempt retries just those.
func (b *recoveryBatch) retain(_ chasm.MutableContext, failedTokens [][]byte) (chasm.NoValue, error) {
	b.State.TaskTokens = failedTokens
	return nil, nil
}
