package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	"go.temporal.io/server/chasm/lib/set"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestRecordHeartbeatHandlerRenewal verifies that workers sharing a grouping key
// renew one lease without extending another group's lease.
func TestRecordHeartbeatHandlerRenewal(t *testing.T) {
	t.Parallel()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "first-worker", "second-worker")
	_, err := h.RecordHeartbeat(ctx, request)
	require.NoError(t, err)
	group := readHeartbeatGroup(ctx, t, chasm.ExecutionKey{NamespaceID: request.NamespaceId, BusinessID: "group"})
	require.Equal(t, chasm.LifecycleStateRunning, group.state)

	// A different grouping key has its own lease, even in the same namespace.
	_, err = h.RecordHeartbeat(ctx, newGroupHeartbeatRequest("other-group", "other-worker"))
	require.NoError(t, err)
	otherKey := chasm.ExecutionKey{NamespaceID: request.NamespaceId, BusinessID: "other-group"}
	other := readHeartbeatGroup(ctx, t, otherKey)
	require.NotSame(t, group.component, other.component)

	// A heartbeat from one member renews the group's existing run.
	initialDeadline := timeSource.Now().Add(time.Minute)
	timeSource.Advance(30 * time.Second)
	_, err = h.RecordHeartbeat(ctx, newGroupHeartbeatRequest("group", "first-worker"))
	require.NoError(t, err)
	current := readHeartbeatGroup(ctx, t, chasm.ExecutionKey{NamespaceID: request.NamespaceId, BusinessID: "group"})
	require.Same(t, group.component, current.component)

	// The original deadline closes only the group that did not receive a renewal.
	timeSource.Update(initialDeadline)
	_, err = engine.FirePureTasks(chasm.NewComponentRef[*WorkerGroup](group.key), timeSource.Now())
	require.NoError(t, err)
	current = readHeartbeatGroup(ctx, t, group.key)
	require.Equal(t, chasm.LifecycleStateRunning, current.state)
	_, err = engine.FirePureTasks(chasm.NewComponentRef[*WorkerGroup](other.key), timeSource.Now())
	require.NoError(t, err)
	other = readHeartbeatGroup(ctx, t, other.key)
	require.Equal(t, chasm.LifecycleStateCompleted, other.state)

	// Without another heartbeat, the renewed lease expires at its new deadline.
	timeSource.Advance(30 * time.Second)
	_, err = engine.FirePureTasks(chasm.NewComponentRef[*WorkerGroup](group.key), timeSource.Now())
	require.NoError(t, err)
	current = readHeartbeatGroup(ctx, t, group.key)
	require.Equal(t, chasm.LifecycleStateCompleted, current.state)
}

// TestRecordHeartbeatHandlerReconnect verifies that a heartbeat after expiry
// starts a new run and leaves the expired run closed.
func TestRecordHeartbeatHandlerReconnect(t *testing.T) {
	t.Parallel()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "worker")
	_, err := h.RecordHeartbeat(ctx, request)
	require.NoError(t, err)
	groupKey := chasm.ExecutionKey{NamespaceID: request.NamespaceId, BusinessID: request.WorkerGroupingKey}
	old := readHeartbeatGroup(ctx, t, groupKey)

	// Stop heartbeats and execute the lease expiry task at its deadline.
	timeSource.Advance(time.Minute)
	_, err = engine.FirePureTasks(chasm.NewComponentRef[*WorkerGroup](old.key), timeSource.Now())
	require.NoError(t, err)
	expired := readHeartbeatGroup(ctx, t, old.key)
	require.Equal(t, chasm.LifecycleStateCompleted, expired.state)

	// The same grouping key and worker instance key can reconnect in a new run.
	_, err = h.RecordHeartbeat(ctx, request)
	require.NoError(t, err)
	current := readHeartbeatGroup(ctx, t, groupKey)
	require.NotSame(t, old.component, current.component)
	require.Equal(t, chasm.LifecycleStateRunning, current.state)
	require.Equal(t, workerstatepb.WORKER_GROUP_STATUS_INACTIVE, old.component.Status)
}

func TestRecordHeartbeatHandlerVersionOrdering(t *testing.T) {
	t.Parallel()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "worker")
	request.FrontendRequest.HeartbeatTimeout = durationpb.New(10 * time.Minute)
	send := func(version int64, base []byte, bindings ...*workerpb.TaskBinding) *workflowservice.RecordWorkerHeartbeatResponse {
		t.Helper()
		request.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: version, LastAckToken: base}
		reportBindings(request.FrontendRequest.WorkerHeartbeat[0], bindings...)
		response, err := h.RecordHeartbeat(ctx, request)
		require.NoError(t, err)
		return response.GetFrontendResponse()
	}
	addA := &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte("a")}
	removeA := &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_REMOVE, TaskToken: []byte("a")}
	addB := &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte("b")}
	removeB := &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_REMOVE, TaskToken: []byte("b")}

	first := send(1, nil, addA)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, first.GetStatus())
	require.NotEmpty(t, first.GetAckToken())
	second := send(2, first.GetAckToken(), addB)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, second.GetStatus())

	// The second ACK was lost. The next report still uses the first ACK and repeats the add.
	third := send(3, first.GetAckToken(), addB, removeB, removeA, addA)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, third.GetStatus())
	require.NotEqual(t, second.GetAckToken(), third.GetAckToken())
	deadline := timeSource.Now().Add(10 * time.Minute)

	timeSource.Advance(30 * time.Second)
	protorequire.ProtoEqual(t, third, send(3, first.GetAckToken(), addB, removeB, removeA, addA))
	timeSource.Advance(5 * time.Second)
	protorequire.ProtoEqual(t, &workflowservice.RecordWorkerHeartbeatResponse{}, send(2, first.GetAckToken(), addB))

	groupKey := chasm.ExecutionKey{NamespaceID: request.GetNamespaceId(), BusinessID: request.GetWorkerGroupingKey()}
	ref := chasm.NewComponentRef[*WorkerGroup](groupKey)
	readBindings := func() []string {
		t.Helper()
		tokens, err := chasm.ReadComponent(ctx, ref, func(g *WorkerGroup, ctx chasm.Context, _ chasm.NoValue) ([]string, error) {
			return g.ActivitySets["worker"].Get(ctx).Read(ctx)
		}, nil)
		require.NoError(t, err)
		return tokens
	}
	require.Equal(t, []string{"a"}, readBindings())

	// The exact retry renewed the lease. A stale version received afterwards must not extend it.
	old := readHeartbeatGroup(ctx, t, groupKey)
	timeSource.Advance(30 * time.Second)
	_, err := engine.FirePureTasks(ref, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateRunning, readHeartbeatGroup(ctx, t, groupKey).state)
	timeSource.Update(deadline)
	_, err = engine.FirePureTasks(ref, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateRunning, readHeartbeatGroup(ctx, t, groupKey).state)
	timeSource.Advance(30 * time.Second)
	_, err = engine.FirePureTasks(ref, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateCompleted, readHeartbeatGroup(ctx, t, groupKey).state)

	// Replaying the last accepted version after expiry returns its ACK without opening a run.
	protorequire.ProtoEqual(t, third, send(3, first.GetAckToken(), addB, removeB, removeA, addA))
	require.Same(t, old.component, readHeartbeatGroup(ctx, t, groupKey).component)

	// The replacement accepts a previously issued ACK. Its first response is lost, so
	// the SDK retries the exact report with the same acknowledgment from the expired run.
	replacement := send(4, third.GetAckToken(), addB)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, replacement.GetStatus())
	protorequire.ProtoEqual(t, replacement, send(4, third.GetAckToken(), addB))
	require.NotSame(t, old.component, readHeartbeatGroup(ctx, t, groupKey).component)
	require.Equal(t, []string{"b"}, readBindings())

	metadata := send(5, replacement.GetAckToken())
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, metadata.GetStatus())
	require.NotEqual(t, replacement.GetAckToken(), metadata.GetAckToken())
	require.Equal(t, []string{"b"}, readBindings())
}

func TestRecordHeartbeatHandlerDisablesAndReenablesLease(t *testing.T) {
	t.Parallel()
	h, ctx, engine, timeSource := newHeartbeatTestHandler(t)
	request := newGroupHeartbeatRequest("group", "worker")
	send := func(version int64, token []byte, timeout time.Duration) *workflowservice.RecordWorkerHeartbeatResponse {
		t.Helper()
		request.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: version, LastAckToken: token}
		request.FrontendRequest.HeartbeatTimeout = durationpb.New(timeout)
		response, err := h.RecordHeartbeat(ctx, request)
		require.NoError(t, err)

		return response.GetFrontendResponse()
	}
	require.Empty(t, send(1, nil, -time.Second).GetAckToken())
	first := send(1, nil, time.Second)
	require.NotEmpty(t, first.GetAckToken())
	groupKey := chasm.ExecutionKey{NamespaceID: request.GetNamespaceId(), BusinessID: request.GetWorkerGroupingKey()}
	ref := chasm.NewComponentRef[*WorkerGroup](groupKey)

	// A positive override below the namespace minimum is clamped.
	timeSource.Advance(time.Second)
	_, err := engine.FirePureTasks(ref, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateRunning, readHeartbeatGroup(ctx, t, groupKey).state)

	reportBindings(request.FrontendRequest.WorkerHeartbeat[0], &workerpb.TaskBinding{
		Operation: workerpb.TaskBinding_OPERATION_ADD,
		TaskToken: []byte("a"),
	})
	require.Empty(t, send(2, first.GetAckToken(), -time.Second).GetAckToken())
	group := readHeartbeatGroup(ctx, t, groupKey)
	require.Equal(t, chasm.LifecycleStateCompleted, group.state)
	require.Empty(t, group.component.ActivitySets)
	require.Empty(t, send(2, first.GetAckToken(), -time.Second).GetAckToken())
	require.Empty(t, send(3, first.GetAckToken(), 0).GetAckToken())
	require.Same(t, group.component, readHeartbeatGroup(ctx, t, groupKey).component)
	// A report with no previously acknowledged baseline can start a fresh run.
	require.NotEmpty(t, send(3, nil, 0).GetAckToken())
	timeSource.Advance(time.Minute)
	_, err = engine.FirePureTasks(ref, timeSource.Now())
	require.NoError(t, err)
	require.Equal(t, chasm.LifecycleStateCompleted, readHeartbeatGroup(ctx, t, groupKey).state)
}

func reportBindings(heartbeat *workerpb.WorkerHeartbeat, bindings ...*workerpb.TaskBinding) {
	heartbeat.ActivityInfo = nil
	if len(bindings) == 0 {
		return
	}
	heartbeat.ActivityInfo = &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
		Delta: &workerpb.TaskBindingDelta{Bindings: bindings},
	}}
}

func newHeartbeatTestHandler(t *testing.T) (*handler, context.Context, *chasmtest.Engine, *clock.EventTimeSource) {
	t.Helper()
	h := newHandler()
	config := &Config{
		MaxBindingBytesPerWorker: func(string) int { return 1 << 20 },
		MinHeartbeatTimeout:      dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Minute),
		GroupRetention:           dynamicconfig.GetDurationPropertyFnFilteredByNamespace(24 * time.Hour),
		NumHistoryShards:         1,
	}
	registry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(set.NewNilLibrary()))
	require.NoError(t, registry.Register(newLibrary(h, config, nil)))
	timeSource := clock.NewEventTimeSource().Update(time.Unix(1000, 0).UTC())
	engine := chasmtest.NewEngine(t, registry,
		chasmtest.WithTimeSource(timeSource),
		chasmtest.WithNamespaceName("namespace-id", "namespace"),
	)
	return h, chasm.NewEngineContext(t.Context(), engine), engine, timeSource
}

func newGroupHeartbeatRequest(groupKey string, workerKeys ...string) *workerstatepb.RecordHeartbeatRequest {
	request := &workerstatepb.RecordHeartbeatRequest{
		NamespaceId:       "namespace-id",
		WorkerGroupingKey: groupKey,
		FrontendRequest:   &workflowservice.RecordWorkerHeartbeatRequest{Namespace: "namespace"},
	}
	for _, key := range workerKeys {
		request.FrontendRequest.WorkerHeartbeat = append(request.FrontendRequest.WorkerHeartbeat,
			&workerpb.WorkerHeartbeat{WorkerInstanceKey: key})
	}
	return request
}

type heartbeatGroupSnapshot struct {
	key       chasm.ExecutionKey
	state     chasm.LifecycleState
	component *WorkerGroup
}

func readHeartbeatGroup(ctx context.Context, t *testing.T, key chasm.ExecutionKey) heartbeatGroupSnapshot {
	t.Helper()
	ref := chasm.NewComponentRef[*WorkerGroup](key)
	group, err := chasm.ReadComponent(ctx, ref,
		func(group *WorkerGroup, ctx chasm.Context, _ any) (heartbeatGroupSnapshot, error) {
			return heartbeatGroupSnapshot{key: ctx.ExecutionKey(), state: group.LifecycleState(ctx), component: group}, nil
		}, nil)
	require.NoError(t, err)
	return group
}
