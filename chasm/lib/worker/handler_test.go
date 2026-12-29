package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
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
	// The handler's minimum heartbeat timeout, one minute, is the lease.
	deadline := timeSource.Now().Add(time.Minute)

	timeSource.Advance(30 * time.Second)
	protorequire.ProtoEqual(t, third, send(3, first.GetAckToken(), addB, removeB, removeA, addA))
	timeSource.Advance(5 * time.Second)
	protorequire.ProtoEqual(t, &workflowservice.RecordWorkerHeartbeatResponse{}, send(2, first.GetAckToken(), addB))

	groupKey := chasm.ExecutionKey{NamespaceID: request.GetNamespaceId(), BusinessID: request.GetWorkerGroupingKey()}
	ref := chasm.NewComponentRef[*WorkerGroup](groupKey)
	readBindings := func() []string {
		t.Helper()
		tokens, err := chasm.ReadComponent(ctx, ref, func(g *WorkerGroup, ctx chasm.Context, _ chasm.NoValue) ([]string, error) {
			return g.ActivitiesPerWorker["worker"].Get(ctx).Read(ctx)
		}, nil)
		require.NoError(t, err)
		return tokens
	}
	require.Equal(t, []string{"a"}, readBindings())

	// The exact retry renewed the lease. A stale version received afterwards must not extend it.
	old := readHeartbeatGroup(ctx, t, groupKey)
	timeSource.Update(deadline)
	_, err := engine.FirePureTasks(ref, timeSource.Now())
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

func reportBindings(heartbeat *workerpb.WorkerHeartbeat, bindings ...*workerpb.TaskBinding) {
	heartbeat.ActivityInfo = nil
	if len(bindings) == 0 {
		return
	}
	heartbeat.ActivityInfo = &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
		Delta: &workerpb.TaskBindingDelta{Bindings: bindings},
	}}
}

func TestRecordHeartbeatHandlerAppliesActivityBindings(t *testing.T) {
	t.Parallel()
	b := newBindingTester(t)

	require.NoError(t, b.send(workerHeartbeat("worker-1", addBinding("a"), addBinding("b"))))
	require.ElementsMatch(t, []string{"a", "b"}, b.read("worker-1"))

	// Workers are independent. A worker that ends up with no activities gets no set.
	require.NoError(t, b.send(workerHeartbeat("worker-2", addBinding("a"), removeBinding("a"))))
	require.Empty(t, b.read("worker-2"))
	require.ElementsMatch(t, []string{"a", "b"}, b.read("worker-1"))

	require.NoError(t, b.send(workerHeartbeat("worker-1", removeBinding("a"), addBinding("c"))))
	require.ElementsMatch(t, []string{"b", "c"}, b.read("worker-1"))

	// A binding without a worker key or task token is rejected.
	require.ErrorAs(t, b.send(workerHeartbeat("", addBinding("d"))), new(*serviceerror.InvalidArgument))
	require.ErrorAs(t, b.send(workerHeartbeat("worker-1", addBinding(""))), new(*serviceerror.InvalidArgument))
	require.ElementsMatch(t, []string{"b", "c"}, b.read("worker-1"))
}

func TestRecordHeartbeatHandlerAppliesLastOperationOnEachToken(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		bindings []*workerpb.TaskBinding
		want     []string
	}{
		{name: "add then remove", bindings: []*workerpb.TaskBinding{addBinding("t"), removeBinding("t")}, want: []string{"other"}},
		{name: "remove then add", bindings: []*workerpb.TaskBinding{removeBinding("t"), addBinding("t")}, want: []string{"other", "t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newBindingTester(t)
			require.NoError(t, b.send(workerHeartbeat("worker", addBinding("other"))))

			require.NoError(t, b.send(workerHeartbeat("worker", tc.bindings...)))
			require.ElementsMatch(t, tc.want, b.read("worker"))
		})
	}
}

func TestRecordHeartbeatHandlerAppliesEveryWorkerInRequest(t *testing.T) {
	t.Parallel()
	b := newBindingTester(t)

	require.NoError(t, b.send(
		workerHeartbeat("worker-1", addBinding("a")),
		workerHeartbeat("worker-2", addBinding("b"), addBinding("c")),
	))
	require.ElementsMatch(t, []string{"a"}, b.read("worker-1"))
	require.ElementsMatch(t, []string{"b", "c"}, b.read("worker-2"))
}

func TestRecordHeartbeatHandlerRejectsWholeRequest(t *testing.T) {
	t.Parallel()
	b := newBindingTester(t)
	require.NoError(t, b.send(workerHeartbeat("worker-1", addBinding("a"))))

	// worker-1's change is valid and comes first, but worker-2's bad binding fails the whole request.
	err := b.send(
		workerHeartbeat("worker-1", addBinding("b")),
		workerHeartbeat("worker-2", addBinding("")),
	)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))

	require.ElementsMatch(t, []string{"a"}, b.read("worker-1"))
	require.Empty(t, b.read("worker-2"))
}

// bindingTester sends heartbeats with activity bindings to one worker group and reads back each worker's set.
type bindingTester struct {
	t       *testing.T
	h       *handler
	ctx     context.Context
	version int64
}

func newBindingTester(t *testing.T) *bindingTester {
	t.Helper()
	h, ctx, _, _ := newHeartbeatTestHandler(t)
	return &bindingTester{t: t, h: h, ctx: ctx}
}

// send records one heartbeat request carrying the given workers' heartbeats, with the next version.
func (b *bindingTester) send(heartbeats ...*workerpb.WorkerHeartbeat) error {
	b.t.Helper()
	b.version++
	request := newGroupHeartbeatRequest("group")
	request.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: b.version}
	request.FrontendRequest.WorkerHeartbeat = heartbeats
	_, err := b.h.RecordHeartbeat(b.ctx, request)
	return err
}

// read returns the task tokens stored for worker, or nil if it has no set.
func (b *bindingTester) read(worker string) []string {
	b.t.Helper()
	ref := chasm.NewComponentRef[*WorkerGroup](chasm.ExecutionKey{NamespaceID: "namespace-id", BusinessID: "group"})
	tokens, err := chasm.ReadComponent(b.ctx, ref, func(g *WorkerGroup, ctx chasm.Context, _ chasm.NoValue) ([]string, error) {
		activities, ok := g.ActivitiesPerWorker[worker]
		if !ok {
			return nil, nil
		}
		return activities.Get(ctx).Read(ctx)
	}, nil)
	require.NoError(b.t, err)
	return tokens
}

func workerHeartbeat(worker string, bindings ...*workerpb.TaskBinding) *workerpb.WorkerHeartbeat {
	return &workerpb.WorkerHeartbeat{
		WorkerInstanceKey: worker,
		ActivityInfo: &workerpb.WorkerActivityInfo{
			Report: &workerpb.WorkerActivityInfo_Delta{Delta: &workerpb.TaskBindingDelta{Bindings: bindings}},
		},
	}
}

func addBinding(token string) *workerpb.TaskBinding {
	return &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte(token)}
}

func removeBinding(token string) *workerpb.TaskBinding {
	return &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_REMOVE, TaskToken: []byte(token)}
}

func newHeartbeatTestHandler(t *testing.T) (*handler, context.Context, *chasmtest.Engine, *clock.EventTimeSource) {
	t.Helper()
	h := newHandler()
	config := &Config{
		MinHeartbeatTimeout: dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Minute),
		GroupRetention:      dynamicconfig.GetDurationPropertyFnFilteredByNamespace(24 * time.Hour),
	}
	registry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(set.NewNilLibrary()))
	require.NoError(t, registry.Register(newLibrary(h, config)))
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
