package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protorequire"
)

// TestRecordHeartbeat verifies the initial lease and renewal using CHASM time.
func TestRecordHeartbeat(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0).UTC()
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
		HandleNow: func(chasm.Component) time.Time { return now },
	}}
	configureHeartbeatContext(t, ctx)
	group := newWorkerGroup()
	_, err := group.recordHeartbeat(ctx, &workerstatepb.RecordHeartbeatRequest{})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, &workerstatepb.WorkerGroupState{
		Status: workerstatepb.WORKER_GROUP_STATUS_ACTIVE,
	}, group.WorkerGroupState)
	require.Equal(t, []chasm.MockTask{{
		Component:  group,
		Attributes: chasm.TaskAttributes{ScheduledTime: now.Add(time.Minute)},
		Payload:    &workerstatepb.LeaseExpiryTask{},
	}}, ctx.Tasks)

	// A later heartbeat extends the lease and schedules expiry at the new deadline.
	now = now.Add(30 * time.Second)
	_, err = group.recordHeartbeat(ctx, &workerstatepb.RecordHeartbeatRequest{})
	require.NoError(t, err)
	require.Len(t, ctx.Tasks, 2)
	require.Same(t, group, ctx.Tasks[1].Component)
	require.Equal(t, now.Add(time.Minute), ctx.Tasks[1].Attributes.ScheduledTime)
}

func TestRecordHeartbeatInactiveGroup(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	configureHeartbeatContext(t, ctx)
	group := newWorkerGroup()
	_, err := group.recordHeartbeat(ctx, &workerstatepb.RecordHeartbeatRequest{})
	require.NoError(t, err)
	_, err = group.Terminate(ctx, chasm.TerminateComponentRequest{})
	require.NoError(t, err)
	before := common.CloneProto(group.WorkerGroupState)

	// A heartbeat cannot reopen the current run after it closes.
	_, err = group.recordHeartbeat(ctx, &workerstatepb.RecordHeartbeatRequest{})
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
	protorequire.ProtoEqual(t, before, group.WorkerGroupState)
	require.Len(t, ctx.Tasks, 1)
}

func TestRecordHeartbeatAfterReload(t *testing.T) {
	t.Parallel()
	tree := newTestTree(t)
	heartbeatContext := &chasm.MockMutableContext{}
	configureHeartbeatContext(t, heartbeatContext)
	tree.backend.HandleGetNamespaceEntry = heartbeatContext.HandleNamespaceEntry

	request := newGroupHeartbeatRequest("group", "worker")
	request.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: 1}
	reportBindings(request.FrontendRequest.WorkerHeartbeat[0], &workerpb.TaskBinding{
		Operation: workerpb.TaskBinding_OPERATION_ADD,
		TaskToken: []byte{0xff, 0x00},
	})
	record := func() *workflowservice.RecordWorkerHeartbeatResponse {
		t.Helper()
		ctx := chasm.NewMutableContext(heartbeatContext.GoCtx, tree.root)
		component, err := tree.root.Component(ctx, chasm.ComponentRef{})
		require.NoError(t, err)
		response, err := component.(*WorkerGroup).recordHeartbeat(ctx, request)
		require.NoError(t, err)
		tree.closeTransaction()
		return response
	}

	first := record()
	require.NotEmpty(t, first.GetAckToken())
	tree.reload()
	protorequire.ProtoEqual(t, first, record())
	require.Equal(t, map[string][]string{"worker": {"\xff\x00"}}, tree.read())
}

func TestReplicatedNamespaceHeartbeatOnlyRenewsLease(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
		HandleNow: func(chasm.Component) time.Time { return time.Unix(1000, 0) },
	}}
	configureHeartbeatContext(t, ctx)
	ctx.HandleNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "test-namespace"}, nil,
			&persistencespb.NamespaceReplicationConfig{ActiveClusterName: "one", Clusters: []string{"one", "two"}}, 1)
	}
	g := newWorkerGroup()
	req := newGroupHeartbeatRequest("group", "worker")
	req.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: 1}
	reportBindings(req.FrontendRequest.WorkerHeartbeat[0], &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte("a")})
	response, err := g.recordHeartbeat(ctx, req)
	require.NoError(t, err)
	require.Empty(t, response.GetAckToken())
	require.Empty(t, g.ActivitySets)
	require.Len(t, ctx.Tasks, 1)
}

func TestWorkerBindingByteLimit(t *testing.T) {
	t.Parallel()
	tree := newTestTree(t)
	heartbeatContext := &chasm.MockMutableContext{}
	configureHeartbeatContext(t, heartbeatContext)
	tree.backend.HandleGetNamespaceEntry = heartbeatContext.HandleNamespaceEntry
	config := heartbeatContext.GoCtx.Value(configContextKey{}).(*Config)
	config.MaxBindingBytesPerWorker = func(string) int { return 4 }
	ctx := chasm.NewMutableContext(heartbeatContext.GoCtx, tree.root)
	component, err := tree.root.Component(ctx, chasm.ComponentRef{})
	require.NoError(t, err)
	req := newGroupHeartbeatRequest("group", "worker")
	req.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: 1}
	reportBindings(req.FrontendRequest.WorkerHeartbeat[0], &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte("abc")})
	response, err := component.(*WorkerGroup).recordHeartbeat(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	require.Nil(t, response)
	require.Zero(t, component.(*WorkerGroup).GetAcceptedHeartbeatVersion())
}

func configureHeartbeatContext(t *testing.T, ctx *chasm.MockMutableContext) {
	t.Helper()
	const namespaceName = "test-namespace"
	ctx.HandleNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: namespaceName}, nil, "active")
	}
	config := &Config{
		MaxBindingBytesPerWorker: func(string) int { return 1 << 20 },
		MinHeartbeatTimeout: func(ns string) time.Duration {
			require.Equal(t, namespaceName, ns)
			return time.Minute
		},
	}
	ctx.GoCtx = context.WithValue(context.Background(), configContextKey{}, config)
}
