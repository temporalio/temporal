package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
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

func TestRecordHeartbeatLeaseDuration(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0).UTC()
	for _, tc := range []struct {
		name    string
		timeout *durationpb.Duration
		lease   time.Duration
	}{
		{name: "unset uses the minimum", lease: time.Minute},
		{name: "shorter than the minimum", timeout: durationpb.New(30 * time.Second), lease: time.Minute},
		{name: "longer than the minimum", timeout: durationpb.New(5 * time.Minute), lease: 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
				HandleNow: func(chasm.Component) time.Time { return now },
			}}
			configureHeartbeatContext(t, ctx)
			req := newGroupHeartbeatRequest("group", "worker")
			req.FrontendRequest.HeartbeatTimeout = tc.timeout
			_, err := newWorkerGroup().recordHeartbeat(ctx, req)
			require.NoError(t, err)
			require.Equal(t, now.Add(tc.lease), ctx.Tasks[0].Attributes.ScheduledTime)
		})
	}
}

func TestRecordHeartbeatOlderVersionKeepsLease(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	configureHeartbeatContext(t, ctx)
	group := newWorkerGroup()
	record := func(version int64) {
		t.Helper()
		req := newGroupHeartbeatRequest("group", "worker")
		req.FrontendRequest.Version = &workerpb.HeartbeatVersion{CurrentVersion: version}
		_, err := group.recordHeartbeat(ctx, req)
		require.NoError(t, err)
	}

	record(2)
	require.Len(t, ctx.Tasks, 1)
	record(1)
	require.Len(t, ctx.Tasks, 1)
	// An exact retry still renews the lease.
	record(2)
	require.Len(t, ctx.Tasks, 2)
}

func TestRecordHeartbeatRejectsNegativeTimeout(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	configureHeartbeatContext(t, ctx)
	req := newGroupHeartbeatRequest("group", "worker")
	req.FrontendRequest.HeartbeatTimeout = durationpb.New(-time.Second)
	_, err := newWorkerGroup().recordHeartbeat(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
}

func configureHeartbeatContext(t *testing.T, ctx *chasm.MockMutableContext) {
	t.Helper()
	const namespaceName = "test-namespace"
	ctx.HandleNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: namespaceName}, nil, "active")
	}
	config := &Config{
		MinHeartbeatTimeout: func(ns string) time.Duration {
			require.Equal(t, namespaceName, ns)
			return time.Minute
		},
	}
	ctx.GoCtx = context.WithValue(context.Background(), configContextKey{}, config)
}
