package taskqueue

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

func TestTaskQueueUserDataPollingInitialSnapshot(t *testing.T) {
	t.Parallel()
	h, ctx, req := newTestHandler(t)
	_, err := h.UpsertTaskQueueUserData(ctx, req)
	require.NoError(t, err)

	response, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
		NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, response.LongPollToken)
	ref, err := chasm.DeserializeComponentRef(response.LongPollToken)
	require.NoError(t, err)
	require.Equal(t, req.NamespaceId, ref.NamespaceID)
	require.Equal(t, req.TaskQueue, ref.BusinessID)
	storedRef := &persistencespb.ChasmComponentRef{}
	require.NoError(t, proto.Unmarshal(response.LongPollToken, storedRef))
	require.Equal(t, ArchetypeID, storedRef.GetArchetypeId())
	require.Empty(t, storedRef.GetComponentPath())
	response.LongPollToken = nil
	protorequire.ProtoEqual(t, readTestTaskQueueUserData(ctx, t, h, req), response)
}

func TestTaskQueueUserDataPollingExistingTaskQueueWithoutChild(t *testing.T) {
	t.Parallel()
	h, ctx, req := newTestHandler(t)
	started, err := chasm.StartExecution(ctx,
		chasm.ExecutionKey{NamespaceID: req.NamespaceId, BusinessID: req.TaskQueue},
		func(ctx chasm.MutableContext, _ chasm.NoValue) (*TaskQueue, error) {
			return NewTaskQueue(ctx), nil
		}, nil)
	require.NoError(t, err)
	pollRequest := &taskqueuepb.GetTaskQueueUserDataRequest{
		NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true,
	}
	response, err := h.GetTaskQueueUserData(ctx, pollRequest)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	require.Nil(t, response)

	req.ExpectedVersion = 0
	_, err = h.UpsertTaskQueueUserData(ctx, req)
	require.NoError(t, err)
	response, err = h.GetTaskQueueUserData(ctx, pollRequest)
	require.NoError(t, err)
	require.NotEmpty(t, response.LongPollToken)
	ref, err := chasm.DeserializeComponentRef(response.LongPollToken)
	require.NoError(t, err)
	require.Equal(t, started.ExecutionKey, ref.ExecutionKey)
}

func TestTaskQueueUserDataPollingWaitsForChange(t *testing.T) {
	t.Parallel()
	h, ctx, req := newTestHandler(t)
	_, err := h.UpsertTaskQueueUserData(ctx, req)
	require.NoError(t, err)
	initial, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
		NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, initial.LongPollToken)

	engine := chasm.NewMockEngine(gomock.NewController(t))
	engine.EXPECT().PollComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, ref chasm.ComponentRef, predicate func(chasm.Context, chasm.Component) (bool, error), _ ...chasm.TransitionOption) ([]byte, error) {
			evaluate := func() bool {
				matched, err := chasm.ReadComponent(ctx, ref,
					func(component *TaskQueue, chasmContext chasm.Context, _ struct{}) (bool, error) {
						return predicate(chasmContext, component)
					}, struct{}{})
				require.NoError(t, err)
				return matched
			}
			require.False(t, evaluate())
			req.ExpectedVersion = 1
			req.Clock.WallClock = 20
			_, err := h.UpsertTaskQueueUserData(ctx, req)
			require.NoError(t, err)
			require.True(t, evaluate())
			return initial.LongPollToken, nil
		},
	)
	response, err := h.GetTaskQueueUserData(chasm.NewEngineContext(ctx, engine), &taskqueuepb.GetTaskQueueUserDataRequest{
		NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true, LongPollToken: initial.LongPollToken,
	})
	require.NoError(t, err)
	require.NotEmpty(t, response.LongPollToken)
	require.NotEqual(t, initial.LongPollToken, response.LongPollToken)
	response.LongPollToken = nil
	protorequire.ProtoEqual(t, &taskqueuepb.GetTaskQueueUserDataResponse{
		Version: 2, PerType: req.PerType, Clock: req.Clock,
	}, response)
}

func TestTaskQueueUserDataPollingTimeoutAndCancellation(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"server timeout", "server timeout error", "caller cancellation", "caller deadline"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, ctx, req := newTestHandler(t)
			_, err := h.UpsertTaskQueueUserData(ctx, req)
			require.NoError(t, err)
			initial, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
				NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true,
			})
			require.NoError(t, err)
			require.NotEmpty(t, initial.LongPollToken)

			var cancel context.CancelFunc
			switch name {
			case "server timeout", "server timeout error":
				// The buffer expires the server context while the caller still has time left.
				ctx, cancel = context.WithTimeout(ctx, common.DefaultLongPollBuffer/2)
			case "caller cancellation":
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "caller deadline":
				ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
			default:
				t.Fatalf("unexpected test case %q", name)
			}
			defer cancel()
			if name == "server timeout error" {
				engine := chasm.NewMockEngine(gomock.NewController(t))
				engine.EXPECT().PollComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(pollCtx context.Context, _ chasm.ComponentRef, _ func(chasm.Context, chasm.Component) (bool, error), _ ...chasm.TransitionOption) ([]byte, error) {
						return nil, pollCtx.Err()
					},
				)
				ctx = chasm.NewEngineContext(ctx, engine)
			}
			response, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
				NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true, LongPollToken: initial.LongPollToken,
			})
			if name == "server timeout" || name == "server timeout error" {
				require.NoError(t, ctx.Err())
				require.NoError(t, err)
				protorequire.ProtoEqual(t, &taskqueuepb.GetTaskQueueUserDataResponse{}, response)
			} else {
				require.ErrorIs(t, err, ctx.Err())
				require.Nil(t, response)
			}
		})
	}
}

func TestTaskQueueUserDataPollingInvalidTokenAndTermination(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"malformed token", "different execution", "terminated"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, ctx, req := newTestHandler(t)
			h.logger = testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
			_, err := h.UpsertTaskQueueUserData(ctx, req)
			require.NoError(t, err)
			initial, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
				NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true,
			})
			require.NoError(t, err)
			require.NotEmpty(t, initial.LongPollToken)
			token := initial.LongPollToken
			switch name {
			case "malformed token":
				token = []byte("invalid")
			case "different execution":
				other := common.CloneProto(req)
				other.TaskQueue = "other-task-queue"
				_, err = h.UpsertTaskQueueUserData(ctx, other)
				require.NoError(t, err)
				otherData, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
					NamespaceId: other.NamespaceId, TaskQueue: other.TaskQueue, WaitNewData: true,
				})
				require.NoError(t, err)
				token = otherData.LongPollToken
			case "terminated":
				_, _, err = chasm.UpdateComponent(ctx,
					chasm.NewComponentRef[*TaskQueue](chasm.ExecutionKey{NamespaceID: req.NamespaceId, BusinessID: req.TaskQueue}),
					func(component *TaskQueue, mutableContext chasm.MutableContext, request chasm.TerminateComponentRequest) (chasm.TerminateComponentResponse, error) {
						return component.Terminate(mutableContext, request)
					}, chasm.TerminateComponentRequest{})
				require.NoError(t, err)
			default:
				t.Fatalf("unexpected test case %q", name)
			}
			response, err := h.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
				NamespaceId: req.NamespaceId, TaskQueue: req.TaskQueue, WaitNewData: true, LongPollToken: token,
			})
			if name == "terminated" {
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			} else {
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			}
			require.Nil(t, response)
		})
	}
}
