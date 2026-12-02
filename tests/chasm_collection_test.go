package tests

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	sdkactivity "go.temporal.io/sdk/activity"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestCollectionPackedHello(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(activity.Enabled, true),
	)
	host := env.GetTestCluster().Host()
	ctx, err := host.ChasmContext(t.Context())
	require.NoError(t, err)
	tv := testvars.New(t)
	queue := tv.TaskQueue().GetName()

	hello := func(name string) string { return "Hello, " + name + "!" }
	var sink sync.Map
	w := worker.New(env.SdkClient(), queue, worker.Options{})
	w.RegisterActivityWithOptions(func(name string) (string, error) {
		return hello(name), nil
	}, sdkactivity.RegisterOptions{Name: "Hello"})
	w.RegisterActivityWithOptions(func(ctx context.Context, start, end int64) error {
		info := sdkactivity.GetInfo(ctx)
		key := chasm.ExecutionKey{NamespaceID: env.NamespaceID().String(), BusinessID: info.ActivityID, RunID: info.ActivityRunID}
		chasmCtx, err := host.ChasmContext(ctx)
		if err != nil {
			return err
		}
		progress, err := collection.ReadProgress(chasmCtx, key)
		if err != nil {
			return err
		}
		if progress.Chunk.GetStartIndex() != start || progress.Chunk.GetEndIndex() != end {
			return fmt.Errorf("worker received range [%d, %d), state is %v", start, end, progress.Chunk)
		}
		next := progress.Chunk.GetNextIndex()
		if start == 11 && info.Attempt == 2 && next != 16 {
			return fmt.Errorf("retry started at %d, want 16", next)
		}
		for next < end {
			limit := min(next+5, end)
			var failed []int64
			for i := next; i < limit; i++ {
				if i == 13 {
					failed = append(failed, i)
					continue
				}
				sink.Store(i, hello(fmt.Sprintf("World-%02d", i)))
			}
			if err := collection.ReportProgress(chasmCtx, key, next, limit, failed); err != nil {
				return err
			}
			if start == 11 && info.Attempt == 1 {
				return errors.New("simulated interruption after checkpoint")
			}
			next = limit
		}
		return nil
	}, sdkactivity.RegisterOptions{Name: "HelloBatch"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	var singles []string
	for i := range 10 {
		name := fmt.Sprintf("World-%02d", i+1)
		handle, err := env.SdkClient().ExecuteActivity(ctx, sdkclient.StartActivityOptions{
			ID:                     fmt.Sprintf("hello-%02d", i+1),
			TaskQueue:              queue,
			ScheduleToCloseTimeout: 20 * time.Second,
		}, "Hello", name)
		require.NoError(t, err)
		var greeting string
		require.NoError(t, handle.Get(ctx, &greeting))
		singles = append(singles, greeting)
	}

	req := collection.StartRequest{
		NamespaceID:            env.NamespaceID().String(),
		CollectionID:           tv.Any().String(),
		RequestID:              tv.RequestID(),
		ActivityType:           "HelloBatch",
		TaskQueue:              queue,
		ScheduleToCloseTimeout: 20 * time.Second,
		StartIndex:             1,
		EndIndex:               11,
	}
	started, err := collection.Start(ctx, req)
	require.NoError(t, err)
	require.True(t, started.Created)
	await.Require(ctx, t, func(t *await.T) {
		progress, err := collection.ReadProgress(t.Context(), started.ExecutionKey)
		require.NoError(t, err)
		require.Equal(t, chasm.LifecycleStateCompleted, progress.Lifecycle, "chunk %v, failure %v", progress.Chunk, progress.Failure)
		require.Equal(t, req.EndIndex, progress.Chunk.GetNextIndex())
		require.Empty(t, progress.Chunk.GetFailedIndexes())
	}, 10*time.Second, 100*time.Millisecond)
	for i, want := range singles {
		got, ok := sink.Load(int64(i + 1))
		require.True(t, ok)
		require.Equal(t, want, got)
	}

	replayed, err := collection.Start(ctx, req)
	require.NoError(t, err)
	require.False(t, replayed.Created)
	require.Equal(t, started.ExecutionKey, replayed.ExecutionKey)

	await.Require(ctx, t, func(t *await.T) {
		collections, err := chasm.ListExecutions[*collection.Collection, *emptypb.Empty](t.Context(), &chasm.ListExecutionsRequest{
			NamespaceName: env.Namespace().String(),
			PageSize:      10,
		})
		require.NoError(t, err)
		require.Len(t, collections.Executions, 1)
		require.Equal(t, started.ExecutionKey.RunID, collections.Executions[0].RunID)
		require.False(t, collections.Executions[0].CloseTime.IsZero())

		activities, err := chasm.CountExecutions[*activity.Activity](t.Context(), &chasm.CountExecutionsRequest{
			NamespaceName: env.Namespace().String(),
		})
		require.NoError(t, err)
		require.EqualValues(t, 10, activities.Count)
	}, 10*time.Second, 100*time.Millisecond)

	req.CollectionID = tv.WithActivityIDNumber(2).ActivityID()
	req.StartIndex, req.EndIndex = 11, 21
	req.RetryPolicy = &commonpb.RetryPolicy{
		InitialInterval:    durationpb.New(100 * time.Millisecond),
		BackoffCoefficient: 1,
		MaximumAttempts:    2,
	}
	started, err = collection.Start(ctx, req)
	require.NoError(t, err)
	require.True(t, started.Created)
	await.Require(ctx, t, func(t *await.T) {
		progress, err := collection.ReadProgress(t.Context(), started.ExecutionKey)
		require.NoError(t, err)
		require.Equal(t, chasm.LifecycleStateCompleted, progress.Lifecycle, "chunk %v, failure %v", progress.Chunk, progress.Failure)
		require.Equal(t, req.EndIndex, progress.Chunk.GetNextIndex())
		require.Equal(t, []int64{13}, progress.Chunk.GetFailedIndexes())
	}, 10*time.Second, 100*time.Millisecond)
	_, found := sink.Load(int64(13))
	require.False(t, found)
	got, ok := sink.Load(int64(20))
	require.True(t, ok)
	require.Equal(t, "Hello, World-20!", got)
}
