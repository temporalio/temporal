package history

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/streambatcher"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func TestTransferQueueFactoryBatchesLimiterReleases(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const idleTime = time.Millisecond
		ctrl := gomock.NewController(t)
		config := tests.NewDynamicConfig()
		config.FlowControlClientBatcherOptions = func() streambatcher.BatcherOptions {
			return streambatcher.BatcherOptions{MaxItems: 2, MinDelay: time.Second, MaxDelay: time.Second, IdleTime: idleTime}
		}
		shardContext := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
		defer shardContext.StopForTest()
		shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
		shardContext.Resource.NamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.LocalNamespaceEntry, nil).AnyTimes()
		shardContext.Resource.ExecutionMgr.EXPECT().GetHistoryTasks(gomock.Any(), gomock.Any()).Return(&persistence.GetHistoryTasksResponse{}, nil).AnyTimes()

		var executor queues.Executor
		wrapper := queues.NewMockExecutorWrapper(ctrl)
		wrapper.EXPECT().Wrap(gomock.Any()).DoAndReturn(func(delegate queues.Executor) queues.Executor {
			executor = delegate
			return delegate
		})
		requests := make(chan *fcpb.ConcurrencyServiceBatchRequest, 2)
		factory := NewTransferQueueFactory(transferQueueFactoryParams{
			QueueFactoryBaseParams: QueueFactoryBaseParams{
				ClusterMetadata:   shardContext.GetClusterMetadata(),
				NamespaceRegistry: shardContext.GetNamespaceRegistry(),
				Config:            config,
				TimeSource:        clock.NewRealTimeSource(),
				Logger:            shardContext.GetLogger(),
				MetricsHandler:    metrics.NoopMetricsHandler,
				TracerProvider:    telemetry.NoopTracerProvider,
				ExecutorWrapper:   wrapper,
			},
			ConcurrencyServiceClient: &testConcurrencyServiceClient{
				batch: func(_ context.Context, req *fcpb.ConcurrencyServiceBatchRequest, _ ...grpc.CallOption) (*fcpb.ConcurrencyServiceBatchResponse, error) {
					requests <- req
					return &fcpb.ConcurrencyServiceBatchResponse{}, nil
				},
			},
		})
		queue := factory.CreateQueue(shardContext)
		queue.Start()
		defer queue.Stop()
		defer func() {
			// Let the batcher exit before leaving the synctest bubble.
			synctest.Wait()
			await.Rcv(t, time.After(idleTime))
		}()

		task := &tasks.ReleaseLimiterTask{
			WorkflowKey: tests.WorkflowKey,
			Limiters: []*taskqueuespb.LimiterRef{
				{LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY, Key: "limiter", SlotId: "first"},
				{LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY, Key: "limiter", SlotId: "second"},
			},
		}
		executable := queues.NewMockExecutable(ctrl)
		executable.EXPECT().GetTask().Return(task).AnyTimes()
		executable.EXPECT().GetNamespaceID().Return(task.GetNamespaceID()).AnyTimes()
		executable.EXPECT().GetWorkflowID().Return(task.GetWorkflowID()).AnyTimes()
		require.NoError(t, executor.Execute(t.Context(), executable).ExecutionErr)
		require.Len(t, requests, 1)
		req := await.Rcv(t, requests)
		require.Equal(t, task.GetNamespaceID(), req.GetNamespaceId())
		require.Equal(t, "limiter", req.GetKey())
		require.ElementsMatch(t, []string{"first", "second"}, req.GetReleaseSlots())
	})
}
