package history

import (
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

func TestTransferQueueFactoryUsesBatchingClient(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	config := tests.NewDynamicConfig()
	shardContext := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
	defer shardContext.StopForTest()
	shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	var executor queues.Executor
	wrapper := queues.NewMockExecutorWrapper(ctrl)
	wrapper.EXPECT().Wrap(gomock.Any()).DoAndReturn(func(delegate queues.Executor) queues.Executor {
		executor = delegate
		return delegate
	})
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
		ConcurrencyServiceClient: &testConcurrencyServiceClient{},
	})
	factory.CreateQueue(shardContext)

	dispatcher, ok := executor.(interface{ ActiveExecutor() queues.Executor })
	require.True(t, ok, "expected an active/standby executor, got %T", executor)
	activeExecutor, ok := dispatcher.ActiveExecutor().(*transferQueueActiveTaskExecutor)
	require.True(t, ok, "expected a transfer queue active executor, got %T", dispatcher.ActiveExecutor())
	require.IsType(t, (*concurrency.BatchingClient)(nil), activeExecutor.concurrencyServiceClient)
}
