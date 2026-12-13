//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination stream_factory_mock.go

package replication

import (
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
)

type (
	// StreamSenderFactory creates the sender side of a replication stream.
	StreamSenderFactory interface {
		NewStreamSender(
			server historyservice.HistoryService_StreamWorkflowReplicationMessagesServer,
			shardContext historyi.ShardContext,
			historyEngine historyi.Engine,
			ssRateLimiter ServerSchedulerRateLimiter,
			taskConverter SourceTaskConverter,
			clientClusterName string,
			clientClusterShardCount int32,
			clientShardKey ClusterShardKey,
			serverShardKey ClusterShardKey,
			config *configs.Config,
		) StreamSender
	}

	// StreamReceiverFactory creates the receiver side of a replication stream.
	StreamReceiverFactory interface {
		NewStreamReceiver(
			processToolBox ProcessToolBox,
			taskConverter ExecutableTaskConverter,
			clientShardKey ClusterShardKey,
			serverShardKey ClusterShardKey,
		) StreamReceiver
	}

	streamSenderFactory   struct{}
	streamReceiverFactory struct{}
)

// NewStreamSenderFactory returns a factory that creates StreamSenderImpl.
func NewStreamSenderFactory() StreamSenderFactory {
	return streamSenderFactory{}
}

// NewStreamReceiverFactory returns a factory that creates StreamReceiverImpl.
func NewStreamReceiverFactory() StreamReceiverFactory {
	return streamReceiverFactory{}
}

func (streamSenderFactory) NewStreamSender(
	server historyservice.HistoryService_StreamWorkflowReplicationMessagesServer,
	shardContext historyi.ShardContext,
	historyEngine historyi.Engine,
	ssRateLimiter ServerSchedulerRateLimiter,
	taskConverter SourceTaskConverter,
	clientClusterName string,
	clientClusterShardCount int32,
	clientShardKey ClusterShardKey,
	serverShardKey ClusterShardKey,
	config *configs.Config,
) StreamSender {
	return NewStreamSender(
		server,
		shardContext,
		historyEngine,
		ssRateLimiter,
		taskConverter,
		clientClusterName,
		clientClusterShardCount,
		clientShardKey,
		serverShardKey,
		config,
	)
}

func (streamReceiverFactory) NewStreamReceiver(
	processToolBox ProcessToolBox,
	taskConverter ExecutableTaskConverter,
	clientShardKey ClusterShardKey,
	serverShardKey ClusterShardKey,
) StreamReceiver {
	return NewStreamReceiver(
		processToolBox,
		taskConverter,
		clientShardKey,
		serverShardKey,
	)
}
