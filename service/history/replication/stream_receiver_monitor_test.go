package replication

import (
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	streamReceiverMonitorSuite struct {
		suite.Suite
		*require.Assertions

		controller      *gomock.Controller
		clusterMetadata *cluster.MockMetadata
		clientBean      *client.MockBean
		shardController *shard.MockController

		processToolBox        ProcessToolBox
		streamReceiverMonitor *StreamReceiverMonitorImpl
	}
)

func TestStreamReceiverMonitorSuite(t *testing.T) {
	s := new(streamReceiverMonitorSuite)
	suite.Run(t, s)
}

func (s *streamReceiverMonitorSuite) SetupSuite() {

}

func (s *streamReceiverMonitorSuite) TearDownSuite() {

}

func (s *streamReceiverMonitorSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.clusterMetadata = cluster.NewMockMetadata(s.controller)
	s.clientBean = client.NewMockBean(s.controller)
	s.shardController = shard.NewMockController(s.controller)

	processToolBox := ProcessToolBox{
		Config: configs.NewConfig(
			dynamicconfig.NewNoopCollection(),
			1,
		),
		ClusterMetadata: s.clusterMetadata,
		ClientBean:      s.clientBean,
		ShardController: s.shardController,
		MetricsHandler:  metrics.NoopMetricsHandler,
		Logger:          log.NewNoopLogger(),
		DLQWriter:       NoopDLQWriter{},
	}
	s.processToolBox = processToolBox
	s.streamReceiverMonitor = NewStreamReceiverMonitor(
		processToolBox,
		NewExecutableTaskConverter(processToolBox),
		NewStreamReceiverFactory(),
		true,
	)
	streamClient := adminservicemock.NewMockAdminService_StreamWorkflowReplicationMessagesClient(s.controller)
	streamClient.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
	streamClient.EXPECT().Recv().Return(&adminservice.StreamWorkflowReplicationMessagesResponse{
		Attributes: &adminservice.StreamWorkflowReplicationMessagesResponse_Messages{
			Messages: &replicationspb.WorkflowReplicationMessages{
				ReplicationTasks:           []*replicationspb.ReplicationTask{},
				ExclusiveHighWatermark:     100,
				ExclusiveHighWatermarkTime: timestamppb.New(time.Unix(0, 100)),
			},
		},
	}, nil).AnyTimes()
	streamClient.EXPECT().CloseSend().Return(nil).AnyTimes()
	adminClient := adminservicemock.NewMockAdminServiceClient(s.controller)
	adminClient.EXPECT().StreamWorkflowReplicationMessages(gomock.Any()).Return(streamClient, nil).AnyTimes()
	s.clientBean.EXPECT().GetRemoteAdminClient(cluster.TestAlternativeClusterName).Return(adminClient, nil).AnyTimes()
}

func (s *streamReceiverMonitorSuite) TearDownTest() {
	s.controller.Finish()

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	for serverKey, stream := range s.streamReceiverMonitor.outboundStreams {
		stream.Stop()
		delete(s.streamReceiverMonitor.outboundStreams, serverKey)
	}
}

func (s *streamReceiverMonitorSuite) TestGenerateInboundStreamKeys_1From4() {
	s.clusterMetadata.EXPECT().GetClusterID().Return(cluster.TestAlternativeClusterInitialFailoverVersion).AnyTimes()
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestAlternativeClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestCurrentClusterFrontendAddress,
			ShardCount:             1,
		},
		cluster.TestAlternativeClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestCurrentClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestAlternativeClusterFrontendAddress,
			ShardCount:             4,
		},
	}).AnyTimes()
	s.shardController.EXPECT().ShardIDs().Return([]int32{1}).AnyTimes()

	streamKeys := s.streamReceiverMonitor.generateInboundStreamKeys()
	s.Equal(map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 2),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 3),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 4),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
	}, streamKeys)
}

func (s *streamReceiverMonitorSuite) TestGenerateInboundStreamKeys_4From1() {
	s.clusterMetadata.EXPECT().GetClusterID().Return(cluster.TestAlternativeClusterInitialFailoverVersion).AnyTimes()
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestAlternativeClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestCurrentClusterFrontendAddress,
			ShardCount:             4,
		},
		cluster.TestAlternativeClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestCurrentClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestAlternativeClusterFrontendAddress,
			ShardCount:             1,
		},
	}).AnyTimes()
	s.shardController.EXPECT().ShardIDs().Return([]int32{1, 2, 3, 4}).AnyTimes()

	streamKeys := s.streamReceiverMonitor.generateInboundStreamKeys()
	s.Equal(map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 2),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 3),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 4),
		}: {},
	}, streamKeys)
}

func (s *streamReceiverMonitorSuite) TestGenerateOutboundStreamKeys_1To4() {
	s.clusterMetadata.EXPECT().GetClusterID().Return(cluster.TestCurrentClusterInitialFailoverVersion).AnyTimes()
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestCurrentClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestCurrentClusterFrontendAddress,
			ShardCount:             1,
		},
		cluster.TestAlternativeClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestAlternativeClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestAlternativeClusterFrontendAddress,
			ShardCount:             4,
		},
	}).AnyTimes()
	s.shardController.EXPECT().ShardIDs().Return([]int32{1}).AnyTimes()

	streamKeys := s.streamReceiverMonitor.generateOutboundStreamKeys()
	s.Equal(map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 2),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 3),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 4),
		}: {},
	}, streamKeys)
}

func (s *streamReceiverMonitorSuite) TestGenerateOutboundStreamKeys_4To1() {
	s.clusterMetadata.EXPECT().GetClusterID().Return(cluster.TestCurrentClusterInitialFailoverVersion).AnyTimes()
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestCurrentClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestCurrentClusterFrontendAddress,
			ShardCount:             4,
		},
		cluster.TestAlternativeClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestAlternativeClusterInitialFailoverVersion,
			RPCAddress:             cluster.TestAlternativeClusterFrontendAddress,
			ShardCount:             1,
		},
	}).AnyTimes()
	s.shardController.EXPECT().ShardIDs().Return([]int32{1, 2, 3, 4}).AnyTimes()

	streamKeys := s.streamReceiverMonitor.generateOutboundStreamKeys()
	s.Equal(map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 1),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 2),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 3),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), 4),
			Server: NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), 1),
		}: {},
	}, streamKeys)
}

func (s *streamReceiverMonitorSuite) TestDoReconcileInboundStreams_Add() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())

	s.streamReceiverMonitor.Lock()
	s.Empty(s.streamReceiverMonitor.inboundStreams)
	s.streamReceiverMonitor.Unlock()

	streamKeys := map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: clientKey,
			Server: serverKey,
		}: {},
	}
	streamSender := NewMockStreamSender(s.controller)
	streamSender.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamSender.EXPECT().IsValid().Return(true)
	s.streamReceiverMonitor.RegisterInboundStream(streamSender)
	s.streamReceiverMonitor.doReconcileInboundStreams(streamKeys)

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Len(s.streamReceiverMonitor.inboundStreams, 1)
	stream, ok := s.streamReceiverMonitor.inboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}]
	s.True(ok)
	s.Equal(streamSender, stream)
}

func (s *streamReceiverMonitorSuite) TestDoReconcileInboundStreams_Remove() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	streamSender := NewMockStreamSender(s.controller)
	streamSender.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamSender.EXPECT().IsValid().Return(false)
	streamSender.EXPECT().Stop()
	s.streamReceiverMonitor.RegisterInboundStream(streamSender)

	s.streamReceiverMonitor.Lock()
	s.Len(s.streamReceiverMonitor.inboundStreams, 1)
	s.streamReceiverMonitor.Unlock()

	s.streamReceiverMonitor.doReconcileInboundStreams(map[ClusterShardKeyPair]struct{}{})

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Empty(s.streamReceiverMonitor.inboundStreams)
}

func (s *streamReceiverMonitorSuite) TestDoReconcileInboundStreams_Reactivate() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	streamSenderStale := NewMockStreamSender(s.controller)
	streamSenderStale.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamSenderStale.EXPECT().Stop()
	s.streamReceiverMonitor.RegisterInboundStream(streamSenderStale)

	s.streamReceiverMonitor.Lock()
	s.Len(s.streamReceiverMonitor.inboundStreams, 1)
	s.streamReceiverMonitor.Unlock()

	streamSenderValid := NewMockStreamSender(s.controller)
	streamSenderValid.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	s.streamReceiverMonitor.RegisterInboundStream(streamSenderValid)

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Len(s.streamReceiverMonitor.inboundStreams, 1)
	stream, ok := s.streamReceiverMonitor.inboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}]
	s.True(ok)
	s.Equal(streamSenderValid, stream)
}

func (s *streamReceiverMonitorSuite) TestStop_StopsInboundStreams() {
	clientKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	streamSender := NewMockStreamSender(s.controller)
	streamSender.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamSender.EXPECT().Stop()
	s.streamReceiverMonitor.RegisterInboundStream(streamSender)

	s.streamReceiverMonitor.Lock()
	s.Len(s.streamReceiverMonitor.inboundStreams, 1)
	s.streamReceiverMonitor.Unlock()

	// Transition to started state so Stop() proceeds past the CAS check.
	s.streamReceiverMonitor.status = common.DaemonStatusStarted
	s.streamReceiverMonitor.Stop()

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Empty(s.streamReceiverMonitor.inboundStreams)
}

func (s *streamReceiverMonitorSuite) TestStop_SkipsInboundStreamsWhenFlagDisabled() {
	col := dynamicconfig.NewCollection(
		dynamicconfig.StaticClient(map[dynamicconfig.Key]any{
			dynamicconfig.EnableCloseInboundReplicationStreamOnShutdown.Key(): false,
		}),
		log.NewNoopLogger(),
	)
	monitor := NewStreamReceiverMonitor(
		ProcessToolBox{
			Config:          configs.NewConfig(col, 1),
			ClusterMetadata: s.clusterMetadata,
			ClientBean:      s.clientBean,
			ShardController: s.shardController,
			MetricsHandler:  metrics.NoopMetricsHandler,
			Logger:          log.NewNoopLogger(),
			DLQWriter:       NoopDLQWriter{},
		},
		NewExecutableTaskConverter(ProcessToolBox{
			Config:          configs.NewConfig(col, 1),
			ClusterMetadata: s.clusterMetadata,
			ClientBean:      s.clientBean,
			ShardController: s.shardController,
			MetricsHandler:  metrics.NoopMetricsHandler,
			Logger:          log.NewNoopLogger(),
			DLQWriter:       NoopDLQWriter{},
		}),
		NewStreamReceiverFactory(),
		true,
	)

	clientKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	streamSender := NewMockStreamSender(s.controller)
	streamSender.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	// Stop should NOT be called on inbound streams when the flag is disabled.
	monitor.RegisterInboundStream(streamSender)

	monitor.Lock()
	s.Len(monitor.inboundStreams, 1)
	monitor.Unlock()

	monitor.status = common.DaemonStatusStarted
	monitor.Stop()

	monitor.Lock()
	defer monitor.Unlock()
	s.Len(monitor.inboundStreams, 1, "inbound streams should not be closed when flag is disabled")
}

func (s *streamReceiverMonitorSuite) TestDoReconcileOutboundStreams_Add() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.clusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, gomock.Any()).Return("some cluster name").AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())

	s.streamReceiverMonitor.Lock()
	s.Empty(s.streamReceiverMonitor.outboundStreams)
	s.streamReceiverMonitor.Unlock()

	streamKeys := map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: clientKey,
			Server: serverKey,
		}: {},
	}
	s.streamReceiverMonitor.doReconcileOutboundStreams(streamKeys)

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Len(s.streamReceiverMonitor.outboundStreams, 1)
	stream, ok := s.streamReceiverMonitor.outboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}]
	s.True(ok)
	s.True(stream.IsValid())
}

func (s *streamReceiverMonitorSuite) TestDoReconcileOutboundStreams_UsesReceiverFactory() {
	clientKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	streamKey := ClusterShardKeyPair{Client: clientKey, Server: serverKey}

	stream := NewMockStreamReceiver(s.controller)
	stream.EXPECT().Start()
	stream.EXPECT().Stop().AnyTimes()
	receiverFactory := NewMockStreamReceiverFactory(s.controller)
	receiverFactory.EXPECT().NewStreamReceiver(
		s.streamReceiverMonitor.ProcessToolBox,
		s.streamReceiverMonitor.executableTaskConverter,
		clientKey,
		serverKey,
	).Return(stream)
	s.streamReceiverMonitor.receiverFactory = receiverFactory

	s.streamReceiverMonitor.doReconcileOutboundStreams(map[ClusterShardKeyPair]struct{}{streamKey: {}})

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Equal(map[ClusterShardKeyPair]StreamReceiver{streamKey: stream}, s.streamReceiverMonitor.outboundStreams)
}

func (s *streamReceiverMonitorSuite) TestDoReconcileOutboundStreams_Remove() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	streamReceiver := NewMockStreamReceiver(s.controller)
	streamReceiver.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamReceiver.EXPECT().IsValid().Return(true)
	streamReceiver.EXPECT().Stop()

	s.streamReceiverMonitor.Lock()
	s.Empty(s.streamReceiverMonitor.outboundStreams)
	s.streamReceiverMonitor.outboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}] = streamReceiver
	s.streamReceiverMonitor.Unlock()

	s.streamReceiverMonitor.doReconcileOutboundStreams(map[ClusterShardKeyPair]struct{}{})

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Empty(s.streamReceiverMonitor.outboundStreams)
}

func (s *streamReceiverMonitorSuite) TestDoReconcileOutboundStreams_Reactivate() {
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.clusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, gomock.Any()).Return("some cluster name").AnyTimes()

	clientKey := NewClusterShardKey(int32(cluster.TestCurrentClusterInitialFailoverVersion), rand.Int31())
	serverKey := NewClusterShardKey(int32(cluster.TestAlternativeClusterInitialFailoverVersion), rand.Int31())
	streamReceiverStale := NewMockStreamReceiver(s.controller)
	streamReceiverStale.EXPECT().Key().Return(ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}).AnyTimes()
	streamReceiverStale.EXPECT().IsValid().Return(false)
	streamReceiverStale.EXPECT().Stop()

	s.streamReceiverMonitor.Lock()
	s.Empty(s.streamReceiverMonitor.outboundStreams)
	s.streamReceiverMonitor.outboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}] = streamReceiverStale
	s.streamReceiverMonitor.Unlock()

	s.streamReceiverMonitor.doReconcileOutboundStreams(map[ClusterShardKeyPair]struct{}{
		ClusterShardKeyPair{
			Client: clientKey,
			Server: serverKey,
		}: {},
	})

	s.streamReceiverMonitor.Lock()
	defer s.streamReceiverMonitor.Unlock()
	s.Len(s.streamReceiverMonitor.outboundStreams, 1)
	stream, ok := s.streamReceiverMonitor.outboundStreams[ClusterShardKeyPair{
		Client: clientKey,
		Server: serverKey,
	}]
	s.True(ok)
	s.True(stream.IsValid())
}

func (s *streamReceiverMonitorSuite) TestGenerateStatusMap_Success() {
	inboundKeys := make(map[ClusterShardKeyPair]struct{})
	key1 := ClusterShardKeyPair{
		Client: NewClusterShardKey(2, 1),
		Server: NewClusterShardKey(1, 1),
	}
	key2 := ClusterShardKeyPair{
		Client: NewClusterShardKey(3, 1),
		Server: NewClusterShardKey(1, 1),
	}
	key3 := ClusterShardKeyPair{
		Client: NewClusterShardKey(4, 2),
		Server: NewClusterShardKey(1, 2),
	}
	inboundKeys[key1] = struct{}{}
	inboundKeys[key2] = struct{}{}
	inboundKeys[key3] = struct{}{}
	ctx1 := historyi.NewMockShardContext(s.controller)
	ctx2 := historyi.NewMockShardContext(s.controller)
	engine1 := historyi.NewMockEngine(s.controller)
	engine2 := historyi.NewMockEngine(s.controller)
	engine1.EXPECT().GetMaxReplicationTaskInfo().Return(int64(1000), time.Now())
	engine2.EXPECT().GetMaxReplicationTaskInfo().Return(int64(2000), time.Now())
	readerId1 := shard.ReplicationReaderIDFromClusterShardID(int64(key1.Client.ClusterID), key1.Client.ShardID)
	ackLevel1 := int64(100)
	ackLevel2 := int64(200)
	ackLevel3 := int64(300)
	readerId2 := shard.ReplicationReaderIDFromClusterShardID(int64(key2.Client.ClusterID), key2.Client.ShardID)
	readerId3 := shard.ReplicationReaderIDFromClusterShardID(int64(key3.Client.ClusterID), key3.Client.ShardID)
	queueState1 := &persistencespb.QueueState{
		ExclusiveReaderHighWatermark: nil,
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			readerId1: {
				Scopes: []*persistencespb.QueueSliceScope{{
					Range: &persistencespb.QueueSliceRange{
						InclusiveMin: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(ackLevel1),
						),
						ExclusiveMax: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(math.MaxInt64),
						),
					},
					Predicate: &persistencespb.Predicate{
						PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
						Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
					},
				}},
			},
			readerId2: {
				Scopes: []*persistencespb.QueueSliceScope{{
					Range: &persistencespb.QueueSliceRange{
						InclusiveMin: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(ackLevel2),
						),
						ExclusiveMax: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(math.MaxInt64),
						),
					},
					Predicate: &persistencespb.Predicate{
						PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
						Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
					},
				}},
			},
		},
	}
	queueState2 := &persistencespb.QueueState{
		ExclusiveReaderHighWatermark: nil,
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			readerId3: {
				Scopes: []*persistencespb.QueueSliceScope{{
					Range: &persistencespb.QueueSliceRange{
						InclusiveMin: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(ackLevel3),
						),
						ExclusiveMax: shard.ConvertToPersistenceTaskKey(
							tasks.NewImmediateKey(math.MaxInt64),
						),
					},
					Predicate: &persistencespb.Predicate{
						PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
						Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
					},
				}},
			},
		},
	}
	ctx1.EXPECT().GetQueueState(tasks.CategoryReplication).Return(queueState1, true)
	ctx2.EXPECT().GetQueueState(tasks.CategoryReplication).Return(queueState2, true)
	s.shardController.EXPECT().GetShardByID(int32(1)).Return(ctx1, nil)
	s.shardController.EXPECT().GetShardByID(int32(2)).Return(ctx2, nil)
	ctx1.EXPECT().GetEngine(gomock.Any()).Return(engine1, nil)
	ctx2.EXPECT().GetEngine(gomock.Any()).Return(engine2, nil)
	statusMap := s.streamReceiverMonitor.generateStatusMap(inboundKeys)
	s.Equal(map[ClusterShardKeyPair]*streamStatus{
		ClusterShardKeyPair{
			Client: NewClusterShardKey(2, 1),
			Server: NewClusterShardKey(1, 1),
		}: {
			defaultAckLevel:      ackLevel1,
			maxReplicationTaskId: int64(1000),
			isTieredStackEnabled: false,
		},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(3, 1),
			Server: NewClusterShardKey(1, 1),
		}: {
			defaultAckLevel:      ackLevel2,
			maxReplicationTaskId: int64(1000),
			isTieredStackEnabled: false,
		},
		ClusterShardKeyPair{
			Client: NewClusterShardKey(4, 2),
			Server: NewClusterShardKey(1, 2),
		}: {
			defaultAckLevel:      ackLevel3,
			maxReplicationTaskId: int64(2000),
			isTieredStackEnabled: false,
		},
	}, statusMap)
}

func (s *streamReceiverMonitorSuite) TestGenerateStatusMap_TieredStack() {
	tieredKey := ClusterShardKeyPair{
		Client: NewClusterShardKey(2, 1),
		Server: NewClusterShardKey(1, 1),
	}
	laneKey := ClusterShardKeyPair{
		Client: NewClusterShardKey(3, 1),
		Server: NewClusterShardKey(1, 1),
	}
	readerID := func(key ClusterShardKeyPair) int64 {
		return shard.ReplicationReaderIDFromClusterShardID(int64(key.Client.ClusterID), key.Client.ShardID)
	}
	shardContext := historyi.NewMockShardContext(s.controller)
	engine := historyi.NewMockEngine(s.controller)
	engine.EXPECT().GetMaxReplicationTaskInfo().Return(int64(1000), time.Now())
	// A lane stream sender saves its default lane's position and then each lane after the
	// overall, HIGH and LOW scopes.
	shardContext.EXPECT().GetQueueState(tasks.CategoryReplication).Return(&persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			readerID(tieredKey): {Scopes: []*persistencespb.QueueSliceScope{
				universalReaderScope(100), universalReaderScope(200), universalReaderScope(300),
			}},
			readerID(laneKey): {Scopes: []*persistencespb.QueueSliceScope{
				universalReaderScope(400), universalReaderScope(400), universalReaderScope(600),
				universalReaderScope(700),
				queues.ToPersistenceScope(laneScope(namespaceLaneFilter("ns-a"), 400), nil),
			}},
		},
	}, true)
	s.shardController.EXPECT().GetShardByID(int32(1)).Return(shardContext, nil)
	shardContext.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)

	statusMap := s.streamReceiverMonitor.generateStatusMap(map[ClusterShardKeyPair]struct{}{tieredKey: {}, laneKey: {}})
	s.Equal(map[ClusterShardKeyPair]*streamStatus{
		tieredKey: {
			defaultAckLevel:      100,
			highPriorityAckLevel: 200,
			lowPriorityAckLevel:  300,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: true,
		},
		laneKey: {
			defaultAckLevel:      400,
			highPriorityAckLevel: 400,
			lowPriorityAckLevel:  600,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: true,
		},
	}, statusMap)
}

func (s *streamReceiverMonitorSuite) TestEvaluateStreamStatus() {
	s.clusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, gomock.Any()).Return("some cluster name").AnyTimes()
	keyPair := &ClusterShardKeyPair{
		Client: NewClusterShardKey(2, 1),
		Server: NewClusterShardKey(1, 1),
	}

	s.True(s.streamReceiverMonitor.evaluateSingleStreamConnection(keyPair,
		&streamStatus{
			defaultAckLevel:      100,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: false,
		},
		&streamStatus{
			defaultAckLevel:      50,
			maxReplicationTaskId: 500,
			isTieredStackEnabled: false,
		},
	),
	)

	s.False(s.streamReceiverMonitor.evaluateSingleStreamConnection(keyPair,
		&streamStatus{
			defaultAckLevel:      50,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: false,
		},
		&streamStatus{
			defaultAckLevel:      50,
			maxReplicationTaskId: 500,
			isTieredStackEnabled: false,
		},
	),
	)

	s.False(s.streamReceiverMonitor.evaluateSingleStreamConnection(keyPair,
		&streamStatus{
			highPriorityAckLevel: 100,
			lowPriorityAckLevel:  20,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: true,
		},
		&streamStatus{
			highPriorityAckLevel: 50,
			lowPriorityAckLevel:  20,
			maxReplicationTaskId: 500,
			isTieredStackEnabled: true,
		},
	),
	)

	s.False(s.streamReceiverMonitor.evaluateSingleStreamConnection(keyPair,
		&streamStatus{
			highPriorityAckLevel: 20,
			lowPriorityAckLevel:  50,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: true,
		},
		&streamStatus{
			highPriorityAckLevel: 20,
			lowPriorityAckLevel:  20,
			maxReplicationTaskId: 500,
			isTieredStackEnabled: true,
		},
	),
	)

	s.True(s.streamReceiverMonitor.evaluateSingleStreamConnection(keyPair,
		&streamStatus{
			highPriorityAckLevel: 51,
			lowPriorityAckLevel:  21,
			maxReplicationTaskId: 1000,
			isTieredStackEnabled: true,
		},
		&streamStatus{
			highPriorityAckLevel: 50,
			lowPriorityAckLevel:  20,
			maxReplicationTaskId: 500,
			isTieredStackEnabled: true,
		},
	),
	)
}

func (s *streamReceiverMonitorSuite) TestEvaluateStreamStatus_StuckMetricUsesClusterNames() {
	s.clusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, int64(1)).Return("server-cluster").AnyTimes()
	s.clusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, int64(2)).Return("client-cluster").AnyTimes()
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.streamReceiverMonitor.MetricsHandler = metricsHandler

	s.False(s.streamReceiverMonitor.evaluateSingleStreamConnection(
		&ClusterShardKeyPair{
			Client: NewClusterShardKey(2, 1),
			Server: NewClusterShardKey(1, 1),
		},
		&streamStatus{defaultAckLevel: 50, maxReplicationTaskId: 1000},
		&streamStatus{defaultAckLevel: 50, maxReplicationTaskId: 500},
	))

	recordings := capture.Snapshot()[metrics.ReplicationStreamStuck.Name()]
	s.Require().Len(recordings, 1)
	s.Equal("server-cluster", recordings[0].Tags["from_cluster"])
	s.Equal("client-cluster", recordings[0].Tags["to_cluster"])
}

func (s *streamReceiverMonitorSuite) TestMonitorStreamStatus_RecoversPanic() {
	s.clusterMetadata.EXPECT().GetClusterID().Return(cluster.TestCurrentClusterInitialFailoverVersion).AnyTimes()
	s.clusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestCurrentClusterInitialFailoverVersion,
			ShardCount:             1,
		},
		cluster.TestAlternativeClusterName: {
			Enabled:                true,
			InitialFailoverVersion: cluster.TestAlternativeClusterInitialFailoverVersion,
			ShardCount:             1,
		},
	}).AnyTimes()
	s.shardController.EXPECT().ShardIDs().Return([]int32{1}).AnyTimes()
	shardContext := historyi.NewMockShardContext(s.controller)
	engine := historyi.NewMockEngine(s.controller)
	s.shardController.EXPECT().GetShardByID(int32(1)).Return(shardContext, nil).AnyTimes()
	shardContext.EXPECT().GetEngine(gomock.Any()).Return(engine, nil).AnyTimes()
	// Nil ack manager, as in an engine created with global namespace disabled.
	engine.EXPECT().GetMaxReplicationTaskInfo().DoAndReturn(func() (int64, time.Time) {
		var ackMgr AckManager
		return ackMgr.GetMaxTaskInfo()
	})
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.streamReceiverMonitor.MetricsHandler = metricsHandler

	s.NotPanics(s.streamReceiverMonitor.monitorStreamStatus)
	s.Len(capture.Snapshot()[metrics.ReplicationStreamPanic.Name()], 1)
}

func (s *streamReceiverMonitorSuite) TestStreamReceiverMonitorProvider_GlobalNamespace() {
	for _, globalNamespaceEnabled := range []bool{true, false} {
		s.clusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(globalNamespaceEnabled)
		monitor := streamReceiverMonitorProvider(s.processToolBox, NewExecutableTaskConverter(s.processToolBox), NewStreamReceiverFactory())
		s.Equal(globalNamespaceEnabled, monitor.(*StreamReceiverMonitorImpl).enableStreaming)
	}
}
