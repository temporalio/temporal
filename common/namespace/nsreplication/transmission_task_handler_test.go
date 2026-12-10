package nsreplication

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/wideevents"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type (
	transmissionCaptureLogger struct {
		embedded.Logger
		records []otellog.Record
	}

	transmissionTaskSuite struct {
		suite.Suite

		controller *gomock.Controller

		namespaceReplicator       *replicator
		namespaceReplicationQueue *persistence.MockNamespaceReplicationQueue
	}
)

func (l *transmissionCaptureLogger) Emit(_ context.Context, record otellog.Record) {
	l.records = append(l.records, record)
}

func (l *transmissionCaptureLogger) Enabled(context.Context, otellog.EnabledParameters) bool {
	return true
}

func replicationTaskWithVisibilityTime(expected *replicationspb.ReplicationTask) gomock.Matcher {
	return gomock.Cond(func(actual *replicationspb.ReplicationTask) bool {
		if actual == nil || actual.GetVisibilityTime() == nil || actual.GetVisibilityTime().CheckValid() != nil {
			return false
		}
		actual = proto.Clone(actual).(*replicationspb.ReplicationTask)
		actual.VisibilityTime = nil
		return proto.Equal(actual, expected)
	})
}

func TestTransmissionTaskSuite(t *testing.T) {
	s := new(transmissionTaskSuite)
	suite.Run(t, s)
}

func (s *transmissionTaskSuite) SetupSuite() {
}

func (s *transmissionTaskSuite) TearDownSuite() {

}

func (s *transmissionTaskSuite) SetupTest() {
	s.controller = gomock.NewController(s.T())
	s.namespaceReplicationQueue = persistence.NewMockNamespaceReplicationQueue(s.controller)
	s.namespaceReplicator = NewReplicator(
		s.namespaceReplicationQueue,
		log.NewTestLogger(),
		nil,
		dynamicconfig.GetBoolPropertyFn(false),
		"cluster-a",
	).(*replicator)
}

func (s *transmissionTaskSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_RegisterNamespaceTask_IsGlobalNamespace() {
	eventLogger := &transmissionCaptureLogger{}
	s.namespaceReplicator.eventLogger = eventLogger
	s.namespaceReplicator.emitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	taskType := enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_REGISTERED
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}
	replicationState := enumspb.REPLICATION_STATE_NORMAL

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_CREATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       enumspb.NAMESPACE_STATE_REGISTERED,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
		State:             replicationState,
	}
	isGlobalNamespace := true

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), replicationTaskWithVisibilityTime(&replicationspb.ReplicationTask{
		TaskType: taskType,
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: namespaceOperation,
				Id:                 id,
				Info: &namespacepb.NamespaceInfo{
					Name:        name,
					State:       state,
					Description: description,
					OwnerEmail:  ownerEmail,
					Data:        data,
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(retention),
					HistoryArchivalState:          historyArchivalState,
					HistoryArchivalUri:            historyArchivalURI,
					VisibilityArchivalState:       visibilityArchivalState,
					VisibilityArchivalUri:         visibilityArchivalURI,
					BadBinaries:                   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: clusterActive,
					Clusters:          convertClusterReplicationConfigToProto(clusters),
					State:             replicationState,
				},
				ConfigVersion:   configVersion,
				FailoverVersion: failoverVersion,
			},
		},
	})).Return(nil)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
	s.Require().Len(eventLogger.records, 1)
	s.Equal(wideevents.NamespaceLifecycleEventName, eventLogger.records[0].EventName())
	attrs := make(map[string]attribute.Value)
	eventLogger.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		attrs[string(kv.Key)] = kv.Value
		return true
	})
	s.Equal("created", attrs["phase"].AsString())
	s.Equal(name, attrs["namespace"].AsString())
	s.Equal(id, attrs["namespace_id"].AsString())
	var details map[string]any
	s.Require().NoError(json.Unmarshal([]byte(attrs["details"].AsString()), &details))
	s.Equal("cluster-a", details["source_cluster"])
	s.NotEmpty(details["task_fingerprint"])
	s.Equal(
		"some random test owner",
		details["task"].(map[string]any)["info"].(map[string]any)["owner_email"],
	)

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	s.namespaceReplicator.emitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(false)
	err = s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false,
	)
	s.Require().NoError(err)
	s.Len(eventLogger.records, 1)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_RegisterNamespaceTask_NotGlobalNamespace() {
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_CREATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       enumspb.NAMESPACE_STATE_REGISTERED,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
	}
	isGlobalNamespace := false

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_UpdateNamespaceTask_IsGlobalNamespace() {
	taskType := enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_DEPRECATED
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       enumspb.NAMESPACE_STATE_DEPRECATED,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
	}
	isGlobalNamespace := true

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), replicationTaskWithVisibilityTime(&replicationspb.ReplicationTask{
		TaskType: taskType,
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: namespaceOperation,
				Id:                 id,
				Info: &namespacepb.NamespaceInfo{
					Name:        name,
					State:       state,
					Description: description,
					OwnerEmail:  ownerEmail,
					Data:        data,
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(retention),
					HistoryArchivalState:          historyArchivalState,
					HistoryArchivalUri:            historyArchivalURI,
					VisibilityArchivalState:       visibilityArchivalState,
					VisibilityArchivalUri:         visibilityArchivalURI,
					BadBinaries:                   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: clusterActive,
					Clusters:          convertClusterReplicationConfigToProto(clusters),
				},
				ConfigVersion:   configVersion,
				FailoverVersion: failoverVersion,
			},
		},
	})).Return(nil)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_UpdateNamespaceTask_NormalStateReplicated() {
	taskType := enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_REGISTERED
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       state,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
		State:             enumspb.REPLICATION_STATE_NORMAL,
	}
	isGlobalNamespace := true

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), replicationTaskWithVisibilityTime(&replicationspb.ReplicationTask{
		TaskType: taskType,
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: namespaceOperation,
				Id:                 id,
				Info: &namespacepb.NamespaceInfo{
					Name:        name,
					State:       state,
					Description: description,
					OwnerEmail:  ownerEmail,
					Data:        data,
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(retention),
					HistoryArchivalState:          historyArchivalState,
					HistoryArchivalUri:            historyArchivalURI,
					VisibilityArchivalState:       visibilityArchivalState,
					VisibilityArchivalUri:         visibilityArchivalURI,
					BadBinaries:                   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: clusterActive,
					Clusters:          convertClusterReplicationConfigToProto(clusters),
					State:             enumspb.REPLICATION_STATE_NORMAL,
				},
				ConfigVersion:   configVersion,
				FailoverVersion: failoverVersion,
			},
		},
	})).Return(nil)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_UpdateNamespaceTask_HandoverStateNotReplicated() {
	taskType := enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_REGISTERED
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       state,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
		State:             enumspb.REPLICATION_STATE_HANDOVER,
	}
	isGlobalNamespace := true

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), replicationTaskWithVisibilityTime(&replicationspb.ReplicationTask{
		TaskType: taskType,
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: namespaceOperation,
				Id:                 id,
				Info: &namespacepb.NamespaceInfo{
					Name:        name,
					State:       state,
					Description: description,
					OwnerEmail:  ownerEmail,
					Data:        data,
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(retention),
					HistoryArchivalState:          historyArchivalState,
					HistoryArchivalUri:            historyArchivalURI,
					VisibilityArchivalState:       visibilityArchivalState,
					VisibilityArchivalUri:         visibilityArchivalURI,
					BadBinaries:                   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: clusterActive,
					Clusters:          convertClusterReplicationConfigToProto(clusters),
					// HANDOVER is local-only and must not be propagated
				},
				ConfigVersion:   configVersion,
				FailoverVersion: failoverVersion,
			},
		},
	})).Return(nil)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_UpdateNamespaceTask_NotGlobalNamespace() {
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	clusters := []string{clusterActive, clusterStandby}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       enumspb.NAMESPACE_STATE_DEPRECATED,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          clusters,
	}
	isGlobalNamespace := false

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_UpdateNamespaceTask_ReplicationClusterListUpdated() {
	taskType := enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK
	id := primitives.NewUUID().String()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_DEPRECATED
	description := "some random test description"
	ownerEmail := "some random test owner"
	data := map[string]string{"k": "v"}
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	configVersion := int64(0)
	failoverVersion := int64(59)
	singleClusterList := []string{clusterActive}

	namespaceOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	info := &persistencespb.NamespaceInfo{
		Id:          id,
		Name:        name,
		State:       enumspb.NAMESPACE_STATE_DEPRECATED,
		Description: description,
		Owner:       ownerEmail,
		Data:        data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:               durationpb.New(retention),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		BadBinaries:             &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: clusterActive,
		Clusters:          singleClusterList,
	}

	isGlobalNamespace := true

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), replicationTaskWithVisibilityTime(&replicationspb.ReplicationTask{
		TaskType: taskType,
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: namespaceOperation,
				Id:                 id,
				Info: &namespacepb.NamespaceInfo{
					Name:        name,
					State:       state,
					Description: description,
					OwnerEmail:  ownerEmail,
					Data:        data,
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(retention),
					HistoryArchivalState:          historyArchivalState,
					HistoryArchivalUri:            historyArchivalURI,
					VisibilityArchivalState:       visibilityArchivalState,
					VisibilityArchivalUri:         visibilityArchivalURI,
					BadBinaries:                   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: clusterActive,
					Clusters:          convertClusterReplicationConfigToProto(singleClusterList),
				},
				ConfigVersion:   configVersion,
				FailoverVersion: failoverVersion,
			},
		},
	})).Return(nil).Times(1)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		true,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)

	err = s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		namespaceOperation,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		false,
		configVersion,
		failoverVersion,
		isGlobalNamespace,
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

// The three cases below pin, at the HandleTransmissionTask level, the
// force/deleted/gate interaction now owned entirely by the shared
// ShouldReplicateNamespace gate (DELETED is checked ahead of forceReplicate, so
// force cannot bypass it). Every other test in this suite passes
// forceReplicate=false and a non-deleted state, so these are the only ones that
// exercise the force and deleted branches end to end.

// TestHandleTransmissionTask_ForceReplicate_BypassesGate: forceReplicate must
// publish even for a non-global, single-cluster namespace that the replicate
// gate would otherwise skip.
func (s *transmissionTaskSuite) TestHandleTransmissionTask_ForceReplicate_BypassesGate() {
	info := &persistencespb.NamespaceInfo{
		Id:    primitives.NewUUID().String(),
		Name:  "force-ns",
		State: enumspb.NAMESPACE_STATE_REGISTERED,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a"}, // non-global + single cluster: gate would skip
	}

	// Payload correctness is pinned by the other tests via the shared converter;
	// here we only assert that forceReplicate overrides the gate and publishes.
	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		false, // replicationClusterListUpdated
		int64(0),
		int64(1),
		false, // isGlobalNamespace
		nil,
		true, // forceReplicate
	)
	s.Require().NoError(err)
}

// TestHandleTransmissionTask_ReplicationClustersDecidePublish: the publish
// decision follows the replication clusters the caller resolved, not
// ReplicationConfig.Clusters, and the task carries ReplicationConfig as given.
func (s *transmissionTaskSuite) TestHandleTransmissionTask_ReplicationClustersDecidePublish() {
	info := &persistencespb.NamespaceInfo{
		Id:    primitives.NewUUID().String(),
		Name:  "resolved-ns",
		State: enumspb.NAMESPACE_STATE_REGISTERED,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a"},
	}

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, task *replicationspb.ReplicationTask) error {
			clusters := task.GetNamespaceTaskAttributes().GetReplicationConfig().GetClusters()
			s.Require().Len(clusters, 1)
			s.Equal("cluster-a", clusters[0].GetClusterName())
			return nil
		}).Times(1)

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		[]string{"cluster-a", "cluster-b"},
		false, // replicationClusterListUpdated
		int64(0),
		int64(1),
		true, // isGlobalNamespace
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

// TestHandleTransmissionTask_SingleReplicationClusterNotReplicated: a single
// replication cluster skips publishing even when ReplicationConfig.Clusters
// lists more. No Publish expectation is set.
func (s *transmissionTaskSuite) TestHandleTransmissionTask_SingleReplicationClusterNotReplicated() {
	info := &persistencespb.NamespaceInfo{
		Id:    primitives.NewUUID().String(),
		Name:  "resolved-ns",
		State: enumspb.NAMESPACE_STATE_REGISTERED,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a", "cluster-b"},
	}

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		[]string{"cluster-a"},
		false, // replicationClusterListUpdated
		int64(0),
		int64(1),
		true, // isGlobalNamespace
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

// TestHandleTransmissionTask_ForceReplicate_DeletedNotReplicated: a DELETED
// namespace must never be replicated, even under forceReplicate. No Publish
// expectation is set, so controller.Finish() fails if Publish is called.
func (s *transmissionTaskSuite) TestHandleTransmissionTask_ForceReplicate_DeletedNotReplicated() {
	info := &persistencespb.NamespaceInfo{
		Id:    primitives.NewUUID().String(),
		Name:  "deleted-ns",
		State: enumspb.NAMESPACE_STATE_DELETED,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a", "cluster-b"},
	}

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		false, // replicationClusterListUpdated
		int64(0),
		int64(1),
		true, // isGlobalNamespace
		nil,
		true, // forceReplicate
	)
	s.Require().NoError(err)
}

// TestHandleTransmissionTask_DeletedNotReplicated: a DELETED global multi-cluster
// namespace is not replicated on the normal (non-force) path either.
func (s *transmissionTaskSuite) TestHandleTransmissionTask_DeletedNotReplicated() {
	info := &persistencespb.NamespaceInfo{
		Id:    primitives.NewUUID().String(),
		Name:  "deleted-ns",
		State: enumspb.NAMESPACE_STATE_DELETED,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a", "cluster-b"},
	}

	err := s.namespaceReplicator.HandleTransmissionTask(
		context.Background(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		false, // replicationClusterListUpdated
		int64(0),
		int64(1),
		true, // isGlobalNamespace
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}

func (s *transmissionTaskSuite) TestHandleTransmissionTask_SoftDeletedReplicatedWithRestoreInfo() {
	restoreInfo := &persistencespb.NamespaceRestoreInfo{
		RestoreId:   "restore-id",
		HostCluster: "cluster-a",
		State:       enumspb.NAMESPACE_RESTORE_STATE_FAILED,
	}
	info := &persistencespb.NamespaceInfo{
		Id:          primitives.NewUUID().String(),
		Name:        "soft-deleted-ns",
		State:       enumspb.NAMESPACE_STATE_SOFT_DELETED,
		RestoreInfo: restoreInfo,
	}
	config := &persistencespb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: "cluster-a",
		Clusters:          []string{"cluster-a", "cluster-b"},
	}

	s.namespaceReplicationQueue.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, task *replicationspb.ReplicationTask) error {
			attributes := task.GetNamespaceTaskAttributes()
			s.Equal(enumspb.NAMESPACE_STATE_SOFT_DELETED, attributes.GetInfo().GetState())
			s.True(proto.Equal(restoreInfo, attributes.GetRestoreInfo()))
			return nil
		})

	err := s.namespaceReplicator.HandleTransmissionTask(
		s.T().Context(),
		enumsspb.NAMESPACE_OPERATION_UPDATE,
		info,
		config,
		replicationConfig,
		replicationConfig.Clusters,
		false, // replicationClusterListUpdated
		int64(2),
		int64(1),
		true, // isGlobalNamespace
		nil,
		false, // forceReplicate
	)
	s.Require().NoError(err)
}
