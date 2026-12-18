package nsreplication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestOperatorRepairPreservesLocalConfigAndRejectsIdentityCollision(t *testing.T) {
	t.Parallel()
	for _, collision := range []bool{false, true} {
		t.Run(fmt.Sprintf("collision=%v", collision), func(t *testing.T) {
			t.Parallel()
			metadata := persistence.NewMockMetadataManager(gomock.NewController(t))
			localConfig := &persistencespb.NamespaceConfig{
				Retention: durationpb.New(time.Hour), ArchivalBucket: "local-bucket",
				WorkflowRules: map[string]*rulespb.WorkflowRule{"local-rule": {}},
				BadBinaries:   &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{"old": {Reason: "old"}}},
			}
			stored := &persistencespb.NamespaceDetail{
				Info:   &persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments", State: enumspb.NAMESPACE_STATE_REGISTERED},
				Config: proto.CloneOf(localConfig), ConfigVersion: 10,
				ReplicationConfig: &persistencespb.NamespaceReplicationConfig{ActiveClusterName: "source", Clusters: []string{"source", "target"}},
			}
			if collision {
				stored.Info.Id = "other-id"
			}
			metadata.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{NotificationVersion: 30}, nil)
			metadata.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: "payments"}).Return(
				&persistence.GetNamespaceResponse{Namespace: stored, IsGlobalNamespace: true}, nil,
			)
			if !collision {
				metadata.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
					want := proto.CloneOf(localConfig)
					want.Retention = durationpb.New(72 * time.Hour)
					want.BadBinaries = nil
					protorequire.ProtoEqual(t, want, request.Namespace.Config)
					require.Equal(t, int64(11), request.Namespace.ConfigVersion)
					require.Equal(t, int64(30), request.NotificationVersion)
					return nil
				})
			}
			executor := NewTaskExecutor("source", metadata, NewNoopDataMerger(), NewDefaultAdmitter(), log.NewNoopLogger(), (*failpoint.Registry)(nil))
			_, err := executor.(*taskExecutorImpl).handleNamespaceUpdateReplicationTask(t.Context(), &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: enumsspb.NAMESPACE_OPERATION_UPDATE, Id: "namespace-id",
				Info:              &namespacepb.NamespaceInfo{Name: "payments", State: enumspb.NAMESPACE_STATE_REGISTERED},
				Config:            &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(72 * time.Hour)},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: "source", Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: "source"}, {ClusterName: "target"}}},
				ConfigVersion:     11,
			}, MutationApplyOptions{OperatorRepair: true})
			if collision {
				require.ErrorIs(t, err, ErrNameUUIDCollision)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestOperatorRepairChecksStoredNamespaceAgainstPolicy(t *testing.T) {
	t.Parallel()
	var checked []map[string]string
	refuseMembership := func(_ context.Context, _, _ string, data map[string]string) error {
		checked = append(checked, data)
		if _, ok := data["membership"]; ok {
			return serviceerror.NewFailedPrecondition("repair does not support this namespace")
		}
		return nil
	}
	for _, tc := range []struct {
		name        string
		storedData  map[string]string
		repair      bool
		wantRefused bool
	}{
		// The payload omits the key, so only the stored namespace shows it.
		{name: "stored namespace refused", storedData: map[string]string{"membership": "elsewhere"}, repair: true, wantRefused: true},
		{name: "stored namespace allowed", storedData: map[string]string{"team": "payments"}, repair: true},
		// Ordinary replication never consults the repair policy.
		{name: "replication update not checked", storedData: map[string]string{"membership": "elsewhere"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checked = nil
			metadata := persistence.NewMockMetadataManager(gomock.NewController(t))
			metadata.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{NotificationVersion: 30}, nil)
			metadata.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: "payments"}).Return(
				&persistence.GetNamespaceResponse{IsGlobalNamespace: true, Namespace: &persistencespb.NamespaceDetail{
					Info:   &persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments", State: enumspb.NAMESPACE_STATE_REGISTERED, Data: tc.storedData},
					Config: &persistencespb.NamespaceConfig{Retention: durationpb.New(time.Hour)}, ConfigVersion: 10,
					ReplicationConfig: &persistencespb.NamespaceReplicationConfig{ActiveClusterName: "source", Clusters: []string{"source", "target"}},
				}}, nil,
			)
			if !tc.wantRefused {
				metadata.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Return(nil)
			}
			executor := NewTaskExecutor("target", metadata, NewNoopDataMerger(), NewDefaultAdmitter(), log.NewNoopLogger(), (*failpoint.Registry)(nil),
				WithOperatorRepairPolicy(refuseMembership))
			_, err := executor.(*taskExecutorImpl).handleNamespaceUpdateReplicationTask(t.Context(), &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: enumsspb.NAMESPACE_OPERATION_UPDATE, Id: "namespace-id",
				Info:              &namespacepb.NamespaceInfo{Name: "payments", State: enumspb.NAMESPACE_STATE_REGISTERED, Data: map[string]string{"team": "payments"}},
				Config:            &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(72 * time.Hour)},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: "source", Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: "source"}, {ClusterName: "target"}}},
				ConfigVersion:     11,
			}, MutationApplyOptions{OperatorRepair: tc.repair})
			if tc.wantRefused {
				var refused *serviceerror.FailedPrecondition
				require.ErrorAs(t, err, &refused)
			} else {
				require.NoError(t, err)
			}
			if tc.repair {
				require.Equal(t, []map[string]string{tc.storedData}, checked)
			} else {
				require.Empty(t, checked)
			}
		})
	}
}

func TestNamespaceReplicationCreatesCompleteSnapshot(t *testing.T) {
	t.Parallel()
	for _, operation := range []enumsspb.NamespaceOperation{
		enumsspb.NAMESPACE_OPERATION_CREATE,
		enumsspb.NAMESPACE_OPERATION_UPDATE,
	} {
		t.Run(operation.String(), func(t *testing.T) {
			t.Parallel()
			modifiedAt := timestamppb.New(time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC))
			task := &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: operation,
				Id:                 "namespace-id",
				Info: &namespacepb.NamespaceInfo{
					Name:        "payments",
					State:       enumspb.NAMESPACE_STATE_REGISTERED,
					Description: "payment workflows",
					OwnerEmail:  "payments@example.com",
					Data:        map[string]string{"team": "payments"},
				},
				Config: &namespacepb.NamespaceConfig{
					WorkflowExecutionRetentionTtl: durationpb.New(72 * time.Hour),
					HistoryArchivalState:          enumspb.ARCHIVAL_STATE_ENABLED,
					HistoryArchivalUri:            "s3://history/payments",
					VisibilityArchivalState:       enumspb.ARCHIVAL_STATE_ENABLED,
					VisibilityArchivalUri:         "s3://visibility/payments",
					CustomSearchAttributeAliases:  map[string]string{"Keyword01": "PaymentId"},
					BadBinaries: &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{
						"bad-checksum": {Reason: "incorrect payment processing", Operator: "oncall", CreateTime: modifiedAt},
					}},
				},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: "active",
					Clusters:          []*replicationpb.ClusterReplicationConfig{{ClusterName: "active"}, {ClusterName: "standby"}},
					State:             enumspb.REPLICATION_STATE_HANDOVER,
				},
				ConfigVersion:   2,
				FailoverVersion: 11,
				FailoverHistory: []*replicationpb.FailoverStatus{{FailoverTime: modifiedAt, FailoverVersion: 11}},
			}
			expected := &persistencespb.NamespaceDetail{
				Info: &persistencespb.NamespaceInfo{
					Id:          "namespace-id",
					Name:        "payments",
					State:       enumspb.NAMESPACE_STATE_REGISTERED,
					Description: "payment workflows",
					Owner:       "payments@example.com",
					Data:        map[string]string{"team": "payments"},
				},
				Config: &persistencespb.NamespaceConfig{
					Retention:                    durationpb.New(72 * time.Hour),
					HistoryArchivalState:         enumspb.ARCHIVAL_STATE_ENABLED,
					HistoryArchivalUri:           "s3://history/payments",
					VisibilityArchivalState:      enumspb.ARCHIVAL_STATE_ENABLED,
					VisibilityArchivalUri:        "s3://visibility/payments",
					CustomSearchAttributeAliases: map[string]string{"Keyword01": "PaymentId"},
					BadBinaries: &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{
						"bad-checksum": {Reason: "incorrect payment processing", Operator: "oncall", CreateTime: modifiedAt},
					}},
				},
				ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
					ActiveClusterName: "active",
					Clusters:          []string{"active", "standby"},
					State:             enumspb.REPLICATION_STATE_HANDOVER,
					FailoverHistory:   []*persistencespb.FailoverStatus{{FailoverTime: modifiedAt, FailoverVersion: 11}},
				},
				ConfigVersion:   2,
				FailoverVersion: 11,
			}
			metadata := persistence.NewMockMetadataManager(gomock.NewController(t))
			var stored *persistencespb.NamespaceDetail
			metadata.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
				func(context.Context, *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
					if stored == nil {
						return nil, serviceerror.NewNamespaceNotFound("payments")
					}
					return &persistence.GetNamespaceResponse{
						Namespace: proto.Clone(stored).(*persistencespb.NamespaceDetail), IsGlobalNamespace: true,
					}, nil
				}).AnyTimes()
			metadata.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{NotificationVersion: 10}, nil).AnyTimes()
			metadata.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.CreateNamespaceRequest) (*persistence.CreateNamespaceResponse, error) {
					if stored != nil {
						return nil, serviceerror.NewNamespaceAlreadyExists("payments")
					}
					require.True(t, request.IsGlobalNamespace)
					stored = proto.Clone(request.Namespace).(*persistencespb.NamespaceDetail)
					return &persistence.CreateNamespaceResponse{ID: "namespace-id"}, nil
				}).AnyTimes()
			executor := NewTaskExecutor("standby", metadata, NewNoopDataMerger(), NewDefaultAdmitter(), log.NewNoopLogger(), (*failpoint.Registry)(nil))
			require.NoError(t, executor.Execute(t.Context(), task))
			protorequire.ProtoEqual(t, expected, stored)

			require.NoError(t, executor.Execute(t.Context(), task))
			protorequire.ProtoEqual(t, expected, stored)

			// A delayed older CREATE must not replace the newer snapshot.
			olderCreate := proto.Clone(task).(*replicationspb.NamespaceTaskAttributes)
			olderCreate.NamespaceOperation = enumsspb.NAMESPACE_OPERATION_CREATE
			olderCreate.ConfigVersion = 1
			olderCreate.Config.BadBinaries = nil
			require.NoError(t, executor.Execute(t.Context(), olderCreate))
			protorequire.ProtoEqual(t, expected, stored)
		})
	}
}

type (
	namespaceDataMergerFunc func(
		currentData map[string]string,
		taskData map[string]string,
		currentConfigVersion int64,
		taskConfigVersion int64,
	) (map[string]string, bool)

	replicationEventCaptureLogger struct {
		embedded.Logger
		records []otellog.Record
	}

	namespaceReplicationTaskExecutorSuite struct {
		suite.Suite
		controller *gomock.Controller

		mockMetadataMgr     *persistence.MockMetadataManager
		namespaceReplicator *taskExecutorImpl
		eventLogger         *replicationEventCaptureLogger
		metricsCapture      *metricstest.Capture
	}
)

func (f namespaceDataMergerFunc) MergeData(
	currentData map[string]string,
	taskData map[string]string,
	currentConfigVersion int64,
	taskConfigVersion int64,
) (map[string]string, bool) {
	return f(currentData, taskData, currentConfigVersion, taskConfigVersion)
}

func namespaceUpdateRequestMatcher(expected *persistence.UpdateNamespaceRequest) gomock.Matcher {
	return gomock.Cond(func(actual *persistence.UpdateNamespaceRequest) bool {
		return actual != nil &&
			actual.IsGlobalNamespace == expected.IsGlobalNamespace &&
			actual.NotificationVersion == expected.NotificationVersion &&
			proto.Equal(actual.Namespace, expected.Namespace)
	})
}

func (l *replicationEventCaptureLogger) Emit(_ context.Context, record otellog.Record) {
	l.records = append(l.records, record)
}

func (l *replicationEventCaptureLogger) Enabled(context.Context, otellog.EnabledParameters) bool {
	return true
}

func TestNamespaceReplicationTaskExecutorSuite(t *testing.T) {
	s := new(namespaceReplicationTaskExecutorSuite)
	suite.Run(t, s)
}

func (s *namespaceReplicationTaskExecutorSuite) SetupSuite() {
}

func (s *namespaceReplicationTaskExecutorSuite) TearDownSuite() {

}

func (s *namespaceReplicationTaskExecutorSuite) SetupTest() {
	s.controller = gomock.NewController(s.T())
	s.mockMetadataMgr = persistence.NewMockMetadataManager(s.controller)
	logger := log.NewTestLogger()
	s.eventLogger = &replicationEventCaptureLogger{}
	metricsHandler := metricstest.NewCaptureHandler()
	s.metricsCapture = metricsHandler.StartCapture()
	s.namespaceReplicator = NewTaskExecutor(
		"some random standby cluster name",
		s.mockMetadataMgr,
		NewNoopDataMerger(),
		NewDefaultAdmitter(),
		logger,
		(*failpoint.Registry)(nil),
		WithNamespaceReplicationMetrics(metricsHandler),
		WithNamespaceReplicationLifecycleEvents(
			s.eventLogger,
			dynamicconfig.GetBoolPropertyFn(true),
		),
	).(*taskExecutorImpl)
}

func (s *namespaceReplicationTaskExecutorSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *namespaceReplicationTaskExecutorSuite) replicationEventContext(
	task *replicationspb.NamespaceTaskAttributes,
) context.Context {
	eventData, ok := wideevents.NewDefaultNamespaceReplicationTaskEventDataProvider().Extract(
		&replicationspb.ReplicationTask{
			TaskType: enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK,
			Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
				NamespaceTaskAttributes: task,
			},
		},
	)
	s.Require().True(ok)
	sourceTaskID := int64(42)
	ctx := wideevents.SetNamespaceReplicationTaskContext(context.Background(), wideevents.NamespaceReplicationTaskContext{
		SourceCluster: "source-cluster",
		TargetCluster: "target-cluster",
		SourceTaskID:  &sourceTaskID,
		AttemptCount:  2,
		EventData:     eventData,
	})
	return WithTaskMetricsContext(ctx, TaskMetricsContext{
		SourceCluster:  "source-cluster",
		TargetCluster:  "target-cluster",
		Transport:      LegacyMetricsTransport,
		VisibilityTime: timestamppb.New(time.Now().Add(-time.Minute)),
	})
}

func (s *namespaceReplicationTaskExecutorSuite) requireMetricOutcome(outcome string, operation string) {
	snapshot := s.metricsCapture.Snapshot()
	outcomes := snapshot[metrics.NamespaceReplicationApplyOutcomes.Name()]
	s.Require().Len(outcomes, 1)
	s.Equal(outcome, outcomes[0].Tags[metrics.OutcomeTag("").Key])
	s.Equal(operation, outcomes[0].Tags[metrics.OperationTag("").Key])
	s.Equal(LegacyMetricsTransport, outcomes[0].Tags[metrics.TransportTag("").Key])
	s.Require().Len(snapshot[metrics.NamespaceReplicationApplyEndToEndLatency.Name()], 1)
}

func (s *namespaceReplicationTaskExecutorSuite) processedPersistenceRequest(
	outcome wideevents.NamespaceReplicationOutcome,
) map[string]any {
	s.Require().Len(s.eventLogger.records, 1)
	values := make(map[string]attribute.Value)
	s.eventLogger.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		values[string(kv.Key)] = kv.Value
		return true
	})
	s.Equal("processed", values["phase"].AsString())
	var details map[string]any
	s.Require().NoError(json.Unmarshal([]byte(values["details"].AsString()), &details))
	s.Equal(string(outcome), details["outcome"])
	s.Equal("source-cluster", details["source_cluster"])
	s.Equal("target-cluster", details["target_cluster"])
	s.InDelta(float64(42), details["source_task_id"], 0)
	s.InDelta(float64(2), details["attempt_count"], 0)

	request, ok := details["persistence_request"]
	if !ok {
		return nil
	}
	return request.(map[string]any)
}

func (s *namespaceReplicationTaskExecutorSuite) processedLocalNamespacePreMutation() map[string]any {
	s.Require().Len(s.eventLogger.records, 1)
	values := make(map[string]attribute.Value)
	s.eventLogger.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		values[string(kv.Key)] = kv.Value
		return true
	})
	var details map[string]any
	s.Require().NoError(json.Unmarshal([]byte(values["details"].AsString()), &details))
	value, ok := details["local_namespace_pre_mutation"]
	s.Require().True(ok)
	return value.(map[string]any)
}

func (s *namespaceReplicationTaskExecutorSuite) TestEmitProcessedRequiresExplicitConfigAndContext() {
	task := &replicationspb.NamespaceTaskAttributes{
		Id:   "namespace-id",
		Info: &namespacepb.NamespaceInfo{Name: "namespace-name"},
	}

	s.namespaceReplicator.emitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(false)
	s.namespaceReplicator.emitNamespaceReplicationProcessed(
		s.replicationEventContext(task),
		wideevents.NamespaceReplicationOutcomeNoChange,
		nil,
		nil,
		nil,
	)
	s.Empty(s.eventLogger.records)

	s.namespaceReplicator.emitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.namespaceReplicator.emitNamespaceReplicationProcessed(
		context.Background(),
		wideevents.NamespaceReplicationOutcomeNoChange,
		nil,
		nil,
		nil,
	)
	s.Empty(s.eventLogger.records)

	s.namespaceReplicator.emitNamespaceReplicationProcessed(
		s.replicationEventContext(task),
		wideevents.NamespaceReplicationOutcomeNoChange,
		nil,
		nil,
		nil,
	)
	s.Len(s.eventLogger.records, 1)
}

func (s *namespaceReplicationTaskExecutorSuite) TestEmitProcessedCarriesCHASMCorrelationAndMutationDetails() {
	task := &replicationspb.NamespaceTaskAttributes{
		Id:                 "namespace-id",
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_UPDATE,
		Info:               &namespacepb.NamespaceInfo{Name: "namespace-name"},
	}
	eventData, ok := CHASMAuthoritativeApplyEventData(CHASMAuthoritativeApplyObservation{
		Task:                task,
		Stage:               CHASMApplyStageReceive,
		ComponentBusinessID: "business-id",
		ComponentRunID:      "run-id",
	})
	s.Require().True(ok)
	ctx := wideevents.SetNamespaceReplicationTaskContext(context.Background(), wideevents.NamespaceReplicationTaskContext{
		SourceCluster: "source-cluster",
		TargetCluster: "target-cluster",
		AttemptCount:  2,
		EventData:     eventData,
	})
	preMutation := &persistencespb.NamespaceDetail{Info: &persistencespb.NamespaceInfo{Id: "namespace-id"}}
	request := &persistence.UpdateNamespaceRequest{
		Namespace:           &persistencespb.NamespaceDetail{Info: &persistencespb.NamespaceInfo{Id: "namespace-id"}},
		NotificationVersion: 7,
		IsGlobalNamespace:   true,
	}

	s.namespaceReplicator.emitNamespaceReplicationProcessed(
		ctx,
		wideevents.NamespaceReplicationOutcomeUpdated,
		preMutation,
		nil,
		request,
	)

	s.Require().Len(s.eventLogger.records, 1)
	values := make(map[string]attribute.Value)
	s.eventLogger.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		values[string(kv.Key)] = kv.Value
		return true
	})
	var details map[string]any
	s.Require().NoError(json.Unmarshal([]byte(values["details"].AsString()), &details))
	s.Equal(CHASMReplicationTransport, details["transport"])
	s.Equal("authoritative", details["mode"])
	s.Equal(CHASMApplyStageReceive, details["apply_stage"])
	s.Equal("business-id", details["component_business_id"])
	s.Equal("run-id", details["component_run_id"])
	s.NotNil(details["local_namespace_pre_mutation"])
	s.NotNil(details["persistence_request"])
	s.NotContains(details, "source_task_id")
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_RegisterNamespaceTask_NameUUIDCollision() {
	operation := enumsspb.NAMESPACE_OPERATION_CREATE
	id := uuid.NewString()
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
	clusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: clusterActive,
		},
		{
			ClusterName: clusterStandby,
		},
	}

	task := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: operation,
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
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: clusterActive,
			Clusters:          clusters,
		},
		ConfigVersion:   configVersion,
		FailoverVersion: failoverVersion,
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: uuid.NewString(),
		},
	}}, nil)
	task.Id = uuid.NewString()
	task.Info.Name = name
	err := s.namespaceReplicator.Execute(context.Background(), task)
	s.NotNil(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)

	task.Id = id
	task.Info.Name = "other random namespace test name"
	var count int
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: task.Info.Name,
	}).DoAndReturn(func(_ context.Context, request *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
		nsID := id
		if count != 0 {
			nsID = uuid.NewString()
		}
		count++
		return &persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id: nsID,
			},
		}, IsGlobalNamespace: true}, nil
	}).Times(2)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(nil, errors.New("test"))
	err = s.namespaceReplicator.Execute(context.Background(), task)
	s.NotNil(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_RegisterNamespaceTask_Success() {
	operation := enumsspb.NAMESPACE_OPERATION_CREATE
	id := uuid.NewString()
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
	replicationState := enumspb.REPLICATION_STATE_NORMAL
	clusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: clusterActive,
		},
		{
			ClusterName: clusterStandby,
		},
	}
	failoverHistory := []*replicationpb.FailoverStatus{
		{
			FailoverTime:    timestamppb.New(time.Date(2025, 9, 15, 14, 30, 0, 0, time.UTC)),
			FailoverVersion: 2,
		},
		{
			FailoverTime:    timestamppb.New(time.Date(2025, 10, 1, 16, 45, 30, 0, time.UTC)),
			FailoverVersion: 11,
		},
	}

	task := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: operation,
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
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: clusterActive,
			Clusters:          clusters,
			State:             replicationState,
		},
		ConfigVersion:   configVersion,
		FailoverVersion: failoverVersion,
		FailoverHistory: failoverHistory,
	}

	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: name}).Return(
		nil, &serviceerror.NamespaceNotFound{}).Times(1)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), &persistence.CreateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          id,
				State:       task.Info.State,
				Name:        task.Info.Name,
				Description: task.Info.Description,
				Owner:       task.Info.OwnerEmail,
				Data:        task.Info.Data,
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:               task.Config.WorkflowExecutionRetentionTtl,
				HistoryArchivalState:    task.Config.HistoryArchivalState,
				HistoryArchivalUri:      task.Config.HistoryArchivalUri,
				VisibilityArchivalState: task.Config.VisibilityArchivalState,
				VisibilityArchivalUri:   task.Config.VisibilityArchivalUri,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: task.ReplicationConfig.ActiveClusterName,
				Clusters:          []string{clusterActive, clusterStandby},
				State:             replicationState,
				FailoverHistory: []*persistencespb.FailoverStatus{
					{
						FailoverTime:    timestamppb.New(time.Date(2025, 9, 15, 14, 30, 0, 0, time.UTC)),
						FailoverVersion: 2,
					},
					{
						FailoverTime:    timestamppb.New(time.Date(2025, 10, 1, 16, 45, 30, 0, time.UTC)),
						FailoverVersion: 11,
					},
				},
			},
			ConfigVersion:               configVersion,
			FailoverNotificationVersion: 0,
			FailoverVersion:             failoverVersion,
		},
		IsGlobalNamespace: true,
	})
	outcome, err := s.namespaceReplicator.ExecuteWithOutcome(s.replicationEventContext(task), task, MutationApplyOptions{})
	s.Nil(err)
	s.Equal(ApplyOutcomeCreated, outcome)
	s.requireMetricOutcome(metricsOutcomeApplied, metricsOperationCreate)
	request := s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeCreated)
	s.Equal("CreateNamespaceRequest", request["request_type"])
	s.Equal(true, request["is_global_namespace"])
	s.Equal(id, request["namespace"].(map[string]any)["info"].(map[string]any)["id"])
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_RegisterNamespaceTask_Duplicate() {
	name := uuid.NewString()
	id := uuid.NewString()
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	clusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: clusterActive,
		},
		{
			ClusterName: clusterStandby,
		},
	}
	task := &replicationspb.NamespaceTaskAttributes{
		Id:                 id,
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_CREATE,
		Info: &namespacepb.NamespaceInfo{
			Name:  name,
			State: enumspb.NAMESPACE_STATE_REGISTERED,
		},
		Config: &namespacepb.NamespaceConfig{},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: clusterActive,
			Clusters:          clusters,
		},
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: id,
		},
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		ID: id,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Name: name,
		},
	}}, nil).Times(1)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(nil, errors.New("test"))
	err := s.namespaceReplicator.Execute(s.replicationEventContext(task), task)
	s.Require().NoError(err)
	s.requireMetricOutcome(metricsOutcomeNoChange, metricsOperationCreate)
	s.Nil(s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeDuplicate))
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_RegisterNamespaceTask_NotAdmitted() {
	task := &replicationspb.NamespaceTaskAttributes{
		Id:                 uuid.NewString(),
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_CREATE,
		Info: &namespacepb.NamespaceInfo{
			Name:  uuid.NewString(),
			State: enumspb.NAMESPACE_STATE_REGISTERED,
		},
		Config: &namespacepb.NamespaceConfig{},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: []*replicationpb.ClusterReplicationConfig{
				{ClusterName: "another-cluster"},
			},
		},
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: task.GetInfo().GetName(),
	}).Return(nil, &serviceerror.NamespaceNotFound{})

	outcome, err := s.namespaceReplicator.ExecuteWithOutcome(s.replicationEventContext(task), task, MutationApplyOptions{})
	s.Require().NoError(err)
	s.Equal(ApplyOutcomeNotAdmitted, outcome)
	s.requireMetricOutcome(metricsOutcomeNotAdmitted, metricsOperationCreate)
	s.Nil(s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeNotAdmitted))
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_SourceMembershipSkipsAdmitter() {
	// The admission policy would decline: this cluster is not in the snapshot.
	task := &replicationspb.NamespaceTaskAttributes{
		Id:                 uuid.NewString(),
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_CREATE,
		Info: &namespacepb.NamespaceInfo{
			Name:  uuid.NewString(),
			State: enumspb.NAMESPACE_STATE_REGISTERED,
		},
		Config: &namespacepb.NamespaceConfig{},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: []*replicationpb.ClusterReplicationConfig{
				{ClusterName: "another-cluster"},
			},
		},
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: task.GetInfo().GetName(),
	}).Return(nil, &serviceerror.NamespaceNotFound{})
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{ID: task.GetId()}, nil)

	outcome, err := s.namespaceReplicator.ExecuteWithOutcome(s.replicationEventContext(task), task, MutationApplyOptions{
		Admission: AdmissionOptions{Membership: UseSourceMembership},
	})
	s.Require().NoError(err)
	s.Equal(ApplyOutcomeCreated, outcome)
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateLocalNamespaceTask_NotAdmitted() {
	task := &replicationspb.NamespaceTaskAttributes{
		Id:                 uuid.NewString(),
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_UPDATE,
		Info: &namespacepb.NamespaceInfo{
			Name:  uuid.NewString(),
			State: enumspb.NAMESPACE_STATE_REGISTERED,
		},
		Config: &namespacepb.NamespaceConfig{},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: []*replicationpb.ClusterReplicationConfig{
				{ClusterName: s.namespaceReplicator.currentCluster},
			},
		},
		ConfigVersion:   1,
		FailoverVersion: 1,
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: task.GetInfo().GetName(),
	}).Return(&persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{Id: task.GetId()},
		},
		IsGlobalNamespace: false,
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Times(0)

	err := s.namespaceReplicator.Execute(s.replicationEventContext(task), task)
	s.Require().NoError(err)
	s.requireMetricOutcome(metricsOutcomeNotAdmitted, metricsOperationUpdate)
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_NamespaceNotExist() {
	operation := enumsspb.NAMESPACE_OPERATION_UPDATE
	id := uuid.NewString()
	name := "some random namespace test name"
	state := enumspb.NAMESPACE_STATE_REGISTERED
	description := "some random test description"
	ownerEmail := "some random test owner"
	retention := 10 * time.Hour * 24
	historyArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	historyArchivalURI := "some random history archival uri"
	visibilityArchivalState := enumspb.ARCHIVAL_STATE_ENABLED
	visibilityArchivalURI := "some random visibility archival uri"
	clusterActive := "some random active cluster name"
	clusterStandby := "some random standby cluster name"
	configVersion := int64(12)
	failoverVersion := int64(59)
	namespaceData := map[string]string{"k1": "v1", "k2": "v2"}
	clusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: clusterActive,
		},
		{
			ClusterName: clusterStandby,
		},
	}

	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: operation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:        name,
			State:       state,
			Description: description,
			OwnerEmail:  ownerEmail,
			Data:        namespaceData,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(retention),
			HistoryArchivalState:          historyArchivalState,
			HistoryArchivalUri:            historyArchivalURI,
			VisibilityArchivalState:       visibilityArchivalState,
			VisibilityArchivalUri:         visibilityArchivalURI,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: clusterActive,
			Clusters:          clusters,
		},
		ConfigVersion:   configVersion,
		FailoverVersion: failoverVersion,
	}

	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{NotificationVersion: 0}, nil)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: name}).Return(
		nil, &serviceerror.NamespaceNotFound{}).Times(2)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), &persistence.CreateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          id,
				State:       updateTask.Info.State,
				Name:        updateTask.Info.Name,
				Description: updateTask.Info.Description,
				Owner:       updateTask.Info.OwnerEmail,
				Data:        updateTask.Info.Data,
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:               updateTask.Config.WorkflowExecutionRetentionTtl,
				HistoryArchivalState:    updateTask.Config.HistoryArchivalState,
				HistoryArchivalUri:      updateTask.Config.HistoryArchivalUri,
				VisibilityArchivalState: updateTask.Config.VisibilityArchivalState,
				VisibilityArchivalUri:   updateTask.Config.VisibilityArchivalUri,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: updateTask.ReplicationConfig.ActiveClusterName,
				Clusters:          []string{clusterActive, clusterStandby},
			},
			ConfigVersion:               configVersion,
			FailoverNotificationVersion: 0,
			FailoverVersion:             failoverVersion,
		},
		IsGlobalNamespace: true,
	})
	outcome, err := s.namespaceReplicator.ExecuteWithOutcome(s.replicationEventContext(updateTask), updateTask, MutationApplyOptions{})
	s.Nil(err)
	s.Equal(ApplyOutcomeCreated, outcome)
	request := s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeCreated)
	s.Equal("CreateNamespaceRequest", request["request_type"])
	s.Equal("12", request["namespace"].(map[string]any)["config_version"])
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_UpdateConfig_UpdateActiveCluster() {
	id := uuid.NewString()
	name := "some random namespace test name"
	updateOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	updateState := enumspb.NAMESPACE_STATE_DEPRECATED
	updateDescription := "other random namespace test description"
	updateOwnerEmail := "other random namespace test owner"
	updatedData := map[string]string{"k": "v1"}
	updateRetention := 122 * time.Hour * 24
	updateHistoryArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateHistoryArchivalURI := "some updated history archival uri"
	updateVisibilityArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateVisibilityArchivalURI := "some updated visibility archival uri"
	updateClusterActive := "other random active cluster name"
	updateClusterStandby := "other random standby cluster name"
	updateConfigVersion := int64(1)
	updateFailoverVersion := int64(59)
	failoverTime := time.Now()
	failoverHistory := []*replicationpb.FailoverStatus{
		{
			FailoverTime:    timestamppb.New(failoverTime),
			FailoverVersion: 999,
		},
	}
	updateClusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: updateClusterActive,
		},
		{
			ClusterName: updateClusterStandby,
		},
	}
	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: updateOperation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:        name,
			State:       updateState,
			Description: updateDescription,
			OwnerEmail:  updateOwnerEmail,
			Data:        updatedData,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(updateRetention),
			HistoryArchivalState:          updateHistoryArchivalState,
			HistoryArchivalUri:            updateHistoryArchivalURI,
			VisibilityArchivalState:       updateVisibilityArchivalState,
			VisibilityArchivalUri:         updateVisibilityArchivalURI,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterActive,
			Clusters:          updateClusters,
		},
		ConfigVersion:   updateConfigVersion,
		FailoverVersion: updateFailoverVersion,
		FailoverHistory: failoverHistory,
	}

	s.namespaceReplicator.currentCluster = updateClusterStandby
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: id,
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterStandby,
			ClusterReplicationRamps: map[string]*persistencespb.NamespaceReplicationRamp{
				updateClusterActive: {
					StartTime: timestamppb.New(failoverTime),
					Duration:  durationpb.New(time.Hour),
				},
			},
		},
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: updateFailoverVersion,
	}, nil).Times(1)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), namespaceUpdateRequestMatcher(&persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          id,
				State:       updateTask.Info.State,
				Name:        updateTask.Info.Name,
				Description: updateTask.Info.Description,
				Owner:       updateTask.Info.OwnerEmail,
				Data:        updateTask.Info.Data,
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:               updateTask.Config.WorkflowExecutionRetentionTtl,
				HistoryArchivalState:    updateTask.Config.HistoryArchivalState,
				HistoryArchivalUri:      updateTask.Config.HistoryArchivalUri,
				VisibilityArchivalState: updateTask.Config.VisibilityArchivalState,
				VisibilityArchivalUri:   updateTask.Config.VisibilityArchivalUri,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: updateTask.ReplicationConfig.ActiveClusterName,
				Clusters:          []string{updateClusterActive, updateClusterStandby},
				FailoverHistory:   ConvertFailoverHistoryToPersistenceProto(failoverHistory),
			},
			ConfigVersion:               updateConfigVersion,
			FailoverNotificationVersion: updateFailoverVersion,
			FailoverVersion:             updateFailoverVersion,
		},
		IsGlobalNamespace:   true,
		NotificationVersion: updateFailoverVersion,
	}))
	err := s.namespaceReplicator.Execute(s.replicationEventContext(updateTask), updateTask)
	s.Nil(err)
	s.requireMetricOutcome(metricsOutcomeApplied, metricsOperationUpdate)
	request := s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeUpdated)
	s.Equal("UpdateNamespaceRequest", request["request_type"])
	s.Equal("1", request["namespace"].(map[string]any)["config_version"])
	s.InDelta(float64(updateFailoverVersion), request["notification_version"].(float64), 0)
	localPreMutation := s.processedLocalNamespacePreMutation()
	s.Equal("0", localPreMutation["config_version"])
	s.Equal(id, localPreMutation["info"].(map[string]any)["id"])
	s.Empty(localPreMutation["info"].(map[string]any)["name"])
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_UpdateConfig_NoUpdateActiveCluster() {
	id := uuid.NewString()
	name := "some random namespace test name"
	updateOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	updateState := enumspb.NAMESPACE_STATE_DEPRECATED
	updateDescription := "other random namespace test description"
	updateOwnerEmail := "other random namespace test owner"
	updatedData := map[string]string{"k": "v1"}
	updateRetention := 122 * time.Hour * 24
	updateHistoryArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateHistoryArchivalURI := "some updated history archival uri"
	updateVisibilityArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateVisibilityArchivalURI := "some updated visibility archival uri"
	updateClusterActive := "other random active cluster name"
	updateClusterStandby := "other random standby cluster name"
	updateConfigVersion := int64(1)
	updateFailoverVersion := int64(59)
	updateClusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: updateClusterActive,
		},
		{
			ClusterName: updateClusterStandby,
		},
	}
	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: updateOperation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:        name,
			State:       updateState,
			Description: updateDescription,
			OwnerEmail:  updateOwnerEmail,
			Data:        updatedData,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(updateRetention),
			HistoryArchivalState:          updateHistoryArchivalState,
			HistoryArchivalUri:            updateHistoryArchivalURI,
			VisibilityArchivalState:       updateVisibilityArchivalState,
			VisibilityArchivalUri:         updateVisibilityArchivalURI,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterActive,
			Clusters:          updateClusters,
		},
		ConfigVersion:   updateConfigVersion,
		FailoverVersion: updateFailoverVersion,
	}

	s.namespaceReplicator.currentCluster = updateClusterStandby
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: id,
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{},
		FailoverVersion:   updateFailoverVersion + 1,
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: updateFailoverVersion,
	}, nil).Times(1)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), namespaceUpdateRequestMatcher(&persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          id,
				State:       updateTask.Info.State,
				Name:        updateTask.Info.Name,
				Description: updateTask.Info.Description,
				Owner:       updateTask.Info.OwnerEmail,
				Data:        updateTask.Info.Data,
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:               updateTask.Config.WorkflowExecutionRetentionTtl,
				HistoryArchivalState:    updateTask.Config.HistoryArchivalState,
				HistoryArchivalUri:      updateTask.Config.HistoryArchivalUri,
				VisibilityArchivalState: updateTask.Config.VisibilityArchivalState,
				VisibilityArchivalUri:   updateTask.Config.VisibilityArchivalUri,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				Clusters: []string{updateClusterActive, updateClusterStandby},
			},
			ConfigVersion:               updateConfigVersion,
			FailoverNotificationVersion: 0,
			FailoverVersion:             updateFailoverVersion + 1,
		},
		IsGlobalNamespace:   true,
		NotificationVersion: updateFailoverVersion,
	}))
	err := s.namespaceReplicator.Execute(context.Background(), updateTask)
	s.Nil(err)
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_NoUpdateConfig_UpdateActiveCluster() {
	id := uuid.NewString()
	name := "some random namespace test name"
	updateOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	updateState := enumspb.NAMESPACE_STATE_DEPRECATED
	updateDescription := "other random namespace test description"
	updateOwnerEmail := "other random namespace test owner"
	updatedData := map[string]string{"k": "v1"}
	updateRetention := 122 * time.Hour * 24
	updateHistoryArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateHistoryArchivalURI := "some updated history archival uri"
	updateVisibilityArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateVisibilityArchivalURI := "some updated visibility archival uri"
	updateClusterActive := "other random active cluster name"
	updateClusterStandby := "other random standby cluster name"
	updateConfigVersion := int64(1)
	updateFailoverVersion := int64(59)
	updateClusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: updateClusterActive,
		},
		{
			ClusterName: updateClusterStandby,
		},
	}
	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: updateOperation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:        name,
			State:       updateState,
			Description: updateDescription,
			OwnerEmail:  updateOwnerEmail,
			Data:        updatedData,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(updateRetention),
			HistoryArchivalState:          updateHistoryArchivalState,
			HistoryArchivalUri:            updateHistoryArchivalURI,
			VisibilityArchivalState:       updateVisibilityArchivalState,
			VisibilityArchivalUri:         updateVisibilityArchivalURI,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterActive,
			Clusters:          updateClusters,
		},
		ConfigVersion:   updateConfigVersion,
		FailoverVersion: updateFailoverVersion,
	}

	s.namespaceReplicator.currentCluster = updateClusterStandby
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: id,
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{},
		ConfigVersion:     updateConfigVersion + 1,
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: updateFailoverVersion,
	}, nil).Times(1)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), namespaceUpdateRequestMatcher(&persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id: id,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: updateClusterActive,
			},
			ConfigVersion:               updateConfigVersion + 1,
			FailoverNotificationVersion: updateFailoverVersion,
			FailoverVersion:             updateFailoverVersion,
		},
		IsGlobalNamespace:   true,
		NotificationVersion: updateFailoverVersion,
	}))
	err := s.namespaceReplicator.Execute(context.Background(), updateTask)
	s.Nil(err)
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_NoUpdateConfig_NoUpdateActiveCluster() {
	id := uuid.NewString()
	name := "some random namespace test name"
	updateOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	updateState := enumspb.NAMESPACE_STATE_DEPRECATED
	updateDescription := "other random namespace test description"
	updateOwnerEmail := "other random namespace test owner"
	updatedData := map[string]string{"k": "v1"}
	updateRetention := 122 * time.Hour * 24
	updateHistoryArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateHistoryArchivalURI := "some updated history archival uri"
	updateVisibilityArchivalState := enumspb.ARCHIVAL_STATE_DISABLED
	updateVisibilityArchivalURI := "some updated visibility archival uri"
	updateClusterActive := "other random active cluster name"
	updateClusterStandby := "other random standby cluster name"
	updateConfigVersion := int64(1)
	updateFailoverVersion := int64(59)
	s.namespaceReplicator.dataMerger = NewDefaultMutationDataMerger(namespaceDataMergerFunc(func(
		currentData map[string]string,
		taskData map[string]string,
		currentVersion int64,
		taskVersion int64,
	) (map[string]string, bool) {
		s.Equal(updateConfigVersion+1, currentVersion)
		s.Equal(updateConfigVersion, taskVersion)
		return currentData, false
	}))
	updateClusters := []*replicationpb.ClusterReplicationConfig{
		{
			ClusterName: updateClusterActive,
		},
		{
			ClusterName: updateClusterStandby,
		},
	}
	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: updateOperation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:        name,
			State:       updateState,
			Description: updateDescription,
			OwnerEmail:  updateOwnerEmail,
			Data:        updatedData,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(updateRetention),
			HistoryArchivalState:          updateHistoryArchivalState,
			HistoryArchivalUri:            updateHistoryArchivalURI,
			VisibilityArchivalState:       updateVisibilityArchivalState,
			VisibilityArchivalUri:         updateVisibilityArchivalURI,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterActive,
			Clusters:          updateClusters,
		},
		ConfigVersion:   updateConfigVersion,
		FailoverVersion: updateFailoverVersion,
	}

	s.namespaceReplicator.currentCluster = updateClusterStandby
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: id,
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{},
		ConfigVersion:     updateConfigVersion + 1,
		FailoverVersion:   updateFailoverVersion + 1,
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: updateFailoverVersion,
	}, nil).Times(1)

	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Times(0)
	err := s.namespaceReplicator.Execute(s.replicationEventContext(updateTask), updateTask)
	s.Nil(err)
	s.requireMetricOutcome(metricsOutcomeNoChange, metricsOperationUpdate)
	s.Nil(s.processedPersistenceRequest(wideevents.NamespaceReplicationOutcomeNoChange))
	localPreMutation := s.processedLocalNamespacePreMutation()
	s.Equal("2", localPreMutation["config_version"])
	s.Equal("60", localPreMutation["failover_version"])
	s.Equal(id, localPreMutation["info"].(map[string]any)["id"])
}

// TestExecute_UpdateNamespaceTask_FailoverPropagatesNormalState verifies the
// self-heal path: a standby stuck at UNSPECIFIED gets State=NORMAL written from
// the next failover task.
func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_FailoverPropagatesNormalState() {
	id := uuid.NewString()
	name := "some random namespace test name"
	updateOperation := enumsspb.NAMESPACE_OPERATION_UPDATE
	updateState := enumspb.NAMESPACE_STATE_REGISTERED
	updateClusterActive := "other random active cluster name"
	updateClusterStandby := "other random standby cluster name"
	existingConfigVersion := int64(1)
	existingFailoverVersion := int64(10)
	updateFailoverVersion := int64(59)
	updateClusters := []*replicationpb.ClusterReplicationConfig{
		{ClusterName: updateClusterActive},
		{ClusterName: updateClusterStandby},
	}
	updateTask := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: updateOperation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:  name,
			State: updateState,
		},
		Config: &namespacepb.NamespaceConfig{},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: updateClusterActive,
			Clusters:          updateClusters,
			State:             enumspb.REPLICATION_STATE_NORMAL,
		},
		ConfigVersion:   existingConfigVersion, // no config bump
		FailoverVersion: updateFailoverVersion, // failover bump
	}

	s.namespaceReplicator.currentCluster = updateClusterStandby
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: name,
	}).Return(&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{Id: id},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
			State: enumspb.REPLICATION_STATE_UNSPECIFIED, // pre-fix stuck state
		},
		ConfigVersion:   existingConfigVersion,
		FailoverVersion: existingFailoverVersion,
	}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: updateFailoverVersion,
	}, nil).Times(1)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), namespaceUpdateRequestMatcher(&persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{Id: id},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: updateClusterActive,
				State:             enumspb.REPLICATION_STATE_NORMAL,
			},
			ConfigVersion:               existingConfigVersion,
			FailoverNotificationVersion: updateFailoverVersion,
			FailoverVersion:             updateFailoverVersion,
		},
		IsGlobalNamespace:   true,
		NotificationVersion: updateFailoverVersion,
	}))
	err := s.namespaceReplicator.Execute(context.Background(), updateTask)
	s.NoError(err)
}

func (s *namespaceReplicationTaskExecutorSuite) softDeletedNamespaceTask(
	operation enumsspb.NamespaceOperation,
	id string,
	name string,
	configVersion int64,
	restoreInfo *persistencespb.NamespaceRestoreInfo,
) *replicationspb.NamespaceTaskAttributes {
	return &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: operation,
		Id:                 id,
		Info: &namespacepb.NamespaceInfo{
			Name:  name,
			State: enumspb.NAMESPACE_STATE_SOFT_DELETED,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: durationpb.New(24 * time.Hour),
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: "some random active cluster name",
			Clusters: []*replicationpb.ClusterReplicationConfig{
				{ClusterName: "some random active cluster name"},
				{ClusterName: "some random standby cluster name"},
			},
		},
		ConfigVersion:   configVersion,
		FailoverVersion: 1,
		RestoreInfo:     restoreInfo,
	}
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_RegisterNamespaceTask_SoftDeleted() {
	id := uuid.NewString()
	name := "soft-deleted-namespace"
	restoreInfo := &persistencespb.NamespaceRestoreInfo{
		RestoreId:   "restore-id",
		HostCluster: "some random active cluster name",
		State:       enumspb.NAMESPACE_RESTORE_STATE_FAILED,
	}
	task := s.softDeletedNamespaceTask(enumsspb.NAMESPACE_OPERATION_CREATE, id, name, 3, restoreInfo)

	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: name}).Return(
		nil, &serviceerror.NamespaceNotFound{}).Times(1)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.CreateNamespaceRequest) (*persistence.CreateNamespaceResponse, error) {
			s.Equal(enumspb.NAMESPACE_STATE_SOFT_DELETED, request.Namespace.Info.State)
			s.True(proto.Equal(restoreInfo, request.Namespace.Info.RestoreInfo))
			return &persistence.CreateNamespaceResponse{ID: id}, nil
		})

	s.NoError(s.namespaceReplicator.Execute(s.T().Context(), task))
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_SoftDeleted() {
	id := uuid.NewString()
	name := "soft-deleted-namespace"
	restoreInfo := &persistencespb.NamespaceRestoreInfo{
		RestoreId:   "restore-id",
		HostCluster: "some random active cluster name",
		State:       enumspb.NAMESPACE_RESTORE_STATE_FAILED,
	}
	task := s.softDeletedNamespaceTask(enumsspb.NAMESPACE_OPERATION_UPDATE, id, name, 3, restoreInfo)

	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: name}).Return(
		&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:    id,
				Name:  name,
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{},
			ConfigVersion:     2,
			FailoverVersion:   1,
		}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: 10,
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
			s.Equal(enumspb.NAMESPACE_STATE_SOFT_DELETED, request.Namespace.Info.State)
			s.True(proto.Equal(restoreInfo, request.Namespace.Info.RestoreInfo))
			s.Equal(int64(3), request.Namespace.ConfigVersion)
			return nil
		})

	s.NoError(s.namespaceReplicator.Execute(s.T().Context(), task))
}

func (s *namespaceReplicationTaskExecutorSuite) TestExecute_UpdateNamespaceTask_StaleSoftDeleteIgnored() {
	id := uuid.NewString()
	name := "restored-namespace"
	task := s.softDeletedNamespaceTask(enumsspb.NAMESPACE_OPERATION_UPDATE, id, name, 3, nil)

	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: name}).Return(
		&persistence.GetNamespaceResponse{Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:    id,
				Name:  name,
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{},
			ConfigVersion:     4,
			FailoverVersion:   1,
		}, IsGlobalNamespace: true}, nil).Times(2)
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: 10,
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Times(0)

	s.NoError(s.namespaceReplicator.Execute(s.T().Context(), task))
}

// TestExecute_CreateNamespaceTask_MergerNormalizesAdoptedData creates a
// namespace this cluster does not have yet. The data merger still runs, with
// nothing local, so a deployment can normalize the data it adopts.
func (s *namespaceReplicationTaskExecutorSuite) TestExecute_CreateNamespaceTask_MergerNormalizesAdoptedData() {
	s.namespaceReplicator.dataMerger = NewDefaultMutationDataMerger(namespaceDataMergerFunc(func(
		currentData map[string]string,
		taskData map[string]string,
		currentVersion int64,
		taskVersion int64,
	) (map[string]string, bool) {
		s.Nil(currentData, "nothing is local yet")
		s.Less(currentVersion, taskVersion, "any incoming config version is newer than none")
		merged := maps.Clone(taskData)
		merged["adopted"] = "normalized"
		return merged, true
	}))
	task := &replicationspb.NamespaceTaskAttributes{
		NamespaceOperation: enumsspb.NAMESPACE_OPERATION_CREATE,
		Id:                 uuid.NewString(),
		Info: &namespacepb.NamespaceInfo{
			Name:  "adopted namespace",
			State: enumspb.NAMESPACE_STATE_REGISTERED,
			Data:  map[string]string{"k": "v"},
		},
		Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(24 * time.Hour)},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: "active",
			Clusters: []*replicationpb.ClusterReplicationConfig{
				{ClusterName: "active"},
				{ClusterName: s.namespaceReplicator.currentCluster},
			},
		},
	}
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: task.Info.Name}).Return(
		nil, &serviceerror.NamespaceNotFound{}).Times(1)
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.CreateNamespaceRequest) (*persistence.CreateNamespaceResponse, error) {
			s.Equal(map[string]string{"k": "v", "adopted": "normalized"}, request.Namespace.Info.Data)
			return &persistence.CreateNamespaceResponse{ID: task.GetId()}, nil
		})

	outcome, err := s.namespaceReplicator.ExecuteWithOutcome(s.replicationEventContext(task), task, MutationApplyOptions{})
	s.Require().NoError(err)
	s.Equal(ApplyOutcomeCreated, outcome)
}
