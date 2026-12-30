package frontend

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/operatorservice/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wciiface "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	chasmspb "go.temporal.io/server/api/chasm/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	clientmocks "go.temporal.io/server/client"
	historyclient "go.temporal.io/server/client/history"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/resourcetest"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	serviceerror2 "go.temporal.io/server/common/serviceerror"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/mockapi/operatorservicemock/v1"
	"go.temporal.io/server/common/testing/mocksdk"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/service/worker/dummy"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	adminHandlerSuite struct {
		suite.Suite
		*require.Assertions
		historyrequire.HistoryRequire
		protorequire.ProtoAssertions

		controller         *gomock.Controller
		mockResource       *resourcetest.Test
		mockHistoryClient  *historyservicemock.MockHistoryServiceClient
		mockNamespaceCache *namespace.MockRegistry

		mockExecutionMgr           *persistence.MockExecutionManager
		mockAdminVisibilityMgr     *manager.MockAdminVisibilityManager
		mockClusterMetadataManager *persistence.MockClusterMetadataManager
		mockClientFactory          *clientmocks.MockFactory
		mockAdminClient            *adminservicemock.MockAdminServiceClient
		mockMetadata               *cluster.MockMetadata
		mockProducer               *persistence.MockNamespaceReplicationQueue
		mockMatchingClient         *matchingservicemock.MockMatchingServiceClient
		mockSaMapper               *searchattribute.MockMapper

		namespace      namespace.Name
		namespaceID    namespace.ID
		namespaceEntry *namespace.Namespace

		currentClusterName string

		handler *AdminHandler
	}
)

func TestAdminHandlerSuite(t *testing.T) {
	s := new(adminHandlerSuite)
	suite.Run(t, s)
}

func (s *adminHandlerSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.HistoryRequire = historyrequire.New(s.T())

	s.namespace = "some random namespace name"
	s.namespaceID = "deadd0d0-c001-face-d00d-000000000000"
	s.namespaceEntry = namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{
			Name: s.namespace.String(),
			Id:   s.namespaceID.String(),
		},
		nil,
		false,
		nil,
		int64(100),
	)

	s.controller = gomock.NewController(s.T())
	s.mockResource = resourcetest.NewTest(s.controller, primitives.FrontendService)
	s.mockNamespaceCache = s.mockResource.NamespaceCache
	s.mockHistoryClient = s.mockResource.HistoryClient
	s.mockExecutionMgr = s.mockResource.ExecutionMgr
	s.mockClusterMetadataManager = s.mockResource.ClusterMetadataMgr
	s.mockClientFactory = s.mockResource.ClientFactory
	s.mockAdminClient = adminservicemock.NewMockAdminServiceClient(s.controller)
	s.mockMetadata = s.mockResource.ClusterMetadata
	s.mockMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	s.mockAdminVisibilityMgr = s.mockResource.AdminVisibilityManager
	s.mockProducer = persistence.NewMockNamespaceReplicationQueue(s.controller)
	s.mockMatchingClient = s.mockResource.MatchingClient

	mockSaMapperProvider := searchattribute.NewMockMapperProvider(s.controller)
	s.mockSaMapper = searchattribute.NewMockMapper(s.controller)
	mockSaMapperProvider.EXPECT().GetMapper(s.namespace).Return(s.mockSaMapper, nil).AnyTimes()

	persistenceConfig := &config.Persistence{
		NumHistoryShards: 1,
	}

	cfg := &Config{
		NumHistoryShards: 4,

		SearchAttributesNumberOfKeysLimit:     dynamicconfig.GetIntPropertyFnFilteredByNamespace(10),
		SearchAttributesSizeOfValueLimit:      dynamicconfig.GetIntPropertyFnFilteredByNamespace(10),
		SearchAttributesTotalSizeLimit:        dynamicconfig.GetIntPropertyFnFilteredByNamespace(10),
		VisibilityMaxPageSize:                 dynamicconfig.GetIntPropertyFnFilteredByNamespace(10),
		VisibilityAllowList:                   dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
		SuppressErrorSetSystemSearchAttribute: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
	}

	chasmRegistry := chasm.NewRegistry(s.mockResource.GetLogger())
	err := chasmRegistry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry()))
	s.NoError(err)

	saValidator := searchattribute.NewValidator(
		s.mockResource.GetSearchAttributesProvider(),
		mockSaMapperProvider,
		cfg.SearchAttributesNumberOfKeysLimit,
		cfg.SearchAttributesSizeOfValueLimit,
		cfg.SearchAttributesTotalSizeLimit,
		s.mockAdminVisibilityMgr,
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
		cfg.SuppressErrorSetSystemSearchAttribute,
		metrics.NoopMetricsHandler,
		log.NewNoopLogger(),
	)

	args := NewAdminHandlerArgs{
		persistenceConfig,
		cfg,
		s.mockResource.GetNamespaceReplicationQueue(),
		s.mockProducer,
		s.mockAdminVisibilityMgr,
		s.mockResource.GetLogger(),
		nil,
		s.mockResource.GetTaskManager(),
		s.mockResource.GetTaskManager(),
		s.mockResource.GetExecutionManager(),
		s.mockResource.GetClusterMetadataManager(),
		s.mockResource.GetMetadataManager(),
		s.mockResource.GetClientFactory(),
		s.mockResource.GetHistoryClient(),
		s.mockResource.GetSDKClientFactory(),
		s.mockResource.GetMembershipMonitor(),
		s.mockResource.GetHostInfoProvider(),
		s.mockResource.GetNamespaceRegistry(),
		mockSaMapperProvider,
		saValidator,
		s.mockMetadata,
		health.NewServer(),
		serialization.NewSerializer(),
		clock.NewRealTimeSource(),
		chasmRegistry,
		nsreplication.NewNoopDataMerger(),
		nil, // repair policy
		nil, // schedulerClient - not needed for most admin handler tests
		nil, // metricsHandler
		nil, // wciClient
		tasks.NewDefaultTaskCategoryRegistry(),
		s.mockResource.GetMatchingClient(),
		nsreplication.NewDefaultDeliveryPolicy(),
	}
	s.currentClusterName = "current-cluster"
	s.mockMetadata.EXPECT().GetCurrentClusterName().Return(s.currentClusterName).AnyTimes()
	s.mockExecutionMgr.EXPECT().GetName().Return("mock-execution-manager").AnyTimes()

	namespaceDLQHandler := NamespaceDLQHandlerProvider(
		s.mockMetadata,
		s.mockResource.GetMetadataManager(),
		nsreplication.NewNoopDataMerger(),
		nsreplication.NewDefaultAdmitter(),
		s.mockResource.GetNamespaceReplicationQueue(),
		s.mockResource.GetLogger(),
		testhooks.TestHooks{},
	)
	s.handler = NewAdminHandler(args, namespaceDLQHandler, nsreplication.NewMockMutationTaskExecutor(s.controller), nil)
	s.handler.Start()
}

func (s *adminHandlerSuite) TearDownTest() {
	s.controller.Finish()
	s.handler.Stop()
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_ShadowCompareOnly() {
	namespaceTask := &replicationspb.NamespaceTaskAttributes{Id: "namespace-id"}
	namespaceTaskPayload, err := nsreplication.MarshalNamespaceTask(namespaceTask)
	s.Require().NoError(err)

	response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		Shadow:                  true,
		NamespaceTaskPayload:    namespaceTaskPayload,
		ShadowLegacyTaskPayload: namespaceTaskPayload,
	})
	s.Require().NoError(err)
	s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH, response.GetOutcome())
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_ShadowMismatch() {
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := logger.StartCapture()
	s.handler.logger = logger
	namespaceTask := &replicationspb.NamespaceTaskAttributes{Id: "namespace-id"}
	namespaceTaskPayload, err := nsreplication.MarshalNamespaceTask(namespaceTask)
	s.Require().NoError(err)
	legacyPayload, err := nsreplication.MarshalNamespaceTask(&replicationspb.NamespaceTaskAttributes{Id: "legacy-namespace-id"})
	s.Require().NoError(err)

	response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		Shadow:                  true,
		NamespaceTaskPayload:    namespaceTaskPayload,
		ShadowLegacyTaskPayload: legacyPayload,
	})
	s.Require().NoError(err)
	s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MISMATCH, response.GetOutcome())
	capture.RequireContains(s.T(), testlogger.CapturedLogPattern{
		Level:   testlogger.Warn,
		Message: "namespace replication shadow receive mismatch",
		Tags: map[string]any{
			"reason":             "legacy_payload_mismatch",
			"differing_fields":   []string{"id"},
			"legacy_fingerprint": hex.EncodeToString(nsreplication.NamespaceTaskFingerprintFromPayload(legacyPayload)),
			"actual_fingerprint": hex.EncodeToString(nsreplication.NamespaceTaskFingerprintFromPayload(namespaceTaskPayload)),
		},
	})
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_ShadowUsesPayloadInsteadOfTypedTask() {
	payloadTask := &replicationspb.NamespaceTaskAttributes{Id: "payload-namespace-id"}
	namespaceTaskPayload, err := nsreplication.MarshalNamespaceTask(payloadTask)
	s.Require().NoError(err)

	response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		NamespaceTask:           &replicationspb.NamespaceTaskAttributes{Id: "typed-namespace-id"},
		Shadow:                  true,
		NamespaceTaskPayload:    namespaceTaskPayload,
		ShadowLegacyTaskPayload: namespaceTaskPayload,
	})
	s.Require().NoError(err)
	s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH, response.GetOutcome())
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_ShadowComparesDecodedPayloads() {
	canonicalPayload, err := nsreplication.MarshalNamespaceTask(
		&replicationspb.NamespaceTaskAttributes{Id: "namespace-id"},
	)
	s.Require().NoError(err)
	unknownField := protowire.AppendTag(nil, 100, protowire.VarintType)
	unknownField = protowire.AppendVarint(unknownField, 42)
	namespaceTaskPayload := append(unknownField, canonicalPayload...)
	namespaceTask := &replicationspb.NamespaceTaskAttributes{}
	s.Require().NoError(proto.Unmarshal(namespaceTaskPayload, namespaceTask))
	reencodedPayload, err := nsreplication.MarshalNamespaceTask(namespaceTask)
	s.Require().NoError(err)
	s.NotEqual(namespaceTaskPayload, reencodedPayload)

	response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		Shadow:                  true,
		NamespaceTaskPayload:    namespaceTaskPayload,
		ShadowLegacyTaskPayload: reencodedPayload,
	})
	s.Require().NoError(err)
	s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH, response.GetOutcome())
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_RejectsMissingPayload() {
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{name: "nil"},
		{name: "empty", payload: []byte{}},
	} {
		s.Run(tc.name, func() {
			_, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
				Shadow:               true,
				NamespaceTaskPayload: tc.payload,
			})
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
			s.Require().ErrorContains(err, "namespace_task_payload is required")
		})
	}
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_RejectsMalformedPayload() {
	namespaceTaskPayload := []byte{0xff}
	legacyPayload, err := nsreplication.MarshalNamespaceTask(&replicationspb.NamespaceTaskAttributes{Id: "namespace-id"})
	s.Require().NoError(err)
	_, err = s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		Shadow:                  true,
		NamespaceTaskPayload:    namespaceTaskPayload,
		ShadowLegacyTaskPayload: legacyPayload,
	})
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.Require().ErrorContains(err, "decode namespace_task_payload")
}

func (s *adminHandlerSuite) TestApplyNamespaceMutation_AuthoritativeRejectsMissingPayload() {
	_, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{})
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
}

func (s *adminHandlerSuite) TestApplyNamespaceMutationRejectsInvalidLegacyReference() {
	for _, tc := range []struct {
		name      string
		reference []byte
	}{
		{name: "missing"},
		{name: "malformed", reference: []byte{0xff}},
	} {
		s.Run(tc.name, func() {
			_, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
				Shadow:                  true,
				NamespaceTaskPayload:    []byte{0x12, 1, 'n'},
				ShadowLegacyTaskPayload: tc.reference,
			})
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
			s.Require().ErrorContains(err, "shadow_legacy_task_payload")
		})
	}
}

func (s *adminHandlerSuite) TestApplyNamespaceMutationDetectsLegacyDivergence() {
	for _, tc := range []struct {
		name   string
		mutate func(*replicationspb.NamespaceTaskAttributes)
		field  string
	}{
		{name: "field dropped by history converter", mutate: func(task *replicationspb.NamespaceTaskAttributes) {
			task.Info.Description = ""
		}, field: "info"},
		{name: "version changed", mutate: func(task *replicationspb.NamespaceTaskAttributes) {
			task.ConfigVersion++
		}, field: "config_version"},
		{name: "unknown field dropped", mutate: func(task *replicationspb.NamespaceTaskAttributes) {
			task.ProtoReflect().SetUnknown(nil)
		}, field: "unknown_fields"},
	} {
		s.Run(tc.name, func() {
			logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnExpectedErrorOnly)
			capture := logger.StartCapture()
			s.handler.logger = logger
			legacyTask := &replicationspb.NamespaceTaskAttributes{
				Id:            "namespace-id",
				Info:          &namespacepb.NamespaceInfo{Description: "frontend legacy value"},
				ConfigVersion: 42,
			}
			unknown := protowire.AppendTag(nil, 100, protowire.VarintType)
			legacyTask.ProtoReflect().SetUnknown(protowire.AppendVarint(unknown, 42))
			legacyPayload, err := nsreplication.MarshalNamespaceTask(legacyTask)
			s.Require().NoError(err)
			chasmTask := proto.Clone(legacyTask).(*replicationspb.NamespaceTaskAttributes)
			tc.mutate(chasmTask)
			chasmPayload, err := nsreplication.MarshalNamespaceTask(chasmTask)
			s.Require().NoError(err)

			response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
				Shadow:                  true,
				NamespaceTaskPayload:    chasmPayload,
				ShadowLegacyTaskPayload: legacyPayload,
			})
			s.Require().NoError(err)
			s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MISMATCH, response.GetOutcome())
			capture.RequireContains(s.T(), testlogger.CapturedLogPattern{
				Level:   testlogger.Warn,
				Message: "namespace replication shadow receive mismatch",
				Tags: map[string]any{
					"reason":           "legacy_payload_mismatch",
					"differing_fields": []string{tc.field},
				},
			})
		})
	}
}

func (s *adminHandlerSuite) TestApplyNamespaceMutationIgnoresTypedUnknownMapEncodingOrder() {
	// Field 100 represents a map known to the sender but unknown to this receiver.
	// Each map entry is a repeated length-delimited unknown field at the receiver.
	entry := func(key string) []byte {
		encoded := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), key)
		encoded = protowire.AppendString(protowire.AppendTag(encoded, 2, protowire.BytesType), "value")
		return protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), encoded)
	}
	legacyTask := &replicationspb.NamespaceTaskAttributes{Id: "namespace-id"}
	legacyTask.ProtoReflect().SetUnknown(append(entry("a"), entry("b")...))
	legacyPayload, err := nsreplication.MarshalNamespaceTask(legacyTask)
	s.Require().NoError(err)
	typedTask := proto.Clone(legacyTask).(*replicationspb.NamespaceTaskAttributes)
	typedTask.ProtoReflect().SetUnknown(append(entry("b"), entry("a")...))
	s.Require().False(proto.Equal(legacyTask, typedTask), "test must exercise unknown-map encoding differences")

	response, err := s.handler.ApplyNamespaceMutation(context.Background(), &adminservice.ApplyNamespaceMutationRequest{
		NamespaceTask:           typedTask,
		Shadow:                  true,
		NamespaceTaskPayload:    legacyPayload,
		ShadowLegacyTaskPayload: legacyPayload,
	})
	s.Require().NoError(err)
	s.Equal(adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH, response.GetOutcome())
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_Success() {
	var clusterName = "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		clusterName: {ClusterID: "cluster-id"},
	})
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return(nil)
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeSucceeded, details["outcome"])
	s.Equal(remoteClusterMutationRemoved, details["mutation"])
	s.Equal("cluster-id", details["remote_cluster_id"])
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_Error() {
	var clusterName = "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		clusterName: {},
	})
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return(nil)
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(fmt.Errorf("test error"))

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal(remoteClusterMutationUnknown, details["mutation"])
	s.NotNil(details["persistence_request"])
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_PanicEmitsFailure() {
	clusterName := "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockMetadata.EXPECT().GetAllClusterInfo().DoAndReturn(func() map[string]cluster.ClusterInformation {
		panic("test panic")
	})

	_, err := s.handler.RemoveRemoteCluster(
		context.Background(),
		&adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName},
	)
	s.Require().Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Internal", details["error_code"])
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_EventEmissionPanicCaptured() {
	clusterName := "cluster"
	s.handler.eventLogger = &panicRemoteClusterEventLogger{}
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockMetadata.EXPECT().GetAllClusterInfo().DoAndReturn(func() map[string]cluster.ClusterInformation {
		panic("handler panic")
	})

	_, err := s.handler.RemoveRemoteCluster(
		context.Background(),
		&adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName},
	)
	s.Require().Error(err)
	s.Contains(err.Error(), "event logger panic")
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_BlockedByGlobalNamespace() {
	var clusterName = "cluster"
	// The namespace lists both the current cluster and the cluster being
	// removed, so removing clusterName would sever a link the current cluster
	// relies on -> blocked.
	globalNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "global-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: s.currentClusterName,
			Clusters:          []string{s.currentClusterName, clusterName},
		},
		1,
	)
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{globalNS})

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	var failedPrecondition *serviceerror.FailedPrecondition
	s.Require().ErrorAs(err, &failedPrecondition)
	s.Contains(err.Error(), "global-ns")
}

// Test_RemoveRemoteCluster_OrphanedNamespaceDoesNotBlock covers the case that
// motivated adding the current-cluster membership check: the local registry
// holds a stale copy of a global namespace that references clusterName but that
// the current cluster is no longer a member of (e.g. left behind after a
// namespace migration re-homed the namespace). Removing clusterName cannot
// strand any replication the current cluster performs, so it must be allowed.
func (s *adminHandlerSuite) Test_RemoveRemoteCluster_OrphanedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	orphanedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "orphaned-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: "other",
			// References clusterName but NOT s.currentClusterName.
			Clusters: []string{"other", clusterName},
		},
		1,
	)
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{orphanedNS})
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

// Test_RemoveRemoteCluster_UnrelatedNamespaceDoesNotBlock covers the other half
// of the conjunction: the current cluster participates in a multi-cluster
// namespace, but that namespace does not involve the cluster being removed, so
// removing it endangers nothing.
func (s *adminHandlerSuite) Test_RemoveRemoteCluster_UnrelatedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	unrelatedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "unrelated-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: s.currentClusterName,
			// Includes the current cluster but NOT clusterName.
			Clusters: []string{s.currentClusterName, "another-cluster"},
		},
		1,
	)
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{unrelatedNS})
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_DeletedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	deletedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{
			Name:  "deleted-ns",
			State: enumspb.NAMESPACE_STATE_DELETED,
		},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: "other",
			Clusters:          []string{"other", clusterName},
		},
		1,
	)
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{deletedNS})
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *adminHandlerSuite) Test_RemoveRemoteCluster_LocalNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	localNS := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "temporal-system"},
		nil,
		clusterName,
	)
	s.mockNamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{localNS})
	s.mockClusterMetadataManager.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &adminservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_RecordFound_Success() {
	var rpcAddress = uuid.NewString()
	var frontendHTTPAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	var recordVersion int64 = 5
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			Version: recordVersion,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: recordVersion,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeSucceeded, details["outcome"])
	s.Equal(remoteClusterMutationUpdated, details["mutation"])
	s.Equal(remoteClusterTransitionUnchanged, details["requested_connection_transition"])
	s.Equal(remoteClusterTransitionUnchanged, details["requested_replication_transition"])
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_RecordNotFound_Success() {
	var rpcAddress = uuid.NewString()
	var frontendHTTPAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 10,
			HttpAddress:              frontendHTTPAddress,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockClusterMetadataManager.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ClusterNameConflict() {
	var rpcAddress = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              s.mockMetadata.GetCurrentClusterName(),
			HistoryShardCount:        0,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_FailoverVersionIncrementMismatch() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(1))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        0,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ShardCount_Invalid() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        5,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ShardCount_Multiple() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	var recordVersion int64 = 5

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        16,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			Version: recordVersion,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        16,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: recordVersion,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_GlobalNamespaceDisabled() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: false,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_InitialFailoverVersionConflict() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		uuid.NewString(): {InitialFailoverVersion: 0},
	})
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ShardCountZero() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        0,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Require().Error(err)
	var invalidArg *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArg)
	s.Contains(err.Error(), "HistoryShardCount must be positive")
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_EmptyRPCAddressWhenEnabled() {
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout("", gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress:               "",
		EnableRemoteClusterConnection: true,
	})
	s.Require().Error(err)
	var invalidArg *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArg)
	s.Contains(err.Error(), "RPCAddress must not be empty when Enabled=true")
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_DescribeCluster_Error() {
	var rpcAddress = uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		nil,
		fmt.Errorf("test error"),
	)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Unknown", details["error_code"])
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_PanicEmitsFailure() {
	rpcAddress := uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(
		gomock.Any(),
		&adminservice.DescribeClusterRequest{},
	).DoAndReturn(func(context.Context, *adminservice.DescribeClusterRequest, ...grpc.CallOption) (*adminservice.DescribeClusterResponse, error) {
		panic("test panic")
	})

	_, err := s.handler.AddOrUpdateRemoteCluster(
		context.Background(),
		&adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress},
	)
	s.Require().Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Internal", details["error_code"])
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_EventEmissionPanicCaptured() {
	rpcAddress := uuid.NewString()
	s.handler.eventLogger = &panicRemoteClusterEventLogger{}
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(
		gomock.Any(),
		&adminservice.DescribeClusterRequest{},
	).DoAndReturn(func(context.Context, *adminservice.DescribeClusterRequest, ...grpc.CallOption) (*adminservice.DescribeClusterResponse, error) {
		panic("handler panic")
	})

	_, err := s.handler.AddOrUpdateRemoteCluster(
		context.Background(),
		&adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress},
	)
	s.Require().Error(err)
	s.Contains(err.Error(), "event logger panic")
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_GetClusterMetadata_Error() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		fmt.Errorf("test error"),
	)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_SaveClusterMetadata_Error() {
	var rpcAddress = uuid.NewString()
	var frontendHTTPAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockClusterMetadataManager.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(false, fmt.Errorf("test error"))
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.Error(err)
}

func (s *adminHandlerSuite) Test_AddOrUpdateRemoteCluster_SaveClusterMetadata_NotApplied_Error() {
	var rpcAddress = uuid.NewString()
	var frontendHTTPAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockAdminClient,
	)
	s.mockAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockClusterMetadataManager.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              frontendHTTPAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(false, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &adminservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *adminHandlerSuite) Test_DescribeCluster_CurrentCluster_Success() {
	var clusterID = uuid.NewString()
	clusterName := s.mockMetadata.GetCurrentClusterName()
	s.mockResource.HostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("test"))
	s.mockResource.MembershipMonitor.EXPECT().GetReachableMembers().Return(nil, nil)
	s.mockResource.HistoryServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.HistoryServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.FrontendServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.FrontendServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.MatchingServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.MatchingServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.WorkerServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.WorkerServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockAdminVisibilityMgr.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			ClusterMetadata: &persistencespb.ClusterMetadata{
				ClusterName:              clusterName,
				HistoryShardCount:        0,
				ClusterId:                clusterID,
				FailoverVersionIncrement: 0,
				InitialFailoverVersion:   0,
				IsGlobalNamespaceEnabled: true,
			},
			Version: 1,
		}, nil)

	resp, err := s.handler.DescribeCluster(context.Background(), &adminservice.DescribeClusterRequest{})
	s.NoError(err)
	s.Equal(resp.GetClusterName(), clusterName)
	s.Equal(resp.GetClusterId(), clusterID)
	s.Equal(resp.GetHistoryShardCount(), int32(0))
	s.Equal(resp.GetFailoverVersionIncrement(), int64(0))
	s.Equal(resp.GetInitialFailoverVersion(), int64(0))
	s.True(resp.GetIsGlobalNamespaceEnabled())
}

func (s *adminHandlerSuite) Test_DescribeCluster_NonCurrentCluster_Success() {
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.HostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("test"))
	s.mockResource.MembershipMonitor.EXPECT().GetReachableMembers().Return(nil, nil)
	s.mockResource.HistoryServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.HistoryServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.FrontendServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.FrontendServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.MatchingServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.MatchingServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockResource.WorkerServiceResolver.EXPECT().Members().Return([]membership.HostInfo{})
	s.mockResource.WorkerServiceResolver.EXPECT().MemberCount().Return(0)
	s.mockAdminVisibilityMgr.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
	s.mockClusterMetadataManager.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			ClusterMetadata: &persistencespb.ClusterMetadata{
				ClusterName:              clusterName,
				HistoryShardCount:        0,
				ClusterId:                clusterID,
				FailoverVersionIncrement: 0,
				InitialFailoverVersion:   0,
				IsGlobalNamespaceEnabled: true,
			},
			Version: 1,
		}, nil)

	resp, err := s.handler.DescribeCluster(context.Background(), &adminservice.DescribeClusterRequest{ClusterName: clusterName})
	s.NoError(err)
	s.Equal(resp.GetClusterName(), clusterName)
	s.Equal(resp.GetClusterId(), clusterID)
	s.Equal(resp.GetHistoryShardCount(), int32(0))
	s.Equal(resp.GetFailoverVersionIncrement(), int64(0))
	s.Equal(resp.GetInitialFailoverVersion(), int64(0))
	s.True(resp.GetIsGlobalNamespaceEnabled())
}

func (s *adminHandlerSuite) Test_ListClusters_Success() {
	var pageSize int32 = 1

	s.mockClusterMetadataManager.EXPECT().ListClusterMetadata(gomock.Any(), &persistence.ListClusterMetadataRequest{
		PageSize: int(pageSize),
	}).Return(
		&persistence.ListClusterMetadataResponse{
			ClusterMetadata: []*persistence.GetClusterMetadataResponse{
				{
					ClusterMetadata: &persistencespb.ClusterMetadata{ClusterName: "test"},
				},
			}}, nil)

	resp, err := s.handler.ListClusters(context.Background(), &adminservice.ListClustersRequest{
		PageSize: pageSize,
	})
	s.NoError(err)
	s.Equal(1, len(resp.Clusters))
	s.Equal(0, len(resp.GetNextPageToken()))
}

func (s *adminHandlerSuite) TestStreamWorkflowReplicationMessages_ClientToServerBroken() {
	clientClusterShardID := historyclient.ClusterShardID{
		ClusterID: rand.Int31(),
		ShardID:   rand.Int31(),
	}
	serverClusterShardID := historyclient.ClusterShardID{
		ClusterID: rand.Int31(),
		ShardID:   rand.Int31(),
	}
	clusterShardMD := historyclient.EncodeClusterShardMD(
		clientClusterShardID,
		serverClusterShardID,
	)
	ctx := metadata.NewIncomingContext(context.Background(), clusterShardMD)
	clientCluster := adminservicemock.NewMockAdminService_StreamWorkflowReplicationMessagesServer(s.controller)
	clientCluster.EXPECT().Context().Return(ctx).AnyTimes()
	serverCluster := historyservicemock.NewMockHistoryService_StreamWorkflowReplicationMessagesClient(s.controller)
	s.mockHistoryClient.EXPECT().StreamWorkflowReplicationMessages(gomock.Any()).Return(serverCluster, nil)
	serverCluster.EXPECT().CloseSend().AnyTimes()

	waitGroupStart := sync.WaitGroup{}
	waitGroupStart.Add(2)
	waitGroupEnd := sync.WaitGroup{}
	waitGroupEnd.Add(2)
	channel := make(chan struct{})

	clientCluster.EXPECT().Recv().DoAndReturn(func() (*adminservice.StreamWorkflowReplicationMessagesRequest, error) {
		waitGroupStart.Done()
		waitGroupStart.Wait()

		defer waitGroupEnd.Done()
		return nil, serviceerror.NewUnavailable("random error")
	})
	serverCluster.EXPECT().Recv().DoAndReturn(func() (*historyservice.StreamWorkflowReplicationMessagesResponse, error) {
		waitGroupStart.Done()
		waitGroupStart.Wait()

		defer waitGroupEnd.Done()
		<-channel
		return nil, serviceerror.NewInternal("random error")
	})
	_ = s.handler.StreamWorkflowReplicationMessages(clientCluster)
	close(channel)
	waitGroupEnd.Wait()
}

func (s *adminHandlerSuite) TestStreamWorkflowReplicationMessages_ServerToClientBroken() {
	clientClusterShardID := historyclient.ClusterShardID{
		ClusterID: rand.Int31(),
		ShardID:   rand.Int31(),
	}
	serverClusterShardID := historyclient.ClusterShardID{
		ClusterID: rand.Int31(),
		ShardID:   rand.Int31(),
	}
	clusterShardMD := historyclient.EncodeClusterShardMD(
		clientClusterShardID,
		serverClusterShardID,
	)
	ctx := metadata.NewIncomingContext(context.Background(), clusterShardMD)
	clientCluster := adminservicemock.NewMockAdminService_StreamWorkflowReplicationMessagesServer(s.controller)
	clientCluster.EXPECT().Context().Return(ctx).AnyTimes()
	serverCluster := historyservicemock.NewMockHistoryService_StreamWorkflowReplicationMessagesClient(s.controller)
	s.mockHistoryClient.EXPECT().StreamWorkflowReplicationMessages(gomock.Any()).Return(serverCluster, nil)
	serverCluster.EXPECT().CloseSend().AnyTimes()

	waitGroupStart := sync.WaitGroup{}
	waitGroupStart.Add(2)
	waitGroupEnd := sync.WaitGroup{}
	waitGroupEnd.Add(2)
	channel := make(chan struct{})

	clientCluster.EXPECT().Recv().DoAndReturn(func() (*adminservice.StreamWorkflowReplicationMessagesRequest, error) {
		waitGroupStart.Done()
		waitGroupStart.Wait()

		defer waitGroupEnd.Done()
		<-channel
		return nil, serviceerror.NewUnavailable("random error")
	})

	s.mockHistoryClient.EXPECT().DescribeHistoryHost(gomock.Any(), &historyservice.DescribeHistoryHostRequest{ShardId: serverClusterShardID.ShardID}).Return(&historyservice.DescribeHistoryHostResponse{}, nil)
	serverCluster.EXPECT().Recv().DoAndReturn(func() (*historyservice.StreamWorkflowReplicationMessagesResponse, error) {
		waitGroupStart.Done()
		waitGroupStart.Wait()

		defer waitGroupEnd.Done()
		return nil, serviceerror2.NewShardOwnershipLost("host1", "host2")
	})
	_ = s.handler.StreamWorkflowReplicationMessages(clientCluster)
	close(channel)
	waitGroupEnd.Wait()
}

func (s *adminHandlerSuite) TestGetNamespace_WithIDSuccess() {
	namespaceID := "someId"
	restoreInfo := &persistencespb.NamespaceRestoreInfo{
		RestoreId:   "restore-id",
		HostCluster: cluster.TestCurrentClusterName,
		State:       enumspb.NAMESPACE_RESTORE_STATE_RUNNING,
		StartTime:   timestamppb.New(time.Unix(100, 0)),
	}
	nsResponse := &persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			FailoverVersion: 1,
			Info: &persistencespb.NamespaceInfo{
				Id:          namespaceID,
				Name:        "another random namespace name",
				State:       enumspb.NAMESPACE_STATE_DELETED,
				Data:        make(map[string]string),
				RestoreInfo: restoreInfo,
			},
			Config: &persistencespb.NamespaceConfig{
				Retention: timestamp.DurationFromDays(2),
				BadBinaries: &namespacepb.BadBinaries{
					Binaries: map[string]*namespacepb.BadBinaryInfo{},
				}},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestAlternativeClusterName,
				Clusters: []string{
					cluster.TestCurrentClusterName,
					cluster.TestAlternativeClusterName,
				},
			},
			FailoverNotificationVersion: 0,
		},
	}
	s.mockResource.MetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		ID: namespaceID,
	}).Return(nsResponse, nil)
	resp, err := s.handler.GetNamespace(context.Background(), &adminservice.GetNamespaceRequest{
		Attributes: &adminservice.GetNamespaceRequest_Id{
			Id: namespaceID,
		},
	})
	s.NoError(err)
	s.Equal(namespaceID, resp.GetInfo().GetId())
	protorequire.ProtoEqual(s.T(), restoreInfo, resp.GetRestoreInfo())
}

func (s *adminHandlerSuite) TestGetNamespace_WithNameSuccess() {
	namespaceName := "some name"
	namespaceId := "some id"
	nsResponse := &persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			FailoverVersion: 1,
			Info: &persistencespb.NamespaceInfo{
				Id:    namespaceId,
				Name:  namespaceName,
				State: enumspb.NAMESPACE_STATE_DELETED,
				Data:  make(map[string]string)},
			Config: &persistencespb.NamespaceConfig{
				Retention: timestamp.DurationFromDays(2),
				BadBinaries: &namespacepb.BadBinaries{
					Binaries: map[string]*namespacepb.BadBinaryInfo{},
				}},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestAlternativeClusterName,
				Clusters: []string{
					cluster.TestCurrentClusterName,
					cluster.TestAlternativeClusterName,
				},
			},
			FailoverNotificationVersion: 0,
		},
	}
	s.mockResource.MetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{
		Name: namespaceName,
	}).Return(nsResponse, nil)
	resp, err := s.handler.GetNamespace(context.Background(), &adminservice.GetNamespaceRequest{
		Attributes: &adminservice.GetNamespaceRequest_Namespace{
			Namespace: namespaceName,
		},
	})
	s.NoError(err)
	s.Equal(namespaceId, resp.GetInfo().GetId())
	s.Equal(namespaceName, resp.GetInfo().GetName())
	s.Equal(cluster.TestAlternativeClusterName, resp.GetReplicationConfig().GetActiveClusterName())
}

func (s *adminHandlerSuite) TestGetNamespace_EmptyRequest() {
	v := &adminservice.GetNamespaceRequest{}
	_, err := s.handler.GetNamespace(context.Background(), v)
	s.Equal(errRequestNotSet, err)
}

// tdbg namespace replication verify compares replicas through GetNamespace, so
// a replicated field missing from the response would compare equal on every
// cluster and drift in it would go unreported.
func (s *adminHandlerSuite) TestGetNamespace_ReturnsReplicatedFields() {
	at := timestamppb.New(time.Unix(123, 0))
	detail := &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id: "namespace-id", Name: "namespace", State: enumspb.NAMESPACE_STATE_REGISTERED,
			Description: "description", Owner: "owner@example.com", Data: map[string]string{"key": "value"},
			RestoreInfo: &persistencespb.NamespaceRestoreInfo{RestoreId: "restore-id"},
		},
		Config: &persistencespb.NamespaceConfig{
			Retention: timestamp.DurationFromDays(1), ArchivalBucket: "source-local",
			BadBinaries: &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{
				"checksum": {Reason: "bad", Operator: "operator", CreateTime: at},
			}},
			HistoryArchivalState: enumspb.ARCHIVAL_STATE_ENABLED, HistoryArchivalUri: "s3://history",
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_ENABLED, VisibilityArchivalUri: "s3://visibility",
			CustomSearchAttributeAliases: map[string]string{"Alias": "Keyword01"},
			WorkflowRules:                map[string]*rulespb.WorkflowRule{"source-local": {}},
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: "cluster-a", State: enumspb.REPLICATION_STATE_NORMAL,
			Clusters:        []string{"cluster-a", "cluster-b"},
			FailoverHistory: []*persistencespb.FailoverStatus{{FailoverTime: at, FailoverVersion: 20}},
			ClusterReplicationRamps: map[string]*persistencespb.NamespaceReplicationRamp{
				"cluster-b": {StartTime: at, Duration: timestamp.DurationFromDays(1)},
			},
		},
		ConfigVersion: 10, FailoverVersion: 20, FailoverNotificationVersion: 30, FailoverEndTime: at,
	}
	// Every field is populated, so a field that starts replicating is compared
	// below; schema additions must extend the fixture, even source-local ones.
	for _, message := range []proto.Message{detail, detail.Info, detail.Config, detail.ReplicationConfig, detail.ReplicationConfig.FailoverHistory[0]} {
		reflected := message.ProtoReflect()
		fields := reflected.Descriptor().Fields()
		for i := range fields.Len() {
			s.True(reflected.Has(fields.Get(i)), "populate %s in the replicated fields fixture", fields.Get(i).FullName())
		}
	}
	s.mockResource.MetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{ID: "namespace-id"}).
		Return(&persistence.GetNamespaceResponse{Namespace: detail, IsGlobalNamespace: true}, nil)

	resp, err := s.handler.GetNamespace(context.Background(), &adminservice.GetNamespaceRequest{
		Attributes: &adminservice.GetNamespaceRequest_Id{Id: "namespace-id"},
	})
	s.NoError(err)

	transmitted := nsreplication.NamespaceDetailToTaskAttributes(enumsspb.NAMESPACE_OPERATION_UPDATE, detail)
	expected := &adminservice.GetNamespaceResponse{
		Info:              proto.CloneOf(transmitted.Info),
		Config:            transmitted.Config,
		ReplicationConfig: transmitted.ReplicationConfig,
		ConfigVersion:     transmitted.ConfigVersion,
		FailoverVersion:   transmitted.FailoverVersion,
		FailoverHistory:   transmitted.FailoverHistory,
		IsGlobalNamespace: true,
		RestoreInfo:       transmitted.RestoreInfo,
		RepairScope:       &adminservice.NamespaceRepairScope{},
	}
	expected.Info.Id = transmitted.Id
	s.ProtoEqual(expected, resp)
}

func (s *adminHandlerSuite) TestGetDLQTasks() {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{
			name: "success",
			err:  nil,
		},
		{
			name: "failed to get dlq tasks",
			err:  serviceerror.NewNotFound("failed to get dlq tasks"),
		},
	} {
		s.Run(tc.name, func() {
			blob := &commonpb.DataBlob{}
			expectation := s.mockHistoryClient.EXPECT().GetDLQTasks(gomock.Any(), &historyservice.GetDLQTasksRequest{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  int32(tasks.CategoryTransfer.ID()),
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				PageSize:      1,
				NextPageToken: []byte{13},
			})
			if tc.err != nil {
				expectation.Return(nil, tc.err)
			} else {
				expectation.Return(&historyservice.GetDLQTasksResponse{
					DlqTasks: []*commonspb.HistoryDLQTask{
						{
							Metadata: &commonspb.HistoryDLQTaskMetadata{
								MessageId: 21,
							},
							Payload: &commonspb.HistoryTask{
								ShardId: 34,
								Blob:    blob,
							},
						},
					},
					NextPageToken: []byte{55},
				}, nil)
			}
			response, err := s.handler.GetDLQTasks(context.Background(), &adminservice.GetDLQTasksRequest{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  int32(tasks.CategoryTransfer.ID()),
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				PageSize:      1,
				NextPageToken: []byte{13},
			})
			if tc.err != nil {
				s.ErrorIs(err, tc.err)
				return
			}
			s.NoError(err)
			s.Equal(&adminservice.GetDLQTasksResponse{
				DlqTasks: []*commonspb.HistoryDLQTask{
					{
						Metadata: &commonspb.HistoryDLQTaskMetadata{
							MessageId: 21,
						},
						Payload: &commonspb.HistoryTask{
							ShardId: 34,
							Blob:    blob,
						},
					},
				},
				NextPageToken: []byte{55},
			}, response)
		})
	}
}

func (s *adminHandlerSuite) TestPurgeDLQTasks() {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{
			name: "Success",
			err:  nil,
		},
		{
			name: "WorkflowExecutionFailed",
			err:  serviceerror.NewNotFound("example sdk workflow start failure"),
		},
	} {
		s.Run(tc.name, func() {
			mockSdkClient := mocksdk.NewMockClient(s.controller)
			s.mockResource.SDKClientFactory.EXPECT().GetSystemClient().Return(mockSdkClient)
			expectation := mockSdkClient.EXPECT().ExecuteWorkflow(
				gomock.Any(),
				gomock.Any(),
				dlq.WorkflowName,
				dlq.WorkflowParams{
					WorkflowType: dlq.WorkflowTypeDelete,
					DeleteParams: dlq.DeleteParams{
						Key: dlq.Key{
							TaskCategoryID: tasks.CategoryTransfer.ID(),
							SourceCluster:  "test-source-cluster",
							TargetCluster:  "test-target-cluster",
						},
						MaxMessageID: 42,
					},
				},
			)
			if tc.err != nil {
				expectation.Return(nil, tc.err)
			} else {
				run := mocksdk.NewMockWorkflowRun(s.controller)
				run.EXPECT().GetRunID().Return("test-run-id")
				expectation.Return(run, nil)
			}
			response, err := s.handler.PurgeDLQTasks(context.Background(), &adminservice.PurgeDLQTasksRequest{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  int32(tasks.CategoryTransfer.ID()),
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{
					MessageId: 42,
				},
			})
			if tc.err != nil {
				s.ErrorIs(err, tc.err)
				return
			}
			s.NoError(err)
			s.NotNil(response)
			var token adminservice.DLQJobToken
			err = token.Unmarshal(response.JobToken)
			s.NoError(err)
			s.Equal("manage-dlq-tasks-1_test-source-cluster_test-target-cluster_aG2oua8T", token.WorkflowId)
			s.Equal("test-run-id", token.RunId)
		})
	}
}

func (s *adminHandlerSuite) TestPurgeDLQTasks_ClusterNotSet() {
	_, err := s.handler.PurgeDLQTasks(context.Background(), &adminservice.PurgeDLQTasksRequest{
		DlqKey: &commonspb.HistoryDLQKey{
			TaskCategory:  1,
			SourceCluster: "",
			TargetCluster: "test-target-cluster",
		},
		InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{
			MessageId: 42,
		},
	})
	s.Error(err)
	s.Equal(codes.InvalidArgument, serviceerror.ToStatus(err).Code())
	s.ErrorContains(err, errSourceClusterNotSet.Error())
}

func (s *adminHandlerSuite) TestDescribeDLQJob() {
	workflowID := "test-workflow-id"
	runID := "test-run-id"
	defaultMergeQueryResponse := dlq.ProgressQueryResponse{
		MaxMessageIDToProcess:  0,
		LastProcessedMessageID: 0,
		WorkflowType:           dlq.WorkflowTypeMerge,
		DlqKey: dlq.Key{
			TaskCategoryID: 1,
			SourceCluster:  "test-source-cluster",
			TargetCluster:  "test-target-cluster",
		},
	}
	defaultPurgeQueryResponse := dlq.ProgressQueryResponse{
		MaxMessageIDToProcess:  0,
		LastProcessedMessageID: 0,
		WorkflowType:           dlq.WorkflowTypeDelete,
		DlqKey: dlq.Key{
			TaskCategoryID: 1,
			SourceCluster:  "test-source-cluster",
			TargetCluster:  "test-target-cluster",
		},
	}
	defaultWorkflowExecution := &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}
	for _, tc := range []struct {
		name                  string
		err                   error
		progressQueryResponse dlq.ProgressQueryResponse
		workflowExecution     *workflowservice.DescribeWorkflowExecutionResponse
		expectedResponse      *adminservice.DescribeDLQJobResponse
	}{
		{
			name:                  "MergeRunning",
			err:                   nil,
			progressQueryResponse: defaultMergeQueryResponse,
			workflowExecution:     defaultWorkflowExecution,
			expectedResponse: &adminservice.DescribeDLQJobResponse{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  1,
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				OperationType:          enumsspb.DLQ_OPERATION_TYPE_MERGE,
				OperationState:         enumsspb.DLQ_OPERATION_STATE_RUNNING,
				MaxMessageId:           0,
				LastProcessedMessageId: 0,
			},
		},
		{
			name:                  "MergeFinished",
			err:                   nil,
			progressQueryResponse: defaultMergeQueryResponse,
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				},
			},
			expectedResponse: &adminservice.DescribeDLQJobResponse{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  1,
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				OperationType:          enumsspb.DLQ_OPERATION_TYPE_MERGE,
				OperationState:         enumsspb.DLQ_OPERATION_STATE_COMPLETED,
				MaxMessageId:           0,
				LastProcessedMessageId: 0,
			},
		},
		{
			name:                  "MergeFailed",
			err:                   nil,
			progressQueryResponse: defaultMergeQueryResponse,
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
				},
			},
			expectedResponse: &adminservice.DescribeDLQJobResponse{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  1,
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				OperationType:          enumsspb.DLQ_OPERATION_TYPE_MERGE,
				OperationState:         enumsspb.DLQ_OPERATION_STATE_FAILED,
				MaxMessageId:           0,
				LastProcessedMessageId: 0,
			},
		},
		{
			name:                  "DeleteRunning",
			err:                   nil,
			progressQueryResponse: defaultPurgeQueryResponse,
			workflowExecution:     defaultWorkflowExecution,
			expectedResponse: &adminservice.DescribeDLQJobResponse{
				DlqKey: &commonspb.HistoryDLQKey{
					TaskCategory:  1,
					SourceCluster: "test-source-cluster",
					TargetCluster: "test-target-cluster",
				},
				OperationType:          enumsspb.DLQ_OPERATION_TYPE_PURGE,
				OperationState:         enumsspb.DLQ_OPERATION_STATE_RUNNING,
				MaxMessageId:           0,
				LastProcessedMessageId: 0,
			},
		},
	} {
		s.Run(tc.name, func() {
			jobToken := adminservice.DLQJobToken{
				WorkflowId: workflowID,
				RunId:      runID,
			}
			mockSdkClient := mocksdk.NewMockClient(s.controller)
			s.mockResource.SDKClientFactory.EXPECT().GetSystemClient().Return(mockSdkClient)
			describeExpectation := mockSdkClient.EXPECT().DescribeWorkflowExecution(
				gomock.Any(),
				workflowID,
				runID,
			)
			queryExpectation := mockSdkClient.EXPECT().QueryWorkflow(
				gomock.Any(),
				workflowID,
				runID,
				dlq.QueryTypeProgress,
			)
			mockValue := mocksdk.NewMockEncodedValue(s.controller)
			mockValue.EXPECT().Get(gomock.Any()).Do(func(result any) {
				*(result.(*dlq.ProgressQueryResponse)) = tc.progressQueryResponse
			})
			queryExpectation.Return(mockValue, nil)
			if tc.err != nil {
				describeExpectation.Return(nil, tc.err)
			} else {
				describeExpectation.Return(tc.workflowExecution, nil)
			}
			jobTokenBytes, _ := jobToken.Marshal()
			response, err := s.handler.DescribeDLQJob(context.Background(), &adminservice.DescribeDLQJobRequest{
				JobToken: jobTokenBytes,
			})
			if tc.err != nil {
				s.ErrorIs(err, tc.err)
				return
			}
			s.NoError(err)
			s.ProtoEqual(tc.expectedResponse, response)
		})
	}
}

func (s *adminHandlerSuite) TestDescribeDLQJob_InvalidJobToken() {
	_, err := s.handler.DescribeDLQJob(context.Background(), &adminservice.DescribeDLQJobRequest{JobToken: []byte("invalid_token")})
	s.Error(err)
	s.ErrorContains(err, "Invalid DLQ job token")

}

func (s *adminHandlerSuite) TestCancelDLQJob() {
	for _, tc := range []struct {
		name              string
		terminateErr      error
		describeErr       error
		workflowExecution *workflowservice.DescribeWorkflowExecutionResponse
		terminateCalls    int
		expectedCancelled bool
	}{
		{
			name:         "SuccessForRunningWorkflow",
			terminateErr: nil,
			describeErr:  nil,
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				},
			},
			terminateCalls:    1,
			expectedCancelled: true,
		},
		{
			name:         "SuccessForCompletedWorkflow",
			terminateErr: nil,
			describeErr:  nil,
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				},
			},
			terminateCalls:    0,
			expectedCancelled: false,
		},
		{
			name:         "TerminateWorkflowFailed",
			terminateErr: serviceerror.NewNotFound("example sdk terminate workflow failure"),
			describeErr:  nil,
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				},
			},
			terminateCalls:    1,
			expectedCancelled: false,
		},
		{
			name:         "DescribeWorkflowFailed",
			terminateErr: nil,
			describeErr:  serviceerror.NewNotFound("example sdk describe workflow failure"),
			workflowExecution: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				},
			},
			terminateCalls:    0,
			expectedCancelled: false,
		},
	} {
		s.Run(tc.name, func() {
			workflowID := "test-workflow-id"
			runID := "test-run-id"
			jobToken := adminservice.DLQJobToken{
				WorkflowId: workflowID,
				RunId:      runID,
			}
			mockSdkClient := mocksdk.NewMockClient(s.controller)
			s.mockResource.SDKClientFactory.EXPECT().GetSystemClient().Return(mockSdkClient)
			describeExpectation := mockSdkClient.EXPECT().DescribeWorkflowExecution(
				gomock.Any(),
				workflowID,
				runID,
			)
			terminateExpectation := mockSdkClient.EXPECT().TerminateWorkflow(
				gomock.Any(),
				workflowID,
				runID,
				"test-reason",
			)
			terminateExpectation.Return(tc.terminateErr).Times(tc.terminateCalls)
			if tc.describeErr != nil {
				describeExpectation.Return(nil, tc.describeErr)
			} else {
				describeExpectation.Return(tc.workflowExecution, nil)
			}
			jobTokenBytes, _ := jobToken.Marshal()
			response, err := s.handler.CancelDLQJob(context.Background(), &adminservice.CancelDLQJobRequest{
				JobToken: jobTokenBytes,
				Reason:   "test-reason",
			})
			if tc.describeErr != nil {
				s.ErrorIs(err, tc.describeErr)
				return
			}
			if tc.terminateErr != nil {
				s.ErrorIs(err, tc.terminateErr)
				return
			}
			s.NoError(err)
			s.NotNil(response)
			s.Equal(tc.expectedCancelled, response.Canceled)
		})
	}
}

func (s *adminHandlerSuite) TestCancelDLQJob_InvalidJobToken() {
	_, err := s.handler.CancelDLQJob(context.Background(), &adminservice.CancelDLQJobRequest{JobToken: []byte("invalid_token"), Reason: "test-reason"})
	s.Error(err)
	s.ErrorContains(err, "Invalid DLQ job token")
}

func (s *adminHandlerSuite) TestAddDLQTasks_Ok() {
	s.mockHistoryClient.EXPECT().AddTasks(gomock.Any(), &historyservice.AddTasksRequest{
		ShardId: 13,
		Tasks: []*historyservice.AddTasksRequest_Task{
			{
				CategoryId: 21,
				Blob: &commonpb.DataBlob{
					EncodingType: enumspb.ENCODING_TYPE_PROTO3,
					Data:         []byte("test-data"),
				},
			},
		},
	}).Return(nil, nil)
	_, err := s.handler.AddTasks(context.Background(), &adminservice.AddTasksRequest{
		ShardId: 13,
		Tasks: []*adminservice.AddTasksRequest_Task{
			{
				CategoryId: 21,
				Blob: &commonpb.DataBlob{
					EncodingType: enumspb.ENCODING_TYPE_PROTO3,
					Data:         []byte("test-data"),
				},
			},
		},
	})
	s.NoError(err)
}

func (s *adminHandlerSuite) TestAddDLQTasks_Err() {
	s.mockHistoryClient.EXPECT().AddTasks(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
	_, err := s.handler.AddTasks(context.Background(), &adminservice.AddTasksRequest{})
	s.ErrorIs(err, assert.AnError)
}

func (s *adminHandlerSuite) TestListQueues_Ok() {
	s.mockHistoryClient.EXPECT().ListQueues(gomock.Any(), &historyservice.ListQueuesRequest{
		QueueType:     int32(persistence.QueueTypeHistoryDLQ),
		PageSize:      0,
		NextPageToken: nil,
	}).Return(&historyservice.ListQueuesResponse{
		Queues: []*historyservice.ListQueuesResponse_QueueInfo{
			{
				QueueName:    "testQueue",
				MessageCount: 100,
			},
		},
	}, nil)
	resp, err := s.handler.ListQueues(context.Background(), &adminservice.ListQueuesRequest{
		QueueType:     int32(persistence.QueueTypeHistoryDLQ),
		PageSize:      0,
		NextPageToken: nil,
	})
	s.NoError(err)
	s.Equal("testQueue", resp.Queues[0].QueueName)
	s.Equal(int64(100), resp.Queues[0].MessageCount)

}

func (s *adminHandlerSuite) TestListQueues_Err() {
	s.mockHistoryClient.EXPECT().ListQueues(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
	_, err := s.handler.ListQueues(context.Background(), &adminservice.ListQueuesRequest{})
	s.ErrorIs(err, assert.AnError)
}

func (s *adminHandlerSuite) TestForceUnloadTaskQueuePartition() {
	handler := s.handler
	ctx := context.Background()
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(s.namespaceID, nil).AnyTimes()

	type test struct {
		Name     string
		Request  *adminservice.ForceUnloadTaskQueuePartitionRequest
		Expected error
	}
	// request validation tests
	errorCases := []test{
		{
			Name:     "nil request",
			Request:  nil,
			Expected: &serviceerror.InvalidArgument{Message: "Request is nil."},
		},
		{
			Name:     "empty request",
			Request:  &adminservice.ForceUnloadTaskQueuePartitionRequest{},
			Expected: &serviceerror.InvalidArgument{Message: "Namespace is not set on request."},
		},
	}
	for _, test := range errorCases {
		s.T().Run(test.Name, func(t *testing.T) {
			resp, err := handler.ForceUnloadTaskQueuePartition(ctx, test.Request)
			s.Equal(test.Expected, err)
			s.Nil(resp)
		})
	}

	// valid request
	tqPartitionRequest := &taskqueuespb.TaskQueuePartition{
		TaskQueue:     "hello-world",
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
	}

	// request-response structures for mocking matching
	matchingMockRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId:        s.namespaceID.String(),
		TaskQueuePartition: tqPartitionRequest,
	}
	matchingMockResponse := &matchingservice.ForceUnloadTaskQueuePartitionResponse{
		WasLoaded: true,
	}
	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(ctx, matchingMockRequest).Return(matchingMockResponse, nil).Times(1)

	resp, err := handler.ForceUnloadTaskQueuePartition(ctx, &adminservice.ForceUnloadTaskQueuePartitionRequest{
		Namespace:          s.namespace.String(),
		TaskQueuePartition: tqPartitionRequest,
	})

	s.NoError(err)
	s.NotNil(resp)
	s.True(resp.WasLoaded)
}

func (s *adminHandlerSuite) TestDescribeTaskQueuePartition() {
	handler := s.handler
	ctx := context.Background()
	unversioned := " "
	buildID := "blx"

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(s.namespaceID, nil).AnyTimes()

	type test struct {
		Name     string
		Request  *adminservice.DescribeTaskQueuePartitionRequest
		Expected error
	}
	// request validation tests
	errorCases := []test{
		{
			Name:     "nil request",
			Request:  nil,
			Expected: &serviceerror.InvalidArgument{Message: "Request is nil."},
		},
		{
			Name:     "empty request",
			Request:  &adminservice.DescribeTaskQueuePartitionRequest{},
			Expected: &serviceerror.InvalidArgument{Message: "Namespace is not set on request."},
		},
	}
	for _, test := range errorCases {
		s.T().Run(test.Name, func(t *testing.T) {
			resp, err := handler.DescribeTaskQueuePartition(ctx, test.Request)
			s.Equal(test.Expected, err)
			s.Nil(resp)
		})
	}

	// request on a partition with buildIds
	tqPartitionRequest := &taskqueuespb.TaskQueuePartition{
		TaskQueue:     "hello-world",
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
	}
	buildIdRequest := &taskqueuepb.TaskQueueVersionSelection{
		BuildIds:    []string{unversioned, buildID},
		Unversioned: true,
		AllActive:   true,
	}

	// request-response structures for mocking matching
	matchingMockRequest := &matchingservice.DescribeTaskQueuePartitionRequest{
		NamespaceId:                   s.namespaceID.String(),
		TaskQueuePartition:            tqPartitionRequest,
		Versions:                      buildIdRequest,
		ReportStats:                   true,
		ReportPollers:                 true,
		ReportInternalTaskQueueStatus: true,
	}
	unversionedPhysicalTaskQueueInfo := &taskqueuespb.PhysicalTaskQueueInfo{
		Pollers: []*taskqueuepb.PollerInfo(nil),
		TaskQueueStats: &taskqueuepb.TaskQueueStats{
			ApproximateBacklogCount: 0,
			ApproximateBacklogAge:   nil,
			TasksAddRate:            0,
			TasksDispatchRate:       0,
		},
		InternalTaskQueueStatus: []*taskqueuespb.InternalTaskQueueStatus{&taskqueuespb.InternalTaskQueueStatus{
			ReadLevel: 0,
			AckLevel:  0,
			TaskIdBlock: &taskqueuepb.TaskIdBlock{
				StartId: 0,
				EndId:   0,
			},
			LoadedTasks: 0,
		}},
	}
	versionedPhysicalTaskQueueInfo := &taskqueuespb.PhysicalTaskQueueInfo{
		Pollers: []*taskqueuepb.PollerInfo(nil),
		TaskQueueStats: &taskqueuepb.TaskQueueStats{
			ApproximateBacklogCount: 100,
			ApproximateBacklogAge:   nil,
			TasksAddRate:            10.21,
			TasksDispatchRate:       10.50,
		},
		InternalTaskQueueStatus: []*taskqueuespb.InternalTaskQueueStatus{&taskqueuespb.InternalTaskQueueStatus{
			ReadLevel: 1,
			AckLevel:  1,
			TaskIdBlock: &taskqueuepb.TaskIdBlock{
				StartId: 1,
				EndId:   1000,
			},
			LoadedTasks: 10,
		}},
	}

	matchingMockResponse := &matchingservice.DescribeTaskQueuePartitionResponse{
		VersionsInfoInternal: map[string]*taskqueuespb.TaskQueueVersionInfoInternal{
			unversioned: {
				PhysicalTaskQueueInfo: unversionedPhysicalTaskQueueInfo,
			},
			buildID: {
				PhysicalTaskQueueInfo: versionedPhysicalTaskQueueInfo,
			},
		},
	}
	s.mockMatchingClient.EXPECT().DescribeTaskQueuePartition(ctx, matchingMockRequest).Return(matchingMockResponse, nil).Times(1)

	resp, err := handler.DescribeTaskQueuePartition(ctx, &adminservice.DescribeTaskQueuePartitionRequest{
		Namespace:          s.namespace.String(),
		TaskQueuePartition: tqPartitionRequest,
		BuildIds:           buildIdRequest,
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Equal(2, len(resp.VersionsInfoInternal))

	s.validatePhysicalTaskQueueInfo(unversionedPhysicalTaskQueueInfo, resp.VersionsInfoInternal[unversioned].GetPhysicalTaskQueueInfo())
	s.validatePhysicalTaskQueueInfo(versionedPhysicalTaskQueueInfo, resp.VersionsInfoInternal[buildID].GetPhysicalTaskQueueInfo())
}

func (s *adminHandlerSuite) TestImportWorkflowExecution_NoSearchAttributes() {
	tv := testvars.New(s.T()).WithNamespaceName(s.namespace).WithNamespaceID(s.namespaceID)

	serializer := serialization.NewSerializer()
	generator := test.InitializeHistoryEventGenerator(tv.NamespaceName(), tv.NamespaceID(), tv.Any().Int64())

	// Generate random history.
	var historyBatches []*commonpb.DataBlob
	for generator.HasNextVertex() {
		events := generator.GetNextVertices()
		var historyEvents []*historypb.HistoryEvent
		for _, event := range events {
			historyEvent := event.GetData().(*historypb.HistoryEvent)
			historyEvents = append(historyEvents, historyEvent)
		}
		historyBatch, err := serializer.SerializeEvents(historyEvents)
		s.NoError(err)
		historyBatches = append(historyBatches, historyBatch)
	}

	s.mockNamespaceCache.EXPECT().GetNamespaceID(tv.NamespaceName()).Return(tv.NamespaceID(), nil)

	s.mockHistoryClient.EXPECT().ImportWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *historyservice.ImportWorkflowExecutionRequest, opts ...grpc.CallOption) (*historyservice.ImportWorkflowExecutionResponse, error) {
		s.Equal(tv.NamespaceID().String(), request.NamespaceId)
		s.Equal(historyBatches, request.HistoryBatches, "history batches shouldn't be reserialized because there is no search attributes")
		return &historyservice.ImportWorkflowExecutionResponse{}, nil
	})
	_, err := s.handler.ImportWorkflowExecution(context.Background(), &adminservice.ImportWorkflowExecutionRequest{
		Namespace:      tv.NamespaceName().String(),
		Execution:      tv.WorkflowExecution(),
		HistoryBatches: historyBatches,
		VersionHistory: nil,
		Token:          nil,
	})
	s.NoError(err)
}

func (s *adminHandlerSuite) TestImportWorkflowExecution_WithAliasedSearchAttributes() {
	tv := testvars.New(s.T()).WithNamespaceName(s.namespace).WithNamespaceID(s.namespaceID)

	serializer := serialization.NewSerializer()

	subTests := []struct {
		Name        string
		SaName      string
		ExpectedErr error
	}{
		{
			Name:        "valid SA alias",
			SaName:      "AliasOfKeyword01",
			ExpectedErr: nil,
		},
		{
			Name:        "invalid SA alias",
			SaName:      "InvalidAlias",
			ExpectedErr: &serviceerror.InvalidArgument{},
		},
		{
			Name:        "invalid SA field",
			SaName:      "AliasOfInvalidField",
			ExpectedErr: &serviceerror.InvalidArgument{},
		},
	}
	for _, subTest := range subTests {
		s.T().Run(subTest.Name, func(t *testing.T) {
			generator := test.InitializeHistoryEventGenerator(tv.NamespaceName(), tv.NamespaceID(), tv.Any().Int64())
			saValue := tv.Any().Payload()
			aliasedSas := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				subTest.SaName: saValue,
			}}

			// Generate random history and set search attributes for all events that have search_attributes field.
			var historyBatches []*commonpb.DataBlob
			eventsWithSasCount := 0
			for generator.HasNextVertex() {
				events := generator.GetNextVertices()
				var historyEvents []*historypb.HistoryEvent
				for _, event := range events {
					historyEvent := event.GetData().(*historypb.HistoryEvent)
					eventHasSas := searchattribute.SetToEvent(historyEvent, aliasedSas)
					if eventHasSas {
						eventsWithSasCount++
					}
					historyEvents = append(historyEvents, historyEvent)
				}
				historyBatch, err := serializer.SerializeEvents(historyEvents)
				s.NoError(err)
				historyBatches = append(historyBatches, historyBatch)
			}
			if subTest.ExpectedErr != nil {
				// Import will fail fast on first event and won't check other events.
				eventsWithSasCount = 1
			}

			s.mockNamespaceCache.EXPECT().GetNamespaceID(tv.NamespaceName()).Return(tv.NamespaceID(), nil)
			s.mockAdminVisibilityMgr.EXPECT().GetIndexName().Return(tv.IndexName()).Times(eventsWithSasCount)

			// Mock mapper remove alias from alias name.
			s.mockSaMapper.EXPECT().GetFieldName(gomock.Any(), tv.NamespaceName().String()).DoAndReturn(func(alias string, nsName string) (string, error) {
				if after, ok := strings.CutPrefix(alias, "AliasOf"); ok {
					return after, nil
				}
				return "", serviceerror.NewInvalidArgument("unknown alias")
			}).Times(eventsWithSasCount)

			s.mockResource.SearchAttributesProvider.EXPECT().GetSearchAttributes(tv.IndexName(), gomock.Any()).Return(searchattribute.TestNameTypeMap(), nil).Times(eventsWithSasCount)

			if subTest.ExpectedErr != nil {
				s.mockSaMapper.EXPECT().GetAlias(gomock.Any(), tv.NamespaceName().String()).Return("", serviceerror.NewInvalidArgument(""))
			} else {
				s.mockAdminVisibilityMgr.EXPECT().ValidateCustomSearchAttributes(gomock.Any()).Return(nil, nil).Times(eventsWithSasCount)
				s.mockHistoryClient.EXPECT().ImportWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *historyservice.ImportWorkflowExecutionRequest, opts ...grpc.CallOption) (*historyservice.ImportWorkflowExecutionResponse, error) {
					s.Equal(tv.NamespaceID().String(), request.NamespaceId)
					for _, historyBatch := range request.HistoryBatches {
						events, err := serializer.DeserializeEvents(historyBatch)
						s.NoError(err)
						for _, event := range events {
							unaliasedSas, eventHasSas := searchattribute.GetFromEvent(event)
							if eventHasSas {
								s.NotNil(unaliasedSas, "search attributes must be set on every event with search_attributes field")
								s.Len(unaliasedSas.GetIndexedFields(), 1, "only 1 search attribute must be set")
								s.ProtoEqual(saValue, unaliasedSas.GetIndexedFields()["Keyword01"])
							}
						}
					}
					return &historyservice.ImportWorkflowExecutionResponse{}, nil
				})
			}
			_, err := s.handler.ImportWorkflowExecution(context.Background(), &adminservice.ImportWorkflowExecutionRequest{
				Namespace:      tv.NamespaceName().String(),
				Execution:      tv.WorkflowExecution(),
				HistoryBatches: historyBatches,
				VersionHistory: nil,
				Token:          nil,
			})
			if subTest.ExpectedErr == nil {
				s.NoError(err)
			} else {
				s.Error(err)
				s.ErrorAs(err, &subTest.ExpectedErr)
			}
		})
	}
}

func (s *adminHandlerSuite) TestImportWorkflowExecution_WithNonAliasedSearchAttributes() {
	tv := testvars.New(s.T()).WithNamespaceName(s.namespace).WithNamespaceID(s.namespaceID)

	serializer := serialization.NewSerializer()
	subTests := []struct {
		Name        string
		SaName      string
		ExpectedErr error
	}{
		{
			Name:        "valid SA field",
			SaName:      "CustomKeywordField",
			ExpectedErr: nil,
		},
		{
			Name:        "invalid SA field",
			SaName:      "InvalidField",
			ExpectedErr: &serviceerror.InvalidArgument{},
		},
	}
	for _, subTest := range subTests {
		s.T().Run(subTest.Name, func(t *testing.T) {
			generator := test.InitializeHistoryEventGenerator(tv.NamespaceName(), tv.NamespaceID(), tv.Any().Int64())
			saValue := tv.Any().Payload()
			aliasedSas := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				subTest.SaName: saValue,
			}}

			// Generate random history and set search attributes for all events that have search_attributes field.
			var historyBatches []*commonpb.DataBlob
			eventsWithSasCount := 0
			for generator.HasNextVertex() {
				events := generator.GetNextVertices()
				var historyEvents []*historypb.HistoryEvent
				for _, event := range events {
					historyEvent := event.GetData().(*historypb.HistoryEvent)
					eventHasSas := searchattribute.SetToEvent(historyEvent, aliasedSas)
					if eventHasSas {
						eventsWithSasCount++
					}
					historyEvents = append(historyEvents, historyEvent)
				}
				historyBatch, err := serializer.SerializeEvents(historyEvents)
				s.NoError(err)
				historyBatches = append(historyBatches, historyBatch)
			}
			if subTest.ExpectedErr != nil {
				// Import will fail fast on first event and won't check other events.
				eventsWithSasCount = 1
			}

			s.mockNamespaceCache.EXPECT().GetNamespaceID(tv.NamespaceName()).Return(tv.NamespaceID(), nil)
			s.mockAdminVisibilityMgr.EXPECT().GetIndexName().Return(tv.IndexName()).Times(eventsWithSasCount)

			s.mockResource.SearchAttributesProvider.EXPECT().GetSearchAttributes(tv.IndexName(), gomock.Any()).Return(searchattribute.TestEsNameTypeMap(), nil).Times(eventsWithSasCount)

			// Mock mapper returns error because field name is not an alias.
			s.mockSaMapper.EXPECT().GetFieldName(gomock.Any(), tv.NamespaceName().String()).DoAndReturn(func(alias string, nsName string) (string, error) {
				return "", serviceerror.NewInvalidArgument("unknown alias")
			}).Times(eventsWithSasCount)

			if subTest.ExpectedErr != nil {
				s.mockSaMapper.EXPECT().GetAlias(gomock.Any(), tv.NamespaceName().String()).Return("", serviceerror.NewInvalidArgument(""))
			} else {
				s.mockAdminVisibilityMgr.EXPECT().ValidateCustomSearchAttributes(gomock.Any()).Return(nil, nil).Times(eventsWithSasCount)
				s.mockHistoryClient.EXPECT().ImportWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *historyservice.ImportWorkflowExecutionRequest, opts ...grpc.CallOption) (*historyservice.ImportWorkflowExecutionResponse, error) {
					s.Equal(tv.NamespaceID().String(), request.NamespaceId)
					for _, historyBatch := range request.HistoryBatches {
						events, err := serializer.DeserializeEvents(historyBatch)
						s.NoError(err)
						for _, event := range events {
							unaliasedSas, eventHasSas := searchattribute.GetFromEvent(event)
							if eventHasSas {
								s.NotNil(unaliasedSas, "search attributes must be set on every event with search_attributes field")
								s.Len(unaliasedSas.GetIndexedFields(), 1, "only 1 search attribute must be set")
								s.ProtoEqual(saValue, unaliasedSas.GetIndexedFields()["CustomKeywordField"])
							}
						}
					}
					return &historyservice.ImportWorkflowExecutionResponse{}, nil
				})
			}

			_, err := s.handler.ImportWorkflowExecution(context.Background(), &adminservice.ImportWorkflowExecutionRequest{
				Namespace:      tv.NamespaceName().String(),
				Execution:      tv.WorkflowExecution(),
				HistoryBatches: historyBatches,
				VersionHistory: nil,
				Token:          nil,
			})
			if subTest.ExpectedErr == nil {
				s.NoError(err)
			} else {
				s.Error(err)
				s.ErrorAs(err, &subTest.ExpectedErr)
			}
		})
	}
}

func (s *adminHandlerSuite) validatePhysicalTaskQueueInfo(expectedPhysicalTaskQueueInfo *taskqueuespb.PhysicalTaskQueueInfo,
	responsePhysicalTaskQueueInfo *taskqueuespb.PhysicalTaskQueueInfo) {

	s.Equal(expectedPhysicalTaskQueueInfo.GetPollers(), responsePhysicalTaskQueueInfo.GetPollers())
	s.Equal(expectedPhysicalTaskQueueInfo.GetTaskQueueStats(), responsePhysicalTaskQueueInfo.GetTaskQueueStats())
	s.Equal(expectedPhysicalTaskQueueInfo.GetInternalTaskQueueStatus(), responsePhysicalTaskQueueInfo.GetInternalTaskQueueStatus())
}

// fakeSchedulerClient is a minimal test double for SchedulerServiceClient.
// Only MigrateToWorkflow is implemented; other methods panic if called.
type fakeSchedulerClient struct {
	migrateToWorkflowFn func(context.Context, *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error)
}

func (f *fakeSchedulerClient) CreateSchedule(context.Context, *schedulerpb.CreateScheduleRequest, ...grpc.CallOption) (*schedulerpb.CreateScheduleResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) UpdateSchedule(context.Context, *schedulerpb.UpdateScheduleRequest, ...grpc.CallOption) (*schedulerpb.UpdateScheduleResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) PatchSchedule(context.Context, *schedulerpb.PatchScheduleRequest, ...grpc.CallOption) (*schedulerpb.PatchScheduleResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) DeleteSchedule(context.Context, *schedulerpb.DeleteScheduleRequest, ...grpc.CallOption) (*schedulerpb.DeleteScheduleResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) DescribeSchedule(context.Context, *schedulerpb.DescribeScheduleRequest, ...grpc.CallOption) (*schedulerpb.DescribeScheduleResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) ListScheduleMatchingTimes(context.Context, *schedulerpb.ListScheduleMatchingTimesRequest, ...grpc.CallOption) (*schedulerpb.ListScheduleMatchingTimesResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) CreateFromMigrationState(_ context.Context, _ *schedulerpb.CreateFromMigrationStateRequest, _ ...grpc.CallOption) (*schedulerpb.CreateFromMigrationStateResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) CreateSentinel(context.Context, *schedulerpb.CreateSentinelRequest, ...grpc.CallOption) (*schedulerpb.CreateSentinelResponse, error) {
	panic("not implemented")
}
func (f *fakeSchedulerClient) MigrateToWorkflow(ctx context.Context, req *schedulerpb.MigrateToWorkflowRequest, _ ...grpc.CallOption) (*schedulerpb.MigrateToWorkflowResponse, error) {
	return f.migrateToWorkflowFn(ctx, req)
}

func (s *adminHandlerSuite) TestMigrateScheduleToWorkflow() {
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: s.namespaceID.String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: s.namespace.String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: legacyscheduler.WorkflowIDPrefix + "test-schedule",
			},
		},
	}).Return(nil, serviceerror.NewNotFound("workflow not found"))

	var capturedReq *schedulerpb.MigrateToWorkflowRequest
	fake := &fakeSchedulerClient{
		migrateToWorkflowFn: func(_ context.Context, req *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			capturedReq = req
			return &schedulerpb.MigrateToWorkflowResponse{}, nil
		},
	}
	s.handler.schedulerClient = fake

	resp, err := s.handler.MigrateSchedule(context.Background(), &adminservice.MigrateScheduleRequest{
		Namespace:  s.namespace.String(),
		ScheduleId: "test-schedule",
		Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW,
		Identity:   "test-identity",
		RequestId:  "test-request-id",
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Equal(s.namespaceID.String(), capturedReq.NamespaceId)
	s.Equal("test-schedule", capturedReq.ScheduleId)
	s.Equal("test-identity", capturedReq.Identity)
	s.Equal("test-request-id", capturedReq.RequestId)
}

func (s *adminHandlerSuite) TestMigrateScheduleToWorkflowExistingWorkflow() {
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: s.namespaceID.String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: s.namespace.String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: legacyscheduler.WorkflowIDPrefix + "test-schedule",
			},
		},
	}).Return(&historyservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Type:   &commonpb.WorkflowType{Name: legacyscheduler.WorkflowType},
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}, nil)

	var capturedReq *schedulerpb.MigrateToWorkflowRequest
	fake := &fakeSchedulerClient{
		migrateToWorkflowFn: func(_ context.Context, req *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			capturedReq = req
			return &schedulerpb.MigrateToWorkflowResponse{}, nil
		},
	}
	s.handler.schedulerClient = fake

	resp, err := s.handler.MigrateSchedule(context.Background(), &adminservice.MigrateScheduleRequest{
		Namespace:  s.namespace.String(),
		ScheduleId: "test-schedule",
		Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW,
		Identity:   "test-identity",
		RequestId:  "test-request-id",
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Equal(s.namespaceID.String(), capturedReq.NamespaceId)
	s.Equal("test-schedule", capturedReq.ScheduleId)
	s.Equal("test-identity", capturedReq.Identity)
	s.Equal("test-request-id", capturedReq.RequestId)
}

func (s *adminHandlerSuite) TestMigrateScheduleToWorkflowBlockedByWorkflowSentinel() {
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: s.namespaceID.String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: s.namespace.String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: legacyscheduler.WorkflowIDPrefix + "test-schedule",
			},
		},
	}).Return(&historyservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Type:      &commonpb.WorkflowType{Name: dummy.DummyWFTypeName},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime: timestamppb.New(time.Now()),
		},
	}, nil)

	fake := &fakeSchedulerClient{
		migrateToWorkflowFn: func(context.Context, *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			s.Fail("scheduler migration should not be called")
			return nil, nil
		},
	}
	s.handler.schedulerClient = fake

	_, err := s.handler.MigrateSchedule(context.Background(), &adminservice.MigrateScheduleRequest{
		Namespace:  s.namespace.String(),
		ScheduleId: "test-schedule",
		Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW,
		Identity:   "test-identity",
		RequestId:  "test-request-id",
	})
	s.ErrorIs(err, chasmscheduler.ErrSentinelBlocked)
	var unavailableErr *serviceerror.Unavailable
	s.ErrorAs(err, &unavailableErr)
}

// A dummy sentinel completes after its idle window rather than disappearing, and stays
// describable for the namespace's whole retention period. Blocking on it would stall rollback
// for days instead of the minutes the sentinel is meant to reserve, so a closed sentinel must
// not block.
func (s *adminHandlerSuite) TestMigrateScheduleToWorkflowClosedSentinelDoesNotBlock() {
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: s.namespaceID.String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: s.namespace.String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: legacyscheduler.WorkflowIDPrefix + "test-schedule",
			},
		},
	}).Return(&historyservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Type:      &commonpb.WorkflowType{Name: dummy.DummyWFTypeName},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			StartTime: timestamppb.New(time.Now().Add(-chasmscheduler.SentinelIdleTime)),
			CloseTime: timestamppb.New(time.Now()),
		},
	}, nil)

	var capturedReq *schedulerpb.MigrateToWorkflowRequest
	fake := &fakeSchedulerClient{
		migrateToWorkflowFn: func(_ context.Context, req *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			capturedReq = req
			return &schedulerpb.MigrateToWorkflowResponse{}, nil
		},
	}
	s.handler.schedulerClient = fake

	resp, err := s.handler.MigrateSchedule(context.Background(), &adminservice.MigrateScheduleRequest{
		Namespace:  s.namespace.String(),
		ScheduleId: "test-schedule",
		Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW,
		Identity:   "test-identity",
		RequestId:  "test-request-id",
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Require().NotNil(capturedReq)
	s.Equal("test-schedule", capturedReq.ScheduleId)
}

func (s *adminHandlerSuite) TestMigrateScheduleToWorkflowError() {
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: s.namespaceID.String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: s.namespace.String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: legacyscheduler.WorkflowIDPrefix + "nonexistent",
			},
		},
	}).Return(nil, serviceerror.NewNotFound("workflow not found"))

	fake := &fakeSchedulerClient{
		migrateToWorkflowFn: func(_ context.Context, _ *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			return nil, serviceerror.NewNotFound("schedule not found")
		},
	}
	s.handler.schedulerClient = fake

	_, err := s.handler.MigrateSchedule(context.Background(), &adminservice.MigrateScheduleRequest{
		Namespace:  s.namespace.String(),
		ScheduleId: "nonexistent",
		Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW,
		Identity:   "test-identity",
		RequestId:  "test-request-id",
	})
	s.Error(err)
	var notFoundErr *serviceerror.NotFound
	s.ErrorAs(err, &notFoundErr)
}

func (s *adminHandlerSuite) TestGetTaskQueueUserData() {
	handler := s.handler
	ctx := context.Background()

	type testCase struct {
		Name     string
		Request  *adminservice.GetTaskQueueUserDataRequest
		Expected error
	}

	// Validation error cases — no mock setup needed.
	errorCases := []testCase{
		{
			Name:     "nil request",
			Request:  nil,
			Expected: &serviceerror.InvalidArgument{Message: "Request is nil."},
		},
		{
			Name:     "empty namespace",
			Request:  &adminservice.GetTaskQueueUserDataRequest{},
			Expected: &serviceerror.InvalidArgument{Message: "Namespace is not set on request."},
		},
	}
	for _, tc := range errorCases {
		s.Run(tc.Name, func() {
			resp, err := handler.GetTaskQueueUserData(ctx, tc.Request)
			s.Equal(tc.Expected, err)
			s.Nil(resp)
		})
	}

	// Namespace registry error is propagated before matching is called.
	s.Run("namespace not found", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespace.ID(""), serviceerror.NewNotFound("Namespace nonexistent is not found."))
		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace: "nonexistent",
			TaskQueue: "my-queue",
		})
		s.Error(err)
		s.Nil(resp)
	})

	// Task queue name starting with /_sys/ is rejected by tqid.NewTaskQueueFamily before matching is called.
	s.Run("invalid task queue name", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace: s.namespace.String(),
			TaskQueue: "/_sys/my-queue/1",
		})
		s.Error(err)
		s.Nil(resp)
	})

	// Root partition (partition_id=0) sends bare task queue name to matching.
	s.Run("root partition", func() {
		perTypeData := &persistencespb.TaskQueueTypeUserData{}
		matchingReq := &matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:                   s.namespaceID.String(),
			TaskQueue:                     "my-queue",
			TaskQueueType:                 enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion:      0,
			LastKnownEphemeralDataVersion: -1,
		}
		matchingResp := &matchingservice.GetTaskQueueUserDataResponse{
			UserData: &persistencespb.VersionedTaskQueueUserData{
				Version: 5,
				Data: &persistencespb.TaskQueueUserData{
					PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
						int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): perTypeData,
					},
				},
			},
		}
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
		s.mockMatchingClient.EXPECT().GetTaskQueueUserData(ctx, matchingReq).Return(matchingResp, nil)

		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace:     s.namespace.String(),
			TaskQueue:     "my-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   0,
		})
		s.NoError(err)
		s.Equal(perTypeData, resp.UserData)
		s.Equal(int64(5), resp.Version)
	})

	// Non-root partition (partition_id=1) sends mangled name /_sys/my-queue/1 to matching.
	s.Run("non-root partition", func() {
		matchingReq := &matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:                   s.namespaceID.String(),
			TaskQueue:                     "/_sys/my-queue/1",
			TaskQueueType:                 enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion:      0,
			LastKnownEphemeralDataVersion: -1,
		}
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
		s.mockMatchingClient.EXPECT().GetTaskQueueUserData(ctx, matchingReq).Return(
			&matchingservice.GetTaskQueueUserDataResponse{}, nil,
		)

		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace:     s.namespace.String(),
			TaskQueue:     "my-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   1,
		})
		s.NoError(err)
		s.Nil(resp.UserData)
		s.Equal(int64(0), resp.Version)
	})

	// Empty per_type map: UserData is nil, but Version is still populated.
	s.Run("no per-type data", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
		s.mockMatchingClient.EXPECT().GetTaskQueueUserData(ctx, gomock.Any()).Return(
			&matchingservice.GetTaskQueueUserDataResponse{
				UserData: &persistencespb.VersionedTaskQueueUserData{
					Version: 3,
					Data:    &persistencespb.TaskQueueUserData{},
				},
			}, nil,
		)

		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace:     s.namespace.String(),
			TaskQueue:     "my-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		})
		s.NoError(err)
		s.Nil(resp.UserData)
		s.Equal(int64(3), resp.Version)
	})

	// Matching error is propagated to the caller.
	s.Run("matching error", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
		s.mockMatchingClient.EXPECT().GetTaskQueueUserData(ctx, gomock.Any()).Return(
			nil, serviceerror.NewUnavailable("matching unavailable"),
		)

		resp, err := handler.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace:     s.namespace.String(),
			TaskQueue:     "my-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		})
		s.Error(err)
		s.Nil(resp)
	})
}

func (s *adminHandlerSuite) TestAddSearchAttributes() {
	ctx := context.Background()
	mockOperatorClient := operatorservicemock.NewMockOperatorServiceClient(s.controller)
	request := &adminservice.AddSearchAttributesRequest{
		SearchAttributes: map[string]enumspb.IndexedValueType{
			"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		},
		Namespace: s.namespace.String(),
	}

	s.Run("success", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: request.GetSearchAttributes(),
				Namespace:        request.GetNamespace(),
			}).
			Return(&operatorservice.AddSearchAttributesResponse{}, nil)

		resp, err := s.handler.AddSearchAttributes(ctx, request)
		s.NoError(err)
		s.NotNil(resp)
	})

	s.Run("client factory error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(nil, errors.New("factory failure"))

		resp, err := s.handler.AddSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(err, &unavailable)
	})

	s.Run("operator client error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			AddSearchAttributes(ctx, gomock.Any()).
			Return(nil, serviceerror.NewInvalidArgument("invalid"))

		resp, err := s.handler.AddSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)
	})
}

func (s *adminHandlerSuite) TestRemoveSearchAttributes() {
	ctx := context.Background()
	mockOperatorClient := operatorservicemock.NewMockOperatorServiceClient(s.controller)
	request := &adminservice.RemoveSearchAttributesRequest{
		SearchAttributes: []string{"CustomAttr"},
		Namespace:        s.namespace.String(),
	}

	s.Run("success", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			RemoveSearchAttributes(ctx, &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: request.GetSearchAttributes(),
				Namespace:        request.GetNamespace(),
			}).
			Return(&operatorservice.RemoveSearchAttributesResponse{}, nil)

		resp, err := s.handler.RemoveSearchAttributes(ctx, request)
		s.NoError(err)
		s.NotNil(resp)
	})

	s.Run("client factory error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(nil, errors.New("factory failure"))

		resp, err := s.handler.RemoveSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(err, &unavailable)
	})

	s.Run("operator client error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			RemoveSearchAttributes(ctx, gomock.Any()).
			Return(nil, serviceerror.NewNotFound("not found"))

		resp, err := s.handler.RemoveSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var notFound *serviceerror.NotFound
		s.ErrorAs(err, &notFound)
	})
}

func (s *adminHandlerSuite) TestGetSearchAttributes() {
	ctx := context.Background()
	mockOperatorClient := operatorservicemock.NewMockOperatorServiceClient(s.controller)
	request := &adminservice.GetSearchAttributesRequest{
		Namespace: s.namespace.String(),
	}

	s.Run("success", func() {
		customAttrs := map[string]enumspb.IndexedValueType{
			"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		}
		systemAttrs := map[string]enumspb.IndexedValueType{
			"WorkflowId": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		}
		storageSchema := map[string]string{"CustomAttr": "keyword"}

		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{
				Namespace: request.GetNamespace(),
			}).
			Return(&operatorservice.ListSearchAttributesResponse{
				CustomAttributes: customAttrs,
				SystemAttributes: systemAttrs,
				StorageSchema:    storageSchema,
			}, nil)

		resp, err := s.handler.GetSearchAttributes(ctx, request)
		s.NoError(err)
		s.NotNil(resp)
		s.Equal(customAttrs, resp.GetCustomAttributes())
		s.Equal(systemAttrs, resp.GetSystemAttributes())
		s.Equal(storageSchema, resp.GetMapping())
	})

	s.Run("client factory error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(nil, errors.New("factory failure"))

		resp, err := s.handler.GetSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(err, &unavailable)
	})

	s.Run("operator client error", func() {
		s.mockClientFactory.EXPECT().
			NewLocalOperatorClientWithTimeout(gomock.Any()).
			Return(mockOperatorClient, nil)
		mockOperatorClient.EXPECT().
			ListSearchAttributes(ctx, gomock.Any()).
			Return(nil, serviceerror.NewUnavailable("unavailable"))

		resp, err := s.handler.GetSearchAttributes(ctx, request)
		s.Error(err)
		s.Nil(resp)
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(err, &unavailable)
	})
}

func TestCreateDelegatedBatchRequest(t *testing.T) {
	adminRequest := &adminservice.StartAdminBatchOperationRequest{
		Namespace:       "target-namespace",
		VisibilityQuery: "WorkflowType = 'test'",
		JobId:           "job-id",
		Reason:          "test reason",
		Identity:        "test identity",
	}

	tests := []struct {
		name      string
		batchType enumspb.BatchOperationType
		validate  func(*testing.T, *workflowservice.StartBatchOperationRequest)
		wantError bool
	}{
		{
			name:      "terminate workflows",
			batchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				op, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_TerminationOperation)
				require.True(t, ok)
				require.Equal(t, adminRequest.GetIdentity(), op.TerminationOperation.GetIdentity())
			},
		},
		{
			name:      "terminate activities",
			batchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				op, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation)
				require.True(t, ok)
				require.Equal(t, adminRequest.GetIdentity(), op.TerminateActivitiesOperation.GetIdentity())
				require.Equal(t, adminRequest.GetReason(), op.TerminateActivitiesOperation.GetReason())
			},
		},
		{
			name:      "terminate Nexus operations",
			batchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				op, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_TerminateNexusOperationsOperation)
				require.True(t, ok)
				require.Equal(t, adminRequest.GetIdentity(), op.TerminateNexusOperationsOperation.GetIdentity())
				require.Equal(t, adminRequest.GetReason(), op.TerminateNexusOperationsOperation.GetReason())
			},
		},
		{
			name:      "delete workflows",
			batchType: enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				op, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_DeletionOperation)
				require.True(t, ok)
				require.Equal(t, adminRequest.GetIdentity(), op.DeletionOperation.GetIdentity())
			},
		},
		{
			name:      "delete activities",
			batchType: enumspb.BATCH_OPERATION_TYPE_DELETE_ACTIVITY,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				_, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_DeleteActivitiesOperation)
				require.True(t, ok)
			},
		},
		{
			name:      "delete Nexus operations",
			batchType: enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION,
			validate: func(t *testing.T, request *workflowservice.StartBatchOperationRequest) {
				_, ok := request.GetOperation().(*workflowservice.StartBatchOperationRequest_DeleteNexusOperationsOperation)
				require.True(t, ok)
			},
		},
		{
			name:      "unsupported operation",
			batchType: enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW,
			wantError: true,
		},
		{
			name:      "unspecified operation",
			batchType: enumspb.BATCH_OPERATION_TYPE_UNSPECIFIED,
			wantError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request, err := createDelegatedBatchRequest(adminRequest, tc.batchType)
			if tc.wantError {
				var invalidArgument *serviceerror.InvalidArgument
				require.ErrorAs(t, err, &invalidArgument)
				require.Nil(t, request)
				return
			}

			require.NoError(t, err)
			require.Equal(t, adminRequest.GetNamespace(), request.GetNamespace())
			require.Equal(t, adminRequest.GetVisibilityQuery(), request.GetVisibilityQuery())
			require.Equal(t, adminRequest.GetJobId(), request.GetJobId())
			require.Equal(t, adminRequest.GetReason(), request.GetReason())
			tc.validate(t, request)
		})
	}
}

func TestCreateDelegatedBatchRequestConvertsExecutions(t *testing.T) {
	adminRequest := &adminservice.StartAdminBatchOperationRequest{
		Namespace: "target-namespace",
		JobId:     "job-id",
		Reason:    "test reason",
		Executions: []*commonpb.WorkflowExecution{
			{WorkflowId: "business-id", RunId: "run-id"},
		},
	}

	tests := []struct {
		name          string
		batchType     enumspb.BatchOperationType
		executionType enumspb.ExecutionType
	}{
		{
			name:          "workflow operation",
			batchType:     enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
			executionType: enumspb.EXECUTION_TYPE_WORKFLOW,
		},
		{
			name:          "activity operation",
			batchType:     enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY,
			executionType: enumspb.EXECUTION_TYPE_ACTIVITY,
		},
		{
			name:          "Nexus operation",
			batchType:     enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION,
			executionType: enumspb.EXECUTION_TYPE_NEXUS_OPERATION,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request, err := createDelegatedBatchRequest(adminRequest, tc.batchType)
			require.NoError(t, err)
			require.Equal(t, []*commonpb.Execution{
				{Type: tc.executionType, BusinessId: "business-id", RunId: "run-id"},
			}, request.GetTargetExecutions())
		})
	}
}

func (s *adminHandlerSuite) TestListExecutions() {
	ctx := context.Background()
	request := &adminservice.ListExecutionsRequest{
		Namespace:     s.namespace.String(),
		Query:         "ExecutionStatus = 'Completed'",
		PageSize:      10,
		NextPageToken: []byte("page-token"),
	}
	executions := []*adminservice.VisibilityExecutionInfo{
		{
			NamespaceId: s.namespaceID.String(),
			Namespace:   s.namespace.String(),
			BusinessId:  "test-workflow-id",
			RunId:       "test-run-id",
			State:       enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
	}

	s.Run("success", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminListExecutions(ctx, protomock.Eq(request)).
			Return(&adminservice.ListExecutionsResponse{
				Executions:    executions,
				NextPageToken: []byte("next-page-token"),
			}, nil)

		resp, err := s.handler.ListExecutions(ctx, request)
		s.NoError(err)
		protorequire.ProtoSliceEqual(s.T(), executions, resp.GetExecutions())
		s.Equal([]byte("next-page-token"), resp.GetNextPageToken())
	})

	s.Run("all namespaces", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminListExecutions(ctx, protomock.Eq(&adminservice.ListExecutionsRequest{
				Query:    request.GetQuery(),
				PageSize: request.GetPageSize(),
			})).
			Return(&adminservice.ListExecutionsResponse{}, nil)

		resp, err := s.handler.ListExecutions(ctx, &adminservice.ListExecutionsRequest{
			Query:    request.GetQuery(),
			PageSize: request.GetPageSize(),
		})
		s.NoError(err)
		s.Empty(resp.GetExecutions())
		s.Empty(resp.GetNextPageToken())
	})

	s.Run("visibility manager error", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminListExecutions(ctx, gomock.Any()).
			Return(nil, serviceerror.NewInvalidArgument("invalid query"))

		resp, err := s.handler.ListExecutions(ctx, request)
		s.Nil(resp)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)
	})
}

func (s *adminHandlerSuite) TestCountExecutions() {
	ctx := context.Background()
	request := &adminservice.CountExecutionsRequest{
		Namespace: s.namespace.String(),
		Query:     "GROUP BY ExecutionStatus",
	}
	groups := []*adminservice.CountExecutionsResponse_AggregationGroup{
		{
			GroupValues: []*commonpb.Payload{
				payload.EncodeString(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED.String()),
			},
			Count: 100,
		},
	}

	s.Run("success", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminCountExecutions(ctx, protomock.Eq(request)).
			Return(&adminservice.CountExecutionsResponse{Count: 100, Groups: groups}, nil)

		resp, err := s.handler.CountExecutions(ctx, request)
		s.NoError(err)
		s.Equal(int64(100), resp.GetCount())
		protorequire.ProtoSliceEqual(s.T(), groups, resp.GetGroups())
	})

	s.Run("all namespaces", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminCountExecutions(ctx, protomock.Eq(&adminservice.CountExecutionsRequest{Query: request.GetQuery()})).
			Return(&adminservice.CountExecutionsResponse{Count: 100}, nil)

		resp, err := s.handler.CountExecutions(ctx, &adminservice.CountExecutionsRequest{
			Query: request.GetQuery(),
		})
		s.NoError(err)
		s.Equal(int64(100), resp.GetCount())
		s.Empty(resp.GetGroups())
	})

	s.Run("visibility manager error", func() {
		s.mockAdminVisibilityMgr.EXPECT().
			AdminCountExecutions(ctx, gomock.Any()).
			Return(nil, serviceerror.NewInvalidArgument("invalid query"))

		resp, err := s.handler.CountExecutions(ctx, request)
		s.Nil(resp)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)
	})
}

func TestAdminBatchWorkflowID(t *testing.T) {
	t.Parallel()

	refresh := func(namespaceName string, allNamespaces bool) *adminservice.StartAdminBatchOperationRequest {
		return &adminservice.StartAdminBatchOperationRequest{
			Namespace:     namespaceName,
			JobId:         "repair",
			AllNamespaces: allNamespaces,
			Operation: &adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation{
				RefreshTasksOperation: &adminservice.BatchOperationRefreshTasks{},
			},
		}
	}

	t.Run("single namespace", func(t *testing.T) {
		require.Equal(t, "ns-1:repair", adminBatchWorkflowID(refresh("ns-1", false)))
	})
	t.Run("all namespaces", func(t *testing.T) {
		require.Equal(t, "all-namespaces-repair", adminBatchWorkflowID(refresh("", true)))
	})
	t.Run("all namespaces differs from a namespace named all-namespaces", func(t *testing.T) {
		require.NotEqual(t,
			adminBatchWorkflowID(refresh("all-namespaces", false)),
			adminBatchWorkflowID(refresh("", true)),
		)
	})
}

func TestValidateAdminBatchOperation_AllNamespaces(t *testing.T) {
	t.Parallel()

	request := func(modify func(*adminservice.StartAdminBatchOperationRequest)) *adminservice.StartAdminBatchOperationRequest {
		req := &adminservice.StartAdminBatchOperationRequest{
			VisibilityQuery: "WorkflowType='MyWorkflow'",
			JobId:           "job",
			Reason:          "reason",
			AllNamespaces:   true,
			Operation: &adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation{
				RefreshTasksOperation: &adminservice.BatchOperationRefreshTasks{},
			},
		}
		modify(req)
		return req
	}

	testCases := []struct {
		name    string
		request *adminservice.StartAdminBatchOperationRequest
		wantErr string
	}{
		{name: "refresh across all namespaces", request: request(func(*adminservice.StartAdminBatchOperationRequest) {})},
		{
			name: "delegated operation is rejected",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) {
				r.Operation = &adminservice.StartAdminBatchOperationRequest_DelegationOperation{
					DelegationOperation: enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
				}
			}),
			wantErr: "AllNamespaces is only supported for refresh tasks operations",
		},
		{
			name: "delegated operation in one namespace",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) {
				r.AllNamespaces = false
				r.Namespace = "ns-1"
				r.Operation = &adminservice.StartAdminBatchOperationRequest_DelegationOperation{
					DelegationOperation: enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
				}
			}),
		},
		{
			name:    "namespace is rejected",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) { r.Namespace = "ns-1" }),
			wantErr: "Namespace must be empty when AllNamespaces is true",
		},
		{
			name: "executions instead of query",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) {
				r.VisibilityQuery = ""
				r.Executions = []*commonpb.WorkflowExecution{{WorkflowId: "wf"}}
			}),
			wantErr: "Executions must be empty when AllNamespaces is true",
		},
		{
			name: "executions with query",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) {
				r.Executions = []*commonpb.WorkflowExecution{{WorkflowId: "wf"}}
			}),
			wantErr: "Executions must be empty when AllNamespaces is true",
		},
		{
			name:    "whitespace-only query",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) { r.VisibilityQuery = "  " }),
			wantErr: "a query across all namespaces requires a visibility query",
		},
		{
			name:    "custom search attribute in query",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) { r.VisibilityQuery = "Keyword01='x'" }),
			wantErr: "cannot filter on custom search attributes",
		},
		{
			name: "neither namespace nor all namespaces",
			request: request(func(r *adminservice.StartAdminBatchOperationRequest) {
				r.AllNamespaces = false
			}),
			wantErr: "must provide required parameters",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateAdminBatchOperation(tc.request)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestStartAdminBatchOperationRejectsInvalidAllNamespacesQuery(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		query   string
		wantErr string
	}{
		{name: "blank", query: " \t", wantErr: "requires a visibility query"},
		{name: "raw custom field", query: "Keyword01='x'", wantErr: "cannot filter on custom search attributes"},
		{name: "custom alias", query: "WorkflowType='w' AND CustomerId='x'", wantErr: "cannot filter on custom search attributes"},
		{name: "ambiguous schedule alias", query: "ScheduleId='s'", wantErr: "cannot filter on custom search attributes"},
		{name: "ambiguous predefined alias", query: "NamespaceDivision IS NULL", wantErr: "cannot filter on custom search attributes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			handler := &AdminHandler{logger: log.NewTestLogger()}
			resp, err := handler.StartAdminBatchOperation(t.Context(), &adminservice.StartAdminBatchOperationRequest{
				JobId:           "repair",
				Reason:          "refresh tasks",
				VisibilityQuery: tc.query,
				AllNamespaces:   true,
				Operation: &adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation{
					RefreshTasksOperation: &adminservice.BatchOperationRefreshTasks{},
				},
			})
			require.Nil(t, resp)
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func (s *adminHandlerSuite) TestDeleteWorkflowExecutionNamespaceResolution() {
	for _, tc := range []struct {
		name            string
		namespace       string
		namespaceID     string
		expectsRegistry bool
		wantNamespaceID string
		wantErr         string
	}{
		{
			// The registry is not consulted. It cannot resolve a deleted namespace.
			name:            "ID only",
			namespaceID:     s.namespaceID.String(),
			wantNamespaceID: s.namespaceID.String(),
		},
		{
			name:            "name and matching ID",
			namespace:       s.namespace.String(),
			namespaceID:     s.namespaceID.String(),
			expectsRegistry: true,
			wantNamespaceID: s.namespaceID.String(),
		},
		{
			name:            "name and mismatched ID",
			namespace:       s.namespace.String(),
			namespaceID:     "deadd0d0-c001-face-d00d-111111111111",
			expectsRegistry: true,
			wantErr:         "different namespaces",
		},
		{
			name:    "neither name nor ID",
			wantErr: "Namespace is not set",
		},
	} {
		s.Run(tc.name, func() {
			if tc.expectsRegistry {
				s.mockNamespaceCache.EXPECT().GetNamespaceID(s.namespace).Return(s.namespaceID, nil)
			}
			if tc.wantNamespaceID != "" {
				s.mockHistoryClient.EXPECT().ForceDeleteWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
					func(
						_ context.Context,
						req *historyservice.ForceDeleteWorkflowExecutionRequest,
						_ ...grpc.CallOption,
					) (*historyservice.ForceDeleteWorkflowExecutionResponse, error) {
						s.Require().Equal(tc.wantNamespaceID, req.GetNamespaceId())
						return &historyservice.ForceDeleteWorkflowExecutionResponse{
							Response: &adminservice.DeleteWorkflowExecutionResponse{},
						}, nil
					})
			}

			resp, err := s.handler.DeleteWorkflowExecution(context.Background(), &adminservice.DeleteWorkflowExecutionRequest{
				Namespace:   tc.namespace,
				NamespaceId: tc.namespaceID,
				Execution:   &commonpb.WorkflowExecution{WorkflowId: "wf-id"},
			})

			if tc.wantErr != "" {
				var invalidArgument *serviceerror.InvalidArgument
				s.Require().ErrorAs(err, &invalidArgument)
				s.Require().ErrorContains(err, tc.wantErr)
				s.Require().Nil(resp)
				return
			}
			s.Require().NoError(err)
			protorequire.ProtoEqual(s.T(), &adminservice.DeleteWorkflowExecutionResponse{}, resp)
		})
	}
}

type fakeWCIClient struct {
	workercontrollerpb.WorkerControllerInstanceServiceClient
	req *workercontrollerpb.MigrateToWorkflowRequest
	err error
	// Instance ID to its CHASM describe result; a missing ID is NotFound.
	described map[string]*workercontrollerpb.DescribeWorkerControllerInstanceResponse
}

func (f *fakeWCIClient) DescribeWorkerControllerInstance(_ context.Context, req *workercontrollerpb.DescribeWorkerControllerInstanceRequest, _ ...grpc.CallOption) (*workercontrollerpb.DescribeWorkerControllerInstanceResponse, error) {
	if resp, ok := f.described[req.GetInstanceId()]; ok {
		return resp, nil
	}
	return nil, serviceerror.NewNotFound("no CHASM instance")
}

func (f *fakeWCIClient) MigrateToWorkflow(_ context.Context, req *workercontrollerpb.MigrateToWorkflowRequest, _ ...grpc.CallOption) (*workercontrollerpb.MigrateToWorkflowResponse, error) {
	f.req = req
	return &workercontrollerpb.MigrateToWorkflowResponse{}, f.err
}

func (s *adminHandlerSuite) TestListWorkerControllerInstances() {
	visibility := chasm.NewMockVisibilityManager(s.controller)
	ctx := chasm.NewVisibilityManagerContext(context.Background(), visibility)
	start := time.Now().UTC().Truncate(time.Second)
	lastUpdate := start.Add(time.Minute)
	memo, err := payload.Encode(&workercontrollerpb.WorkerControllerInstanceMemo{
		DeploymentName: "dep", BuildId: "build", CreateTime: timestamppb.New(start), LastUpdateTime: timestamppb.New(lastUpdate),
	})
	s.NoError(err)
	keyword := func(v string) *commonpb.Payload { return sadefs.MustEncodeValue(v, enumspb.INDEXED_VALUE_TYPE_KEYWORD) }

	var gotQuery string
	visibility.EXPECT().ListExecutions(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ reflect.Type, req *chasm.ListExecutionsRequest) (*visibilityservice.ListChasmExecutionsResponse, error) {
			gotQuery = req.Query
			s.Equal(s.namespace.String(), req.NamespaceName)
			s.Equal(10, req.PageSize, "capped to VisibilityMaxPageSize")
			return &visibilityservice.ListChasmExecutionsResponse{
				Executions: []*chasmspb.VisibilityExecutionInfo{{
					BusinessId: "wci-id",
					RunId:      "run",
					StartTime:  timestamppb.New(start),
					ChasmSearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
						"WorkerControllerInstanceStatus": keyword("Running"),
						"WCIValidationStatus":            keyword("Succeeded"),
						"WCIComputeProviders":            sadefs.MustEncodeValue([]string{"aws-lambda"}, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST),
						"WorkerDeploymentName":           keyword("dep"),
						"WorkerDeploymentVersion":        keyword("dep:build"),
					}},
					ChasmMemo: memo,
				}},
				NextPageToken: []byte("next"),
			}, nil
		}).Times(2)

	resp, err := s.handler.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{Namespace: s.namespace.String(), PageSize: 1000})
	s.NoError(err)
	s.Equal(workercontroller.RunningListQuery, gotQuery)
	s.Equal(append([]byte{wciListPhaseCHASM}, "next"...), resp.GetNextPageToken())
	s.Len(resp.GetInstances(), 1)
	got := resp.GetInstances()[0]
	s.Equal("wci-id", got.GetInstanceId())
	s.Equal("run", got.GetRunId())
	s.Equal("Running", got.GetStatus())
	s.Equal("Succeeded", got.GetValidationStatus())
	s.Equal([]string{"aws-lambda"}, got.GetComputeProviders())
	s.Equal("dep", got.GetDeploymentName())
	s.Equal("dep:build", got.GetDeploymentVersion())
	s.Equal(start, got.GetStartTime().AsTime())
	s.Nil(got.GetCloseTime())
	s.Equal(start, got.GetCreateTime().AsTime())
	s.Equal(lastUpdate, got.GetLastUpdateTime().AsTime())
	s.Equal("chasm", got.GetBackend())

	_, err = s.handler.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{
		Namespace: s.namespace.String(), Query: "WorkerDeploymentName = 'dep'",
	})
	s.NoError(err)
	s.Equal("WorkerDeploymentName = 'dep'", gotQuery)

	_, err = s.handler.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{})
	var invalid *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalid)
}

// The last CHASM page hands over to the workflow phase, unless the query is custom.
func (s *adminHandlerSuite) TestListWorkerControllerInstancesPhaseBoundary() {
	visibility := chasm.NewMockVisibilityManager(s.controller)
	ctx := chasm.NewVisibilityManagerContext(context.Background(), visibility)
	visibility.EXPECT().ListExecutions(gomock.Any(), gomock.Any(), gomock.Any()).Return(&visibilityservice.ListChasmExecutionsResponse{}, nil).Times(2)

	resp, err := s.handler.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{Namespace: s.namespace.String()})
	s.NoError(err)
	s.Equal([]byte{wciListPhaseWorkflow}, resp.GetNextPageToken())

	resp, err = s.handler.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{
		Namespace: s.namespace.String(), Query: "WorkerDeploymentName = 'dep'",
	})
	s.NoError(err)
	s.Nil(resp.GetNextPageToken(), "a custom query lists CHASM only")
}

// Workflow rows: a WCI running on CHASM is listed there instead; one migrating to the workflow and session WCIs
// aside, the rest are listed with backend workflow.
func (s *adminHandlerSuite) TestListWorkerControllerInstancesWorkflowPhase() {
	versionMemo := func(build string) *commonpb.Memo {
		field, err := sdk.PreferProtoDataConverter.ToPayload(&wciiface.WorkerControllerInstanceMemo{DeploymentName: "dep", BuildId: build})
		s.NoError(err)
		return &commonpb.Memo{Fields: map[string]*commonpb.Payload{wciiface.WorkerControllerInstanceMemoField: field}}
	}
	run := func(id, build string) *workflowpb.WorkflowExecutionInfo {
		return &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: id + "-run"}, Memo: versionMemo(build)}
	}
	session := wciclient.GenerateSessionWorkerControllerInstanceWorkflowID("dep", "b9", "session")
	s.handler.wciClient = &fakeWCIClient{described: map[string]*workercontrollerpb.DescribeWorkerControllerInstanceResponse{
		"on-chasm":  {Status: workercontroller.StatusRunning},
		"migrating": {Status: "MigratingToWorkflow"},
	}}
	s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
	s.mockAdminVisibilityMgr.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
			s.Equal(wciiface.WorkerControllerInstanceVisibilityBaseListQuery, req.Query)
			s.Equal([]byte("wf-page"), req.NextPageToken)
			return &manager.ListWorkflowExecutionsResponse{
				Executions:    []*workflowpb.WorkflowExecutionInfo{run("workflow-only", "b1"), run("on-chasm", "b2"), run("migrating", "b3"), run(session, "b9")},
				NextPageToken: []byte("wf-next"),
			}, nil
		})

	resp, err := s.handler.ListWorkerControllerInstances(context.Background(), &adminservice.ListWorkerControllerInstancesRequest{
		Namespace: s.namespace.String(), NextPageToken: append([]byte{wciListPhaseWorkflow}, "wf-page"...),
	})
	s.NoError(err)
	var ids []string
	for _, instance := range resp.GetInstances() {
		ids = append(ids, instance.GetInstanceId())
		s.Equal("workflow", instance.GetBackend())
		s.Equal(workercontroller.StatusRunning, instance.GetStatus())
	}
	s.Equal([]string{"workflow-only", "migrating"}, ids)
	s.Equal("dep:b1", resp.GetInstances()[0].GetDeploymentVersion())
	s.Equal(append([]byte{wciListPhaseWorkflow}, "wf-next"...), resp.GetNextPageToken())
}

// The workflow phase describes each row on history, so its page is capped below the visibility maximum.
func (s *adminHandlerSuite) TestListWorkerControllerInstancesWorkflowPhasePageSize() {
	s.handler.wciClient = &fakeWCIClient{}
	s.handler.config.VisibilityMaxPageSize = dynamicconfig.GetIntPropertyFnFilteredByNamespace(1000)
	for _, tc := range []struct {
		requested int32
		want      int
	}{
		{requested: 0, want: wciListWorkflowMaxPageSize},
		{requested: 50, want: 50},
		{requested: wciListWorkflowMaxPageSize + 1, want: wciListWorkflowMaxPageSize},
	} {
		s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
		s.mockAdminVisibilityMgr.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
				s.Equal(tc.want, req.PageSize, "requested %d", tc.requested)
				return &manager.ListWorkflowExecutionsResponse{}, nil
			})
		_, err := s.handler.ListWorkerControllerInstances(context.Background(), &adminservice.ListWorkerControllerInstancesRequest{
			Namespace: s.namespace.String(), PageSize: tc.requested, NextPageToken: []byte{wciListPhaseWorkflow},
		})
		s.NoError(err)
	}
}
