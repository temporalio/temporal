package matching

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/emirpasic/gods/maps/treemap"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally/v4"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	hlc "go.temporal.io/server/common/clock/hybrid_logical_clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/cluster/clustertest"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/searchattribute"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/streambatcher"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protoassert"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"go.temporal.io/server/service/matching/fc"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type userDataReplicationEventLogger struct {
	embedded.Logger
	records chan otellog.Record
}

func (l *userDataReplicationEventLogger) Emit(_ context.Context, record otellog.Record) {
	l.records <- record
}

func (l *userDataReplicationEventLogger) Enabled(context.Context, otellog.EnabledParameters) bool {
	return true
}

func readUserDataReplicationEvent(t *testing.T, logger *userDataReplicationEventLogger, phase string) map[string]any {
	t.Helper()
	record := await.Rcv(t, logger.records)
	require.Equal(t, wideevents.NamespaceLifecycleEventName, record.EventName())
	fields := make(map[string]string)
	record.WalkAttributes(func(attr attribute.KeyValue) bool {
		fields[string(attr.Key)] = attr.Value.AsString()
		return true
	})
	require.Equal(t, phase, fields["phase"])
	var details map[string]any
	decoder := json.NewDecoder(strings.NewReader(fields["details"]))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&details))
	return details
}

func TestTaskQueueUserDataReplicationWriteAfterCallerCancellation(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	store := persistence.NewMockTaskManager(controller)
	logger := &userDataReplicationEventLogger{records: make(chan otellog.Record, 2)}
	engine := &matchingEngineImpl{
		taskManager: store,
		eventLogger: logger,
		config:      &Config{TaskQueueUserDataReplicationEvents: dynamicconfig.GetBoolPropertyFn(true)},
	}
	engine.userDataUpdateBatcher = streambatcher.NewKeyedBatcherWithPerItemResults(
		engine.applyUserDataUpdateBatch,
		streambatcher.BatcherOptions{MaxItems: 1, MinDelay: time.Millisecond, MaxDelay: time.Millisecond, IdleTime: time.Millisecond},
		clock.NewRealTimeSource(),
	)
	started, release := make(chan struct{}), make(chan struct{})
	finishWrite := sync.OnceFunc(func() { close(release) })
	defer finishWrite()
	gomock.InOrder(
		store.EXPECT().UpdateTaskQueueUserData(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, request *persistence.UpdateTaskQueueUserDataRequest) error {
				close(started)
				<-release
				*request.Updates["queue"].Applied = true
				return nil
			}),
		store.EXPECT().UpdateTaskQueueUserData(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, request *persistence.UpdateTaskQueueUserDataRequest) error {
				update := request.Updates["queue"]
				*update.Conflicting = true
				*update.ConflictVersion = 393
				return &persistence.ConditionFailedError{Msg: "version 392 != 393"}
			}),
	)
	update := func(ctx context.Context, callID string) error {
		_, err := engine.UpdateTaskQueueUserData(ctx, &matchingservice.UpdateTaskQueueUserDataRequest{
			NamespaceId: "namespace-id",
			TaskQueue:   "queue",
			UserData:    &persistencespb.VersionedTaskQueueUserData{Version: 392},
			ReplicationInfo: &matchingservice.TaskQueueUserDataReplicationInfo{
				Namespace: "payments", SourceCluster: "source", TargetCluster: "target",
				SourceTaskId: 42, DeliveryId: "delivery", WorkerAttempt: 1, CallId: callID,
			},
		})
		return err
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	callerResult := make(chan error, 1)
	go func() { callerResult <- update(ctx, "earlier") }()
	await.Rcv(t, started)
	cancel()
	require.ErrorIs(t, await.Rcv(t, callerResult), context.Canceled)
	finishWrite()

	committed := readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "committed", committed["outcome"])
	require.Equal(t, "earlier", committed["call_id"])
	require.Equal(t, json.Number("393"), committed["committed_storage_version"])

	_, invalidArgument := errors.AsType[*serviceerror.InvalidArgument](update(t.Context(), "later"))
	require.True(t, invalidArgument)
	conflict := readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "conditional_write_conflict", conflict["outcome"])
	require.Equal(t, "later", conflict["call_id"])
	require.Equal(t, json.Number("392"), conflict["expected_storage_version"])
	require.Equal(t, json.Number("393"), conflict["observed_storage_version"])
	require.Equal(t, committed["delivery_id"], conflict["delivery_id"])
	require.Equal(t, committed["source_task_id"], conflict["source_task_id"])
}

func TestTaskQueueUserDataReplicationBatchEventAttribution(t *testing.T) {
	t.Parallel()

	store := persistence.NewMockTaskManager(gomock.NewController(t))
	logger := &userDataReplicationEventLogger{records: make(chan otellog.Record, 4)}
	engine := &matchingEngineImpl{
		taskManager: store,
		eventLogger: logger,
		config:      &Config{TaskQueueUserDataReplicationEvents: dynamicconfig.GetBoolPropertyFn(true)},
	}
	input := func(queue, callID string) *userDataUpdate {
		var applied, conflicting bool
		conflictVersion := int64(-1)
		return &userDataUpdate{
			taskQueue:       queue,
			replicationInfo: &matchingservice.TaskQueueUserDataReplicationInfo{CallId: callID},
			update: persistence.SingleTaskQueueUserDataUpdate{
				UserData: &persistencespb.VersionedTaskQueueUserData{Version: 392},
				Applied:  &applied, Conflicting: &conflicting, ConflictVersion: &conflictVersion,
			},
		}
	}
	overwritten := input("queue", "overwritten")
	conflicting := input("queue", "conflict")
	unknown := input("other-queue", "unknown")
	committed := input("committed-queue", "committed")
	batchErr := &persistence.ConditionFailedError{Msg: "version 392 != 393"}
	store.EXPECT().UpdateTaskQueueUserData(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, request *persistence.UpdateTaskQueueUserDataRequest) error {
			*request.Updates["queue"].Conflicting = true
			*request.Updates["queue"].ConflictVersion = 393
			*request.Updates["committed-queue"].Applied = true
			return batchErr
		})

	results := engine.applyUserDataUpdateBatch("namespace-id", []*userDataUpdate{overwritten, conflicting, unknown, committed})
	require.Len(t, results, 4)
	require.ErrorIs(t, results[0], errUserDataUpdateSuperseded)
	for _, err := range results[1:] {
		require.ErrorIs(t, err, batchErr)
	}
	details := readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "overwritten_in_batch", details["outcome"])
	require.Equal(t, "overwritten", details["call_id"])
	details = readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "conditional_write_conflict", details["outcome"])
	require.Equal(t, "conflict", details["call_id"])
	require.Equal(t, json.Number("393"), details["observed_storage_version"])
	details = readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "unknown", details["outcome"])
	require.Equal(t, "unknown", details["call_id"])
	require.NotContains(t, details, "observed_storage_version")
	details = readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataTargetWrite)
	require.Equal(t, "committed", details["outcome"])
	require.Equal(t, "committed", details["call_id"])
	require.Equal(t, json.Number("393"), details["committed_storage_version"])
}

func TestTaskQueueUserDataReplicationRootCallCorrelation(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	host := membership.NewMockHostInfoProvider(controller)
	host.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("root")).Times(2)
	registry := namespace.NewMockRegistry(controller)
	lookupErr := serviceerror.NewUnavailable("namespace lookup failed")
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).Return(nil, lookupErr).Times(2)
	logger := &userDataReplicationEventLogger{records: make(chan otellog.Record, 2)}
	engine := &matchingEngineImpl{
		eventLogger:       logger,
		hostInfoProvider:  host,
		namespaceRegistry: registry,
		config:            &Config{TaskQueueUserDataReplicationEvents: dynamicconfig.GetBoolPropertyFn(true)},
	}
	request := &matchingservice.ApplyTaskQueueUserDataReplicationEventRequest{
		NamespaceId: "namespace-id",
		TaskQueue:   "queue",
		ReplicationInfo: &matchingservice.TaskQueueUserDataReplicationInfo{
			SourceCluster: "source", TargetCluster: "target", SourceTaskId: 42,
			DeliveryId: "delivery", WorkerAttempt: 1,
		},
	}
	for range 2 {
		_, err := engine.ApplyTaskQueueUserDataReplicationEvent(t.Context(), request)
		require.ErrorIs(t, err, lookupErr)
	}

	first := readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataRootApply)
	second := readUserDataReplicationEvent(t, logger, wideevents.TaskQueueUserDataRootApply)
	require.NotEqual(t, first["call_id"], second["call_id"])
	for _, event := range []map[string]any{first, second} {
		require.Equal(t, "delivery", event["delivery_id"])
		require.Equal(t, json.Number("1"), event["worker_attempt"])
		require.Equal(t, "namespace_lookup", event["failure_stage"])
		require.Equal(t, "Unavailable", event["error_code"])
		require.NotContains(t, event, "owner_rpc_outcome")
		require.NotContains(t, event, "deployment_merge")
	}
}

type (
	matchingEngineSuite struct {
		suite.Suite
		*require.Assertions

		fairness                 bool
		controller               *gomock.Controller
		mockHistoryClient        *historyservicemock.MockHistoryServiceClient
		mockMatchingClient       *matchingservicemock.MockMatchingServiceClient
		ns                       *namespace.Namespace
		mockNamespaceCache       *namespace.MockRegistry
		mockVisibilityManager    *manager.MockVisibilityManager
		mockHostInfoProvider     *membership.MockHostInfoProvider
		mockServiceResolver      *membership.MockServiceResolver
		hostInfoForResolver      membership.HostInfo
		mockNexusEndpointManager *persistence.MockNexusEndpointManager

		matchingEngine  *matchingEngineImpl
		taskManager     *testTaskManager // equal to either v1TaskManager or fairTaskManager
		v1TaskManager   *testTaskManager
		fairTaskManager *testTaskManager
		logger          *testlogger.TestLogger
	}
)

const (
	matchingTestNamespace = "matching-test"
)

func createTestMatchingEngine(
	logger log.Logger,
	controller *gomock.Controller,
	config *Config,
	matchingClient matchingservice.MatchingServiceClient,
	namespaceRegistry namespace.Registry,
) *matchingEngineImpl {
	tm := newTestTaskManager(logger)
	ftm := newTestFairTaskManager(logger)
	mockVisibilityManager := manager.NewMockVisibilityManager(controller)
	mockVisibilityManager.EXPECT().Close().AnyTimes()
	mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(controller)
	mockHistoryClient.EXPECT().IsWorkflowTaskValid(gomock.Any(), gomock.Any()).Return(&historyservice.IsWorkflowTaskValidResponse{IsValid: true}, nil).AnyTimes()
	mockHistoryClient.EXPECT().IsActivityTaskValid(gomock.Any(), gomock.Any()).Return(&historyservice.IsActivityTaskValidResponse{IsValid: true}, nil).AnyTimes()
	mockHostInfoProvider := membership.NewMockHostInfoProvider(controller)
	hostInfo := membership.NewHostInfoFromAddress("self")
	mockHostInfoProvider.EXPECT().HostInfo().Return(hostInfo).AnyTimes()
	mockServiceResolver := membership.NewMockServiceResolver(controller)
	mockServiceResolver.EXPECT().Lookup(gomock.Any()).Return(hostInfo, nil).AnyTimes()
	mockServiceResolver.EXPECT().AddListener(gomock.Any(), gomock.Any()).AnyTimes()
	mockServiceResolver.EXPECT().RemoveListener(gomock.Any()).AnyTimes()
	mockNexusEndpointManager := persistence.NewMockNexusEndpointManager(controller)
	mockNexusEndpointManager.EXPECT().ListNexusEndpoints(gomock.Any(), gomock.Any()).Return(&persistence.ListNexusEndpointsResponse{}, nil).AnyTimes()
	return newMatchingEngine(config, tm, ftm, mockHistoryClient, logger, namespaceRegistry, matchingClient, mockVisibilityManager, mockHostInfoProvider, mockServiceResolver, mockNexusEndpointManager)
}

func createMockNamespaceCache(controller *gomock.Controller, nsName namespace.Name) (*namespace.Namespace, *namespace.MockRegistry) {
	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: nsName.String(), Id: uuid.NewString()}, nil, "")
	mockNamespaceCache := namespace.NewMockRegistry(controller)
	mockNamespaceCache.EXPECT().RegisterStateChangeCallback(gomock.Any(), gomock.Any()).AnyTimes()
	mockNamespaceCache.EXPECT().UnregisterStateChangeCallback(gomock.Any()).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(ns, nil).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceByIDWithOptions(gomock.Any(), gomock.Any()).Return(ns, nil).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(ns.Name(), nil).AnyTimes()
	return ns, mockNamespaceCache
}

func TestMatchingEngine_Pri_Suite(t *testing.T) {
	suite.Run(t, &matchingEngineSuite{})
}

func TestMatchingEngine_Fair_Suite(t *testing.T) {
	suite.Run(t, &matchingEngineSuite{fairness: true})
}

func (s *matchingEngineSuite) SetupSuite() {
}

func (s *matchingEngineSuite) TearDownSuite() {
}

func (s *matchingEngineSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.logger = testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	s.controller = gomock.NewController(s.T())
	s.mockHistoryClient = historyservicemock.NewMockHistoryServiceClient(s.controller)
	s.mockMatchingClient = matchingservicemock.NewMockMatchingServiceClient(s.controller)
	s.mockMatchingClient.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).
		Return(&matchingservice.GetTaskQueueUserDataResponse{}, nil).AnyTimes()
	s.mockMatchingClient.EXPECT().UpdateTaskQueueUserData(gomock.Any(), gomock.Any()).
		Return(&matchingservice.UpdateTaskQueueUserDataResponse{}, nil).AnyTimes()
	s.mockMatchingClient.EXPECT().ReplicateTaskQueueUserData(gomock.Any(), gomock.Any()).
		Return(&matchingservice.ReplicateTaskQueueUserDataResponse{}, nil).AnyTimes()
	s.mockMatchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any()).
		Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{WasUnloaded: true}, nil).AnyTimes()

	// create and supply two task managers, but only one is expected to be used at a time since
	// we run tests with fairness enabled in separate suite.
	s.v1TaskManager = newTestTaskManager(s.logger)
	s.fairTaskManager = newTestFairTaskManager(s.logger)
	if s.fairness {
		s.taskManager = s.fairTaskManager
	} else {
		s.taskManager = s.v1TaskManager
	}

	s.ns, s.mockNamespaceCache = createMockNamespaceCache(s.controller, matchingTestNamespace)
	s.mockVisibilityManager = manager.NewMockVisibilityManager(s.controller)
	s.mockVisibilityManager.EXPECT().Close().AnyTimes()
	s.mockHostInfoProvider = membership.NewMockHostInfoProvider(s.controller)
	hostInfo := membership.NewHostInfoFromAddress("self")
	s.hostInfoForResolver = hostInfo
	s.mockHostInfoProvider.EXPECT().HostInfo().Return(hostInfo).AnyTimes()
	s.mockServiceResolver = membership.NewMockServiceResolver(s.controller)
	s.mockServiceResolver.EXPECT().Lookup(gomock.Any()).DoAndReturn(func(string) (membership.HostInfo, error) {
		return s.hostInfoForResolver, nil
	}).AnyTimes()
	s.mockServiceResolver.EXPECT().AddListener(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockServiceResolver.EXPECT().RemoveListener(gomock.Any()).AnyTimes()
	s.mockNexusEndpointManager = persistence.NewMockNexusEndpointManager(s.controller)
	s.mockNexusEndpointManager.EXPECT().ListNexusEndpoints(gomock.Any(), gomock.Any()).Return(&persistence.ListNexusEndpointsResponse{}, nil).AnyTimes()

	s.matchingEngine = s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
	s.matchingEngine.Start()
}

func (s *matchingEngineSuite) newConfig() *Config {
	res := defaultTestConfig()
	if s.fairness {
		useFairness(res)
	}
	return res
}

func (s *matchingEngineSuite) TearDownTest() {
	s.matchingEngine.Stop()
}

func (s *matchingEngineSuite) newMatchingEngine(
	config *Config,
	taskMgr persistence.TaskManager,
	fairTaskMgr persistence.TaskManager,
) *matchingEngineImpl {
	return newMatchingEngine(config, taskMgr, fairTaskMgr, s.mockHistoryClient, s.logger, s.mockNamespaceCache, s.mockMatchingClient, s.mockVisibilityManager,
		s.mockHostInfoProvider, s.mockServiceResolver, s.mockNexusEndpointManager)
}

func newMatchingEngine(
	config *Config, taskMgr persistence.TaskManager, fairTaskMgr persistence.FairTaskManager,
	mockHistoryClient historyservice.HistoryServiceClient,
	logger log.Logger, mockNamespaceCache namespace.Registry, mockMatchingClient matchingservice.MatchingServiceClient,
	mockVisibilityManager manager.VisibilityManager, mockHostInfoProvider membership.HostInfoProvider,
	mockServiceResolver membership.ServiceResolver, nexusEndpointManager persistence.NexusEndpointManager,
) *matchingEngineImpl {
	ts := clock.NewRealTimeSource()
	e := &matchingEngineImpl{
		taskManager:     taskMgr,
		fairTaskManager: fairTaskMgr,
		historyClient:   mockHistoryClient,

		partitions: make(map[tqid.PartitionKey]taskQueuePartitionManager),
		gaugeMetrics: gaugeMetrics{
			loadedTaskQueueFamilyCount:    make(map[taskQueueCounterKey]int),
			loadedTaskQueueCount:          make(map[taskQueueCounterKey]int),
			loadedTaskQueuePartitionCount: make(map[taskQueueCounterKey]int),
			loadedPhysicalTaskQueueCount:  make(map[taskQueueCounterKey]int),
		},
		queryResults:        collection.NewSyncMap[taskResultKey, chan *queryResult](),
		logger:              logger,
		throttledLogger:     log.ThrottledLogger(logger),
		metricsHandler:      metrics.NoopMetricsHandler,
		matchingRawClient:   mockMatchingClient,
		tokenSerializer:     tasktoken.NewSerializer(),
		config:              config,
		namespaceRegistry:   mockNamespaceCache,
		hostInfoProvider:    mockHostInfoProvider,
		serviceResolver:     mockServiceResolver,
		membershipChangedCh: make(chan *membership.ChangedEvent, 1),
		routeChecksCh:       make(chan struct{}, 1),
		clusterMeta:         clustertest.NewMetadataForTest(cluster.NewTestClusterMetadataConfig(false, true)),
		timeSource:          ts,
		visibilityManager:   mockVisibilityManager,
		nexusEndpointClient: newEndpointClient(config.NexusEndpointsRefreshInterval, nexusEndpointManager),
		fcReadiness:         fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection())),
	}
	e.nexusEndpointsOwnershipLostCh.Store(make(chan struct{}))
	return e
}

func (s *matchingEngineSuite) newPartitionManager(prtn tqid.Partition, config *Config) taskQueuePartitionManager {
	tqConfig := newTaskQueueConfig(prtn.TaskQueue(), config, matchingTestNamespace)
	logger, _, metricsHandler := s.matchingEngine.loggerAndMetricsForPartition(s.ns, prtn, tqConfig)
	pm, err := newTaskQueuePartitionManager(s.matchingEngine, s.ns, prtn, tqConfig, logger, logger, metricsHandler, &mockUserDataManager{})
	s.Require().NoError(err)
	return pm
}

func (s *matchingEngineSuite) TestDescribeTaskQueuePartitionOnlyIfLoaded() {
	taskQueue := testvars.New(s.T()).TaskQueue()
	partition := tqid.MustNormalPartitionFromRpcName(
		taskQueue.GetName(),
		s.ns.ID().String(),
		enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	)
	request := &matchingservice.DescribeTaskQueuePartitionRequest{
		NamespaceId: s.ns.ID().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     partition.TaskQueue().Name(),
			TaskQueueType: partition.TaskType(),
		},
		Versions: &taskqueuepb.TaskQueueVersionSelection{
			Unversioned: true,
			AllActive:   true,
		},
		ReportInternalTaskQueueStatus: true,
		OnlyIfLoaded:                  true,
	}

	_, err := s.matchingEngine.DescribeTaskQueuePartition(context.Background(), request)
	var failedPrecondition *serviceerror.FailedPrecondition
	s.Require().ErrorAs(err, &failedPrecondition)
	s.matchingEngine.partitionsLock.RLock()
	partitionCount := len(s.matchingEngine.partitions)
	s.matchingEngine.partitionsLock.RUnlock()
	s.Zero(partitionCount)

	mockPM := NewMocktaskQueuePartitionManager(s.controller)
	mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil)
	mockPM.EXPECT().Describe(
		gomock.Any(),
		map[string]bool{"": true},
		true,
		false,
		false,
		true,
		true,
	).Return(&matchingservice.DescribeTaskQueuePartitionResponse{}, nil)
	mockPM.EXPECT().Stop(gomock.Any()).AnyTimes()
	s.matchingEngine.updateTaskQueue(partition, mockPM)

	_, err = s.matchingEngine.DescribeTaskQueuePartition(context.Background(), request)
	s.Require().NoError(err)
}

// captureNPollDeadlines injects a mock partition manager, runs n sequential polls, and returns
// the context deadline observed inside each pm.PollTask call.
func (s *matchingEngineSuite) captureNPollDeadlines(
	partition tqid.Partition,
	longPollInterval time.Duration,
	meta *pollMetadata,
	n int,
) []time.Time {
	mockPM := NewMocktaskQueuePartitionManager(s.controller)
	mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).Times(n)
	mockPM.EXPECT().LongPollExpirationInterval().Return(longPollInterval).Times(n)
	mockPM.EXPECT().Stop(gomock.Any()).AnyTimes()

	deadlines := make([]time.Time, 0, n)
	mockPM.EXPECT().PollTask(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *pollMetadata) (*internalTask, bool, error) {
			dl, _ := ctx.Deadline()
			deadlines = append(deadlines, dl)
			return nil, false, errNoTasks
		},
	).Times(n)

	s.matchingEngine.partitionsLock.Lock()
	s.matchingEngine.partitions[partition.Key()] = mockPM
	s.matchingEngine.partitionsLock.Unlock()

	for range n {
		_, _, _ = s.matchingEngine.pollTask(context.Background(), partition, meta)
	}
	return deadlines
}

func deadlineSpread(deadlines []time.Time) time.Duration {
	lo, hi := deadlines[0], deadlines[0]
	for _, d := range deadlines[1:] {
		if d.Before(lo) {
			lo = d
		}
		if d.After(hi) {
			hi = d
		}
	}
	return hi.Sub(lo)
}

// TestNonForwardedPollsHaveSpreadExpirations verifies that non-forwarded polls receive different
// expiration times, which is the mechanism that prevents a thundering herd of simultaneous worker
// reconnects when a wave of long polls all expire at the same instant.
func (s *matchingEngineSuite) TestNonForwardedPollsHaveSpreadExpirations() {
	const n = 20
	partition := newRootPartition(s.ns.ID().String(), "spread-tq", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	deadlines := s.captureNPollDeadlines(partition, 60*time.Second, &pollMetadata{}, n)

	spread := deadlineSpread(deadlines)
	s.Greater(spread, 5*time.Second, "non-forwarded polls must have varied expirations to prevent thundering herd")
	s.LessOrEqual(spread, time.Duration(float64(60*time.Second)*forwardedPollJitterRatio))
}

// TestForwardedPollsHaveConsistentExpirations verifies that forwarded polls all receive the same
// expiration — jitter was already applied at the leaf partition and must not compound.
func (s *matchingEngineSuite) TestForwardedPollsHaveConsistentExpirations() {
	const n = 20
	partition := newRootPartition(s.ns.ID().String(), "forwarded-tq", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	deadlines := s.captureNPollDeadlines(partition, 60*time.Second, &pollMetadata{forwardedFrom: "leaf"}, n)

	s.Less(deadlineSpread(deadlines), 100*time.Millisecond, "forwarded polls must not receive additional jitter")
}

// TestShortIntervalPollsHaveConsistentExpirations verifies that polls with a configured interval
// below the minimum threshold are not jittered — a 10s jitter would be disproportionate for a
// short timeout and is simply skipped.
func (s *matchingEngineSuite) TestShortIntervalPollsHaveConsistentExpirations() {
	const n = 20
	partition := newRootPartition(s.ns.ID().String(), "short-interval-tq", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	deadlines := s.captureNPollDeadlines(partition, forwardedPollMinInterval-time.Second, &pollMetadata{}, n)

	s.Less(deadlineSpread(deadlines), 100*time.Millisecond, "polls below the minimum interval must not be jittered")
}

func (s *matchingEngineSuite) TestPollActivityTaskQueuesEmptyResult() {
	s.PollForTasksEmptyResultTest(context.Background(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueuesEmptyResult() {
	s.PollForTasksEmptyResultTest(context.Background(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)
}

func (s *matchingEngineSuite) TestPollActivityTaskQueuesEmptyResultWithShortContext() {
	shortContextTimeout := returnEmptyTaskTimeBudget + 10*time.Millisecond
	callContext, cancel := context.WithTimeout(context.Background(), shortContextTimeout)
	defer cancel()
	s.PollForTasksEmptyResultTest(callContext, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueuesEmptyResultWithShortContext() {
	shortContextTimeout := returnEmptyTaskTimeBudget + 10*time.Millisecond
	callContext, cancel := context.WithTimeout(context.Background(), shortContextTimeout)
	defer cancel()
	s.PollForTasksEmptyResultTest(callContext, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
}

func (s *matchingEngineSuite) PollForTasksEmptyResultTest(callContext context.Context, taskType enumspb.TaskQueueType) {
	s.matchingEngine.config.RangeSize = 2 // to test that range is not updated without tasks
	if _, ok := callContext.Deadline(); !ok {
		s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(10 * time.Millisecond)
	}

	namespaceID := uuid.NewString()
	tl := "makeToast"
	identity := "selfDrivingToaster"

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	var taskQueueType enumspb.TaskQueueType
	tlID := newUnversionedRootQueueKey(namespaceID, tl, taskType)
	const pollCount = 10
	for range pollCount {
		if taskType == enumspb.TASK_QUEUE_TYPE_ACTIVITY {
			pollResp, err := s.matchingEngine.PollActivityTaskQueue(callContext, &matchingservice.PollActivityTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollActivityTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  identity,
				},
			}, metrics.NoopMetricsHandler)
			s.NoError(err)
			s.Equal(emptyPollActivityTaskQueueResponse, pollResp)

			taskQueueType = enumspb.TASK_QUEUE_TYPE_ACTIVITY
		} else {
			resp, err := s.matchingEngine.PollWorkflowTaskQueue(callContext, &matchingservice.PollWorkflowTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  identity,
				},
			}, metrics.NoopMetricsHandler)
			s.NoError(err)
			s.Equal(emptyPollWorkflowTaskQueueResponse, resp)

			taskQueueType = enumspb.TASK_QUEUE_TYPE_WORKFLOW
		}
		select {
		case <-callContext.Done():
			s.FailNow("Call context has expired.")
		default:
		}
		// check the poller information
		descResp, err := s.matchingEngine.DescribeTaskQueue(context.Background(), &matchingservice.DescribeTaskQueueRequest{
			NamespaceId: namespaceID,
			DescRequest: &workflowservice.DescribeTaskQueueRequest{
				TaskQueue:              taskQueue,
				TaskQueueType:          taskQueueType,
				IncludeTaskQueueStatus: false,
			},
		})
		s.NoError(err)
		s.Len(descResp.DescResponse.Pollers, 1)
		s.Equal(identity, descResp.DescResponse.Pollers[0].GetIdentity())
		s.NotEmpty(descResp.DescResponse.Pollers[0].GetLastAccessTime())
		s.Nil(descResp.DescResponse.GetTaskQueueStatus())
	}
	s.EqualValues(1, s.taskManager.getQueueDataByKey(tlID).RangeID())
}

func (s *matchingEngineSuite) TestOnlyUnloadMatchingInstance() {
	prtn := newRootPartition(
		uuid.NewString(),
		"makeToast",
		enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	tqm, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), prtn, true, loadCauseUnspecified)
	s.Require().NoError(err)

	tqm2 := s.newPartitionManager(prtn, s.matchingEngine.config)

	// try to unload a different tqMgr instance with the same taskqueue ID
	s.matchingEngine.unloadTaskQueuePartition(tqm2, unloadCauseUnspecified)

	got, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), prtn, true, loadCauseUnspecified)
	s.Require().NoError(err)
	s.Require().Same(tqm, got,
		"Unload call with non-matching taskQueuePartitionManager should not cause unload")

	// this time unload the right tqMgr
	s.matchingEngine.unloadTaskQueuePartition(tqm, unloadCauseUnspecified)

	got, _, err = s.matchingEngine.getTaskQueuePartitionManager(context.Background(), prtn, true, loadCauseUnspecified)
	s.Require().NoError(err)
	s.Require().NotSame(tqm, got,
		"Unload call with matching incarnation should have caused unload")
}

func (s *matchingEngineSuite) TestFailAddTaskWithHistoryExhausted() {
	tqName := "testFailAddTaskWithHistoryExhausted"
	historyError := consts.ErrResourceExhaustedBusyWorkflow
	s.testFailAddTaskWithHistoryError(tqName, false, historyError, nil)
}

func (s *matchingEngineSuite) TestFailAddTaskWithHistoryError() {
	s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")
	historyError := serviceerror.NewInternal("nothing to start")
	tqName := "testFailAddTaskWithHistoryError"
	s.testFailAddTaskWithHistoryError(tqName, true, historyError, nil) // expectedError shall be nil since history drops the task
}

func (s *matchingEngineSuite) testFailAddTaskWithHistoryError(
	tqName string,
	expectSyncMatch bool,
	recordError error,
	expectedError error,
) {
	namespaceID := namespace.ID(uuid.NewString())
	identity := "identity"

	stickyTaskQueue := &taskqueuepb.TaskQueue{Name: tqName, Kind: enumspb.TASK_QUEUE_KIND_STICKY}

	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(1 * time.Second)

	runID := uuid.NewString()
	workflowID := "workflow1"
	execution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}
	scheduledEventID := int64(0)

	addRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:            namespaceID.String(),
		Execution:              execution,
		ScheduledEventId:       scheduledEventID,
		TaskQueue:              stickyTaskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
	}

	pollRequest := matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: stickyTaskQueue,
			Identity:  identity,
		},
	}

	wg := sync.WaitGroup{}
	wg.Go(func() {
		_, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &pollRequest, metrics.NoopMetricsHandler)
		if err != nil {
			s.logger.Info(err.Error())
		}
	})

	s.awaitWaitingPoller()

	recordWorkflowTaskStartedResponse := &historyservice.RecordWorkflowTaskStartedResponse{
		PreviousStartedEventId:     scheduledEventID,
		ScheduledEventId:           scheduledEventID + 1,
		Attempt:                    1,
		StickyExecutionEnabled:     true,
		WorkflowExecutionTaskQueue: &taskqueuepb.TaskQueue{Name: tqName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		History:                    &historypb.History{Events: []*historypb.HistoryEvent{}},
		NextPageToken:              nil,
	}

	s.mockHistoryClient.EXPECT().
		RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *historyservice.RecordWorkflowTaskStartedRequest, _ ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(10 * time.Millisecond)
			return nil, recordError
		})

	s.mockHistoryClient.EXPECT().
		RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(recordWorkflowTaskStartedResponse, nil).AnyTimes()

	_, syncMatch, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)

	s.Equal(syncMatch, expectSyncMatch)
	if expectedError != nil {
		s.ErrorAs(err, &expectedError)
	} else {
		s.NoError(err)
	}
	wg.Wait()
}

// awaitWaitingPoller waits until a poller is blocked in the matcher, ready for a sync match.
func (s *matchingEngineSuite) awaitWaitingPoller() {
	s.T().Helper()
	await.RequireTrue(s.T(), func() bool {
		for _, p := range s.matchingEngine.getTaskQueuePartitions(10) {
			pm, ok := p.(*taskQueuePartitionManagerImpl)
			if !ok {
				continue
			}
			pq, err := pm.defaultQueueFuture.GetIfReady()
			if err != nil || pq == nil {
				continue
			}
			pqImpl, ok := pq.(*physicalTaskQueueManagerImpl)
			if !ok {
				continue
			}
			if pqImpl.matcher.HasWaitingPoller() {
				return true
			}
		}
		return false
	}, awaitQuickly)
}

func (s *matchingEngineSuite) TestSyncMatchDeliversWorkflowTaskStartedAfterTimeout() {
	s.testSyncMatchDeliversStartedWorkflowTask(false)
}

func (s *matchingEngineSuite) TestSyncMatchDeliversWorkflowTaskAfterLostStartedResponse() {
	s.testSyncMatchDeliversStartedWorkflowTask(true)
}

// History saves the start of the workflow task, but its response is late or lost. The caller must get its answer in
// time, and the worker must get the task.
func (s *matchingEngineSuite) testSyncMatchDeliversStartedWorkflowTask(firstResponseLost bool) {
	tv := testvars.New(s.T())
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(5 * time.Second)

	sendStartedResponse := make(chan struct{})
	var startedRequestID atomic.Pointer[string]
	s.mockHistoryClient.EXPECT().
		RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, req *historyservice.RecordWorkflowTaskStartedRequest, _ ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			requestID := req.GetRequestId()
			first := startedRequestID.CompareAndSwap(nil, &requestID)
			if *startedRequestID.Load() != requestID {
				return nil, serviceerrors.NewTaskAlreadyStarted("Workflow")
			}
			sendResponse := sendStartedResponse
			if first && firstResponseLost {
				sendResponse = nil
			}
			select {
			case <-sendResponse:
				return &historyservice.RecordWorkflowTaskStartedResponse{
					ScheduledEventId:           req.GetScheduledEventId(),
					StartedEventId:             req.GetScheduledEventId() + 1,
					Attempt:                    1,
					WorkflowExecutionTaskQueue: tv.TaskQueue(),
					History:                    &historypb.History{},
				}, nil
			case <-ctx.Done():
				return nil, serviceerror.NewDeadlineExceeded(ctx.Err().Error())
			}
		}).
		AnyTimes()

	type pollResult struct {
		resp *matchingservice.PollWorkflowTaskQueueResponseWithRawHistory
		err  error
	}
	pollResults := make(chan pollResult, 1)
	go func() {
		resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
			NamespaceId: s.ns.ID().String(),
			PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
				TaskQueue: tv.TaskQueue(),
				Identity:  tv.WorkerIdentity(),
			},
		}, metrics.NoopMetricsHandler)
		pollResults <- pollResult{resp: resp, err: err}
	}()
	s.awaitWaitingPoller()

	_, syncMatch, err := s.matchingEngine.AddWorkflowTask(context.Background(), &matchingservice.AddWorkflowTaskRequest{
		NamespaceId:            s.ns.ID().String(),
		Execution:              tv.WorkflowExecution(),
		ScheduledEventId:       2,
		TaskQueue:              tv.TaskQueue(),
		ScheduleToStartTimeout: durationpb.New(100 * time.Second),
	})
	s.True(syncMatch)
	s.True(common.IsContextDeadlineExceededErr(err), "expected a deadline error, got %v", err)

	close(sendStartedResponse)
	result := await.Rcv(s.T(), pollResults)
	s.NoError(result.err)
	s.Equal(tv.WorkflowID(), result.resp.GetWorkflowExecution().GetWorkflowId(), "the worker did not get the started task")
}

// History never answers. The caller of a sync match must get its answer after the first call.
func TestRecordSyncMatchTaskStartedWithoutResponse(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		task := &internalTask{responseC: make(chan taskResponse, 1)}
		start := time.Now()
		var callTimes []time.Duration
		var callerAnswered []bool
		_, err := recordTaskStarted(t.Context(), log.NewNoopLogger(), task, 0, func(ctx context.Context) (int, error) {
			callTimes = append(callTimes, time.Since(start))
			callerAnswered = append(callerAnswered, len(task.responseC) == 1)
			<-ctx.Done()
			return 0, ctx.Err()
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, []time.Duration{0, recordTaskStartedSyncMatchTimeout}, callTimes)
		require.Equal(t, []bool{false, true}, callerAnswered)
		require.Equal(t, recordTaskStartedDefaultTimeout, time.Since(start))
	})
}

func TestRecordBacklogTaskStarted(t *testing.T) {
	t.Parallel()

	const never = time.Hour
	type reply struct {
		after time.Duration
		err   error
	}
	unavailable := serviceerror.NewUnavailable("unavailable")
	alreadyStarted := serviceerrors.NewTaskAlreadyStarted("Activity")
	for _, tc := range []struct {
		name      string
		replies   []reply // of the first and the second call
		timeout   time.Duration
		noRetry   bool
		wantCall  int // the call that delivers the task, 0 for none
		wantErr   error
		wantCalls int
		wantAfter time.Duration
	}{
		{name: "InTime", replies: []reply{{after: 900 * time.Millisecond}}, wantCall: 1, wantCalls: 1, wantAfter: 900 * time.Millisecond},
		{name: "FailsInTime", replies: []reply{{err: alreadyStarted}}, wantErr: alreadyStarted, wantCalls: 1},
		{name: "FirstLost", replies: []reply{{after: never}, {}}, wantCall: 2, wantCalls: 2, wantAfter: time.Second},
		{name: "FirstSlow", replies: []reply{{after: 9 * time.Second}, {after: never}}, wantCall: 1, wantCalls: 2, wantAfter: 9 * time.Second},
		{name: "SecondFailsFirstSlow", replies: []reply{{after: 3 * time.Second}, {err: unavailable}}, wantCall: 1, wantCalls: 2, wantAfter: 3 * time.Second},
		{name: "FirstLostNoRetry", replies: []reply{{after: never}}, noRetry: true, wantErr: context.DeadlineExceeded, wantCalls: 1, wantAfter: 10 * time.Second},
		{name: "BothLost", replies: []reply{{after: never}, {after: never}}, wantErr: context.DeadlineExceeded, wantCalls: 2, wantAfter: 10 * time.Second},
		{name: "FirstLostSecondFails", replies: []reply{{after: never}, {err: alreadyStarted}}, wantErr: alreadyStarted, wantCalls: 2, wantAfter: 10 * time.Second},
		{name: "PollEnds", replies: []reply{{after: never}, {after: never}}, timeout: 2 * time.Second, wantErr: context.DeadlineExceeded, wantCalls: 2, wantAfter: 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), cmp.Or(tc.timeout, recordTaskStartedDefaultTimeout))
				defer cancel()
				var calls atomic.Int32
				start := time.Now()
				retryDelay := time.Second
				if tc.noRetry {
					retryDelay = 0
				}
				got, err := recordBacklogTaskStarted(ctx, log.NewNoopLogger(), retryDelay, func(ctx context.Context) (int, error) {
					call := int(calls.Add(1))
					reply := tc.replies[call-1]
					select {
					case <-time.After(reply.after):
						return call, reply.err
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				})
				require.Equal(t, tc.wantAfter, time.Since(start))
				require.Equal(t, tc.wantCalls, int(calls.Load()))
				require.ErrorIs(t, err, tc.wantErr)
				if tc.wantErr == nil {
					require.Equal(t, tc.wantCall, got)
				}
			})
		})
	}
}

// A panic in a call must become a retryable error.
func TestRecordBacklogTaskStartedPanic(t *testing.T) {
	t.Parallel()

	t.Run("First", func(t *testing.T) {
		_, err := recordBacklogTaskStarted(t.Context(), log.NewNoopLogger(), time.Hour, func(context.Context) (int, error) {
			panic("first call")
		})
		var unavailable *serviceerror.Unavailable
		require.ErrorAs(t, err, &unavailable)
	})
	t.Run("SecondWhileFirstIsSlow", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			got, err := recordBacklogTaskStarted(t.Context(), log.NewNoopLogger(), time.Second, func(context.Context) (int32, error) {
				call := calls.Add(1)
				if call == 2 {
					panic("second call")
				}
				<-time.After(3 * time.Second)
				return call, nil
			})
			require.NoError(t, err)
			require.Equal(t, int32(1), got)
			require.Equal(t, int32(2), calls.Load())
		})
	})
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueues() {
	namespaceID := namespace.ID(uuid.NewString())
	tl := "makeToast"
	stickyTl := "makeStickyToast"
	stickyTlKind := enumspb.TASK_QUEUE_KIND_STICKY
	identity := "selfDrivingToaster"

	stickyTaskQueue := &taskqueuepb.TaskQueue{Name: stickyTl, Kind: stickyTlKind}

	s.matchingEngine.config.RangeSize = 2 // to test that range is not updated without tasks
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(10 * time.Millisecond)

	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowType := &commonpb.WorkflowType{
		Name: "workflow",
	}
	execution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}
	scheduledEventID := int64(0)

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordWorkflowTaskStartedRequest, arg2 ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordWorkflowTaskStartedRequest")
			response := &historyservice.RecordWorkflowTaskStartedResponse{
				WorkflowType:               workflowType,
				PreviousStartedEventId:     scheduledEventID,
				ScheduledEventId:           scheduledEventID + 1,
				Attempt:                    1,
				StickyExecutionEnabled:     true,
				WorkflowExecutionTaskQueue: &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				History:                    &historypb.History{Events: []*historypb.HistoryEvent{}},
				NextPageToken:              nil,
			}
			return response, nil
		}).AnyTimes()

	addRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:            namespaceID.String(),
		Execution:              execution,
		ScheduledEventId:       scheduledEventID,
		TaskQueue:              stickyTaskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
	}

	_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	// fail due to no sticky worker
	s.ErrorAs(err, new(*serviceerrors.StickyWorkerUnavailable))
	// poll the sticky queue, should get no result
	resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: stickyTaskQueue,
			Identity:  identity,
		},
	}, metrics.NoopMetricsHandler)
	s.NoError(err)
	s.Equal(emptyPollWorkflowTaskQueueResponse, resp)

	// add task to sticky queue again, this time it should pass
	_, _, err = s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	s.NoError(err)

	resp, err = s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: stickyTaskQueue,
			Identity:  identity,
		},
	}, metrics.NoopMetricsHandler)
	s.NoError(err)

	expectedResp := &matchingservice.PollWorkflowTaskQueueResponseWithRawHistory{
		TaskToken:              resp.TaskToken,
		WorkflowExecution:      execution,
		WorkflowType:           workflowType,
		PreviousStartedEventId: scheduledEventID,
		StartedEventId:         common.EmptyEventID,
		Attempt:                1,
		NextEventId:            common.EmptyEventID,
		BacklogCountHint:       0,
		StickyExecutionEnabled: true,
		Query:                  nil,
		TransientWorkflowTask:  nil,
		WorkflowExecutionTaskQueue: &taskqueuepb.TaskQueue{
			Name: tl,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		BranchToken:   nil,
		ScheduledTime: nil,
		StartedTime:   nil,
		Queries:       nil,
		History:       &historypb.History{Events: []*historypb.HistoryEvent{}},
		NextPageToken: nil,
	}

	s.NoError(err)
	s.Equal(expectedResp, resp)
}

func TestForwardedWorkflowPollUsesReceivingPartitionBacklogHint(t *testing.T) {
	t.Parallel()

	// Give the forwarding target a distinct hint so the test can tell which
	// partition supplied the worker's hint.
	const forwardedResponseBacklogHint int64 = 100
	for _, tc := range []struct {
		name                        string
		sticky                      bool
		pollingQueueBacklogHint     int64
		omitPollingQueueBacklogHint bool
		workerResponseBacklogHint   int64
	}{
		{name: "empty sticky queue reports zero", sticky: true, workerResponseBacklogHint: 0},
		{name: "sticky queue reports its own backlog", sticky: true, pollingQueueBacklogHint: 5, workerResponseBacklogHint: 5},
		{name: "normal poll reports the receiving partition's backlog", pollingQueueBacklogHint: 5, workerResponseBacklogHint: 5},
		{name: "poll without a receiving partition hint keeps the forwarded hint", omitPollingQueueBacklogHint: true, workerResponseBacklogHint: forwardedResponseBacklogHint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tv := testvars.New(t)
			queue := tv.TaskQueue()
			if tc.sticky {
				queue = tv.StickyTaskQueue()
			}
			partition, err := tqid.PartitionFromProto(queue, tv.NamespaceID().String(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)
			require.NoError(t, err)

			// The normal partition starts the task and puts its own backlog hint in the response.
			forwardedResponse := &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken:        []byte("forwarded-task-token"),
				BacklogCountHint: forwardedResponseBacklogHint,
			}
			task := newInternalStartedTask(&startedTaskInfo{workflowTaskInfo: forwardedResponse})
			if !tc.omitPollingQueueBacklogHint {
				// The queue manager that received the poll provides its backlog hint.
				task.backlogCountHint = func() int64 { return tc.pollingQueueBacklogHint }
			}

			partitionManager := NewMocktaskQueuePartitionManager(gomock.NewController(t))
			partitionManager.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil)
			partitionManager.EXPECT().LongPollExpirationInterval().Return(time.Minute)
			partitionManager.EXPECT().PollTask(gomock.Any(), gomock.Any()).Return(task, false, nil)

			engine := &matchingEngineImpl{
				timeSource: clock.NewRealTimeSource(),
				partitions: map[tqid.PartitionKey]taskQueuePartitionManager{
					partition.Key(): partitionManager,
				},
			}
			response, err := engine.PollWorkflowTaskQueue(t.Context(), &matchingservice.PollWorkflowTaskQueueRequest{
				NamespaceId: tv.NamespaceID().String(),
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					Namespace: tv.NamespaceName().String(),
					TaskQueue: queue,
					Identity:  tv.WorkerIdentity(),
				},
			}, metrics.NoopMetricsHandler)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, &matchingservice.PollWorkflowTaskQueueResponseWithRawHistory{
				TaskToken:        forwardedResponse.GetTaskToken(),
				BacklogCountHint: tc.workerResponseBacklogHint,
			}, response)
			require.Equal(t, forwardedResponseBacklogHint, forwardedResponse.GetBacklogCountHint())
		})
	}
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueues_NamespaceHandover() {
	namespaceID := uuid.NewString()
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:            namespaceID,
		Execution:              &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId:       int64(0),
		TaskQueue:              taskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
	}

	// add multiple workflow tasks, but matching should not keep polling new tasks
	// upon getting namespace handover error when recording start for the first task
	_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	s.NoError(err)
	_, _, err = s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	s.NoError(err)

	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, common.ErrNamespaceHandover).Times(1)

	resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	s.Nil(resp)
	s.Equal(common.ErrNamespaceHandover.Error(), err.Error())
}

// captureDroppedOnEngine points the engine's root metrics handler at a capture handler
// so drops emitted down the partition handler chain are recorded. Must be called once
// before any task queue partitions are created.
func (s *matchingEngineSuite) captureDroppedOnEngine() *metricstest.CaptureHandler {
	s.Empty(s.matchingEngine.getTaskQueuePartitions(1), "captureDroppedOnEngine must run before any partition is loaded")
	capture := metricstest.NewCaptureHandler()
	s.matchingEngine.metricsHandler = capture
	return capture
}

// TestPollActivityTaskQueues_DroppedTaskMetric asserts each error path that drops an
// activity task emits tasks_dropped with the right `reason` tag.
func (s *matchingEngineSuite) TestPollActivityTaskQueues_DroppedTaskMetric() {
	capture := s.captureDroppedOnEngine()

	cases := []struct {
		name       string
		err        error
		wantReason string
		expectLog  bool // Internal/DataLoss log at Error level via nonRetryableErrorsDropTask
	}{
		{"Internal", serviceerror.NewInternal("boom"), dropReasonInternalError.tag().Value, true},
		{"DataLoss", serviceerror.NewDataLoss("boom"), dropReasonDataLoss.tag().Value, true},
		{"NotFound", serviceerror.NewNotFound("gone"), dropReasonNotFound.tag().Value, false},
		{"TaskAlreadyStarted", serviceerrors.NewTaskAlreadyStarted("activity"), dropReasonInvalid.tag().Value, false},
		{"ObsoleteDispatchBuildId", serviceerrors.NewObsoleteDispatchBuildId("bad build id"), dropReasonInvalid.tag().Value, false},
		{"ObsoleteMatchingTask", serviceerrors.NewObsoleteMatchingTask("obsolete"), dropReasonInvalid.tag().Value, false},
		{"ActivityStartDuringTransition", serviceerrors.NewActivityStartDuringTransition(), dropReasonInvalid.tag().Value, false},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			if tc.expectLog {
				s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")
			}

			namespaceID := uuid.NewString()
			taskQueue := &taskqueuepb.TaskQueue{Name: "queue-" + tc.name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

			_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &matchingservice.AddActivityTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: uuid.NewString()},
				ScheduledEventId:       int64(5),
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(0),
			})
			s.NoError(err)

			s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, tc.err).Times(1)

			c := capture.StartCapture()
			defer capture.StopCapture(c)

			resp, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollActivityTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  "identity",
				},
			}, metrics.NoopMetricsHandler)
			protorequire.ProtoEqual(s.T(), emptyPollActivityTaskQueueResponse, resp)
			s.NoError(err)

			recordings := c.Snapshot()[metrics.DroppedTasksCounter.Name()]
			s.Len(recordings, 1, "expected one tasks_dropped emission for %s", tc.name)
			s.Equal(tc.wantReason, recordings[0].Tags["reason"])
			// The task left the backlog once: as a drop, not also as a poll_success.
			s.Empty(c.Snapshot()[metrics.PollSuccessPerTaskQueueCounter.Name()], "poll_success for dropped task (%s)", tc.name)
		})
	}
}

// TestPollWorkflowTaskQueues_DroppedTaskMetric is the workflow counterpart of
// TestPollActivityTaskQueues_DroppedTaskMetric (no ActivityStartDuringTransition arm).
func (s *matchingEngineSuite) TestPollWorkflowTaskQueues_DroppedTaskMetric() {
	capture := s.captureDroppedOnEngine()

	cases := []struct {
		name       string
		err        error
		wantReason string
		expectLog  bool
	}{
		{"Internal", serviceerror.NewInternal("boom"), dropReasonInternalError.tag().Value, true},
		{"DataLoss", serviceerror.NewDataLoss("boom"), dropReasonDataLoss.tag().Value, true},
		{"NotFound", serviceerror.NewNotFound("gone"), dropReasonNotFound.tag().Value, false},
		{"TaskAlreadyStarted", serviceerrors.NewTaskAlreadyStarted("workflow"), dropReasonInvalid.tag().Value, false},
		{"ObsoleteDispatchBuildId", serviceerrors.NewObsoleteDispatchBuildId("bad build id"), dropReasonInvalid.tag().Value, false},
		{"ObsoleteMatchingTask", serviceerrors.NewObsoleteMatchingTask("obsolete"), dropReasonInvalid.tag().Value, false},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			if tc.expectLog {
				s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")
			}

			namespaceID := uuid.NewString()
			taskQueue := &taskqueuepb.TaskQueue{Name: "wf-queue-" + tc.name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

			_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &matchingservice.AddWorkflowTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              &commonpb.WorkflowExecution{WorkflowId: "wf-" + tc.name, RunId: uuid.NewString()},
				ScheduledEventId:       int64(0),
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			})
			s.NoError(err)

			s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, tc.err).Times(1)

			c := capture.StartCapture()
			defer capture.StopCapture(c)

			resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  "identity",
				},
			}, metrics.NoopMetricsHandler)
			protorequire.ProtoEqual(s.T(), emptyPollWorkflowTaskQueueResponse, resp)
			s.NoError(err)

			recordings := c.Snapshot()[metrics.DroppedTasksCounter.Name()]
			s.Len(recordings, 1, "expected one tasks_dropped emission for %s", tc.name)
			s.Equal(tc.wantReason, recordings[0].Tags["reason"])
			// The task left the backlog once: as a drop, not also as a poll_success.
			s.Empty(c.Snapshot()[metrics.PollSuccessPerTaskQueueCounter.Name()], "poll_success for dropped task (%s)", tc.name)
		})
	}
}

// TestPoll{Activity,Workflow}TaskQueues_DroppedTaskMetric_NoEmissionOnPropagatedErrors
// asserts errors propagated back to the caller (ResourceExhausted, NamespaceHandover) do
// not increment tasks_dropped.
func (s *matchingEngineSuite) TestPollActivityTaskQueues_DroppedTaskMetric_NoEmissionOnPropagatedErrors() {
	capture := s.captureDroppedOnEngine()

	cases := []struct {
		name string
		err  error
	}{
		{"ResourceExhausted", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "throttled")},
		{"NamespaceHandover", common.ErrNamespaceHandover},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			namespaceID := uuid.NewString()
			taskQueue := &taskqueuepb.TaskQueue{Name: "queue-noemit-" + tc.name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

			_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &matchingservice.AddActivityTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: uuid.NewString()},
				ScheduledEventId:       int64(5),
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			})
			s.NoError(err)

			s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, tc.err).Times(1)

			c := capture.StartCapture()
			defer capture.StopCapture(c)

			_, err = s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollActivityTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  "identity",
				},
			}, metrics.NoopMetricsHandler)
			s.Error(err, "%s should be propagated to the caller", tc.name)

			recordings := c.Snapshot()[metrics.DroppedTasksCounter.Name()]
			s.Empty(recordings, "tasks_dropped must not fire when the error is returned to the caller (%s)", tc.name)
		})
	}
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueues_DroppedTaskMetric_NoEmissionOnPropagatedErrors() {
	capture := s.captureDroppedOnEngine()

	cases := []struct {
		name string
		err  error
	}{
		{"ResourceExhausted", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "throttled")},
		{"NamespaceHandover", common.ErrNamespaceHandover},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			namespaceID := uuid.NewString()
			taskQueue := &taskqueuepb.TaskQueue{Name: "wf-queue-noemit-" + tc.name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

			_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &matchingservice.AddWorkflowTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              &commonpb.WorkflowExecution{WorkflowId: "wf-" + tc.name, RunId: uuid.NewString()},
				ScheduledEventId:       int64(0),
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			})
			s.NoError(err)

			s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, tc.err).Times(1)

			c := capture.StartCapture()
			defer capture.StopCapture(c)

			_, err = s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
				NamespaceId: namespaceID,
				PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue: taskQueue,
					Identity:  "identity",
				},
			}, metrics.NoopMetricsHandler)
			s.Error(err, "%s should be propagated to the caller", tc.name)

			recordings := c.Snapshot()[metrics.DroppedTasksCounter.Name()]
			s.Empty(recordings, "tasks_dropped must not fire when the error is returned to the caller (%s)", tc.name)
		})
	}
}

// TestDroppedTaskMetric_LabelKeysAreVersionScoped asserts a poll-path drop carries the
// full per-physical-queue (version-scoped) label-key set, matching every other
// tasks_dropped emission so the metric registers with a single, stable label set.
func (s *matchingEngineSuite) TestDroppedTaskMetric_LabelKeysAreVersionScoped() {
	capture := s.captureDroppedOnEngine()

	namespaceID := uuid.NewString()
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue-labelkeys", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &matchingservice.AddActivityTaskRequest{
		NamespaceId:            namespaceID,
		Execution:              &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: uuid.NewString()},
		ScheduledEventId:       int64(5),
		TaskQueue:              taskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(0),
	})
	s.NoError(err)

	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("gone")).Times(1)

	c := capture.StartCapture()
	_, err = s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	s.NoError(err)

	recordings := c.Snapshot()[metrics.DroppedTasksCounter.Name()]
	s.Require().Len(recordings, 1)
	capture.StopCapture(c)

	gotKeys := make([]string, 0, len(recordings[0].Tags))
	for k := range recordings[0].Tags {
		gotKeys = append(gotKeys, k)
	}

	// The full per-physical-queue label-key set.
	s.ElementsMatch([]string{
		"namespace",
		"namespace_state",
		"operation",
		"partition",
		"reason",
		metrics.TaskTypeTagName,
		"taskqueue",
		"worker_build_id",
		"worker_deployment_name",
		"worker_version",
	}, gotKeys)
}

func (s *matchingEngineSuite) TestPollActivityTaskQueues_InternalError() {
	s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")
	namespaceID := uuid.NewString()
	tl := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddActivityTaskRequest{
		NamespaceId:            namespaceID,
		Execution:              &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId:       int64(5),
		TaskQueue:              taskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(0),
	}

	// add an activity task
	_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
	s.NoError(err)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)))

	// task is dropped with no retry; RecordActivityTaskStarted should only be called once
	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewInternal("Internal error")).Times(1)
	resp, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	protoassert.ProtoEqual(s.T(), emptyPollActivityTaskQueueResponse, resp)
	s.NoError(err)
}

func (s *matchingEngineSuite) TestPollActivityTaskQueues_DataLossError() {
	s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")

	namespaceID := uuid.NewString()
	tl := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddActivityTaskRequest{
		NamespaceId:            namespaceID,
		Execution:              &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId:       int64(5),
		TaskQueue:              taskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(0),
	}

	// add an activity task
	_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
	s.NoError(err)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)))

	// task is dropped with no retry; RecordActivityTaskStarted should only be called once
	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewDataLoss("DataLoss Error")).Times(1)

	resp, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	protoassert.ProtoEqual(s.T(), emptyPollActivityTaskQueueResponse, resp)
	s.NoError(err)
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueues_InternalError() {
	s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")

	tqName := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: tqName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	wfExecution := &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()}

	// add a wf task
	s.addWorkflowTask(wfExecution, taskQueue)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tqName, enumspb.TASK_QUEUE_TYPE_WORKFLOW)))

	// task is dropped with no retry; RecordWorkflowTaskStarted should only be called once
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewInternal("internal error")).Times(1)

	resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	protoassert.ProtoEqual(s.T(), emptyPollWorkflowTaskQueueResponse, resp)
	s.NoError(err)
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueues_DataLossError() {
	s.logger.Expect(testlogger.Error, "dropping task due to non-nonretryable errors")

	tqName := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: tqName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	wfExecution := &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()}

	// add a wf task
	s.addWorkflowTask(wfExecution, taskQueue)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tqName, enumspb.TASK_QUEUE_TYPE_WORKFLOW)))

	// task is dropped with no retry; RecordWorkflowTaskStarted should only be called once
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewDataLoss("DataLoss error")).Times(1)

	resp, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	protoassert.ProtoEqual(s.T(), emptyPollWorkflowTaskQueueResponse, resp)
	s.NoError(err)
}

func (s *matchingEngineSuite) TestPollActivityTaskQueues_NamespaceHandover() {
	namespaceID := uuid.NewString()
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddActivityTaskRequest{
		NamespaceId:            namespaceID,
		Execution:              &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId:       int64(5),
		TaskQueue:              taskQueue,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
	}

	// add multiple activity tasks, but matching should not keep polling new tasks
	// upon getting namespace handover error when recording start for the first task
	_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
	s.NoError(err)
	_, _, err = s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
	s.NoError(err)

	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, common.ErrNamespaceHandover).Times(1)
	resp, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	s.Nil(resp)
	s.Equal(common.ErrNamespaceHandover.Error(), err.Error())
}

func (s *matchingEngineSuite) TestAddActivityTasks() {
	s.AddTasksTest(enumspb.TASK_QUEUE_TYPE_ACTIVITY, false)
}

func (s *matchingEngineSuite) TestAddWorkflowTasks() {
	s.AddTasksTest(enumspb.TASK_QUEUE_TYPE_WORKFLOW, false)
}

func (s *matchingEngineSuite) TestAddWorkflowTasksForwarded() {
	s.AddTasksTest(enumspb.TASK_QUEUE_TYPE_WORKFLOW, true)
}

func (s *matchingEngineSuite) AddTasksTest(taskType enumspb.TaskQueueType, isForwarded bool) {
	s.matchingEngine.config.RangeSize = 300 // override to low number for the test

	namespaceID := s.ns.ID().String()
	tl := "makeToast"
	forwardedFrom := "/_sys/makeToast/1"

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	const taskCount = 111

	runID := uuid.NewString()
	workflowID := "workflow1"
	execution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	for i := range int64(taskCount) {
		scheduledEventID := i * 3
		var err error
		if taskType == enumspb.TASK_QUEUE_TYPE_ACTIVITY {
			addRequest := matchingservice.AddActivityTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              execution,
				ScheduledEventId:       scheduledEventID,
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			}
			if isForwarded {
				addRequest.ForwardInfo = &taskqueuespb.TaskForwardInfo{SourcePartition: forwardedFrom}
			}
			_, _, err = s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
		} else {
			addRequest := matchingservice.AddWorkflowTaskRequest{
				NamespaceId:            namespaceID,
				Execution:              execution,
				ScheduledEventId:       scheduledEventID,
				TaskQueue:              taskQueue,
				ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			}
			if isForwarded {
				addRequest.ForwardInfo = &taskqueuespb.TaskForwardInfo{SourcePartition: forwardedFrom}
			}
			_, _, err = s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
		}

		switch isForwarded {
		case false:
			s.NoError(err)
		case true:
			s.Equal(errRemoteSyncMatchFailed, err)
		}
	}

	switch isForwarded {
	case false:
		s.Equal(taskCount, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, taskType)))
	case true:
		s.Equal(0, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, taskType)))
	}
}

func (s *matchingEngineSuite) TestAddWorkflowTaskDoesNotLoadSticky() {
	addRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:            uuid.NewString(),
		Execution:              &commonpb.WorkflowExecution{RunId: uuid.NewString(), WorkflowId: "wf1"},
		ScheduledEventId:       0,
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "sticky", Kind: enumspb.TASK_QUEUE_KIND_STICKY},
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
	}
	_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	s.ErrorAs(err, new(*serviceerrors.StickyWorkerUnavailable))
	// check loaded queues
	s.matchingEngine.partitionsLock.RLock()
	defer s.matchingEngine.partitionsLock.RUnlock()
	s.Empty(s.matchingEngine.partitions)
}

func (s *matchingEngineSuite) TestQueryWorkflowDoesNotLoadSticky() {
	query := matchingservice.QueryWorkflowRequest{
		NamespaceId: uuid.NewString(),
		TaskQueue:   &taskqueuepb.TaskQueue{Name: "sticky", Kind: enumspb.TASK_QUEUE_KIND_STICKY},
		QueryRequest: &workflowservice.QueryWorkflowRequest{
			Namespace: "ns",
			Execution: &commonpb.WorkflowExecution{RunId: uuid.NewString(), WorkflowId: "wf1"},
			Query:     &querypb.WorkflowQuery{QueryType: "q"},
		},
	}
	_, err := s.matchingEngine.QueryWorkflow(context.Background(), &query)
	s.ErrorAs(err, new(*serviceerrors.StickyWorkerUnavailable))
	// check loaded queues
	s.matchingEngine.partitionsLock.RLock()
	defer s.matchingEngine.partitionsLock.RUnlock()
	s.Empty(s.matchingEngine.partitions)
}

/*
TestQueryWorkflowAssignedStickyWithoutPollers tests queries while the session worker is absent:
 1. Prepare assigned and ordinary sticky queues, both loaded and unloaded, without pollers.
 2. Verify ordinary sticky queues return StickyWorkerUnavailable.
 3. Verify queries with an exclusive session directive load the queue if needed and hold the query until a poller
    arrives, trusting the directive without reading the queue's metadata.
 4. Poll the query, answer it, and verify the waiting caller receives the answer.
*/
func (s *matchingEngineSuite) TestQueryWorkflowAssignedStickyWithoutPollers() {
	for _, tc := range []struct {
		name             string
		assigned, loaded bool
		directive        bool // History sends an exclusive session directive
	}{
		{name: "assigned unloaded", assigned: true, directive: true},
		{name: "assigned loaded", assigned: true, loaded: true, directive: true},
		{name: "directive without persisted assignment", directive: true},
		{name: "ordinary unloaded"},
		{name: "ordinary loaded", loaded: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).
				StickyPartition(tv.StickyTaskQueue().GetName())
			if tc.assigned {
				pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
				require.NoError(t, err)
				queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
				require.NoError(t, queue.AssignExclusiveWorker(tv.WorkflowID()))
				if !tc.loaded {
					s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
				}
			}
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, tc.loaded, loadCauseUnspecified)
			require.NoError(t, err)
			require.Equal(t, tc.loaded, pm != nil)
			require.False(t, stickyWorkerAvailable(pm))

			request := &matchingservice.QueryWorkflowRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(),
				QueryRequest: &workflowservice.QueryWorkflowRequest{
					Namespace: s.ns.Name().String(), Execution: tv.WorkflowExecution(),
					Query: &querypb.WorkflowQuery{QueryType: "q"},
				},
			}
			if tc.directive {
				request.SessionDirective = &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: true}
			}
			if !tc.directive {
				_, err := s.matchingEngine.QueryWorkflow(ctx, request)
				require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
				pm, _, err = s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
				require.NoError(t, err)
				require.Equal(t, tc.loaded, pm != nil)
				return
			}

			queryResult := future.NewFuture[*matchingservice.QueryWorkflowResponse]()
			go func() {
				response, err := s.matchingEngine.QueryWorkflow(ctx, request)
				queryResult.Set(response, err)
			}()
			await.Require(ctx, t, func(t *await.T) {
				pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(t.Context(), partition, false, loadCauseUnspecified)
				require.NoError(t, err)
				require.NotNil(t, pm)
				require.False(t, stickyWorkerAvailable(pm))
				data := &pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl).matcher.data
				data.lock.Lock()
				defer data.lock.Unlock()
				require.Equal(t, 1, data.tasks.Len())
			}, awaitQuickly)
			require.False(t, queryResult.Ready())

			pm, _, err = s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
			require.NoError(t, err)
			task, _, err := pm.PollTask(ctx, &pollMetadata{})
			require.NoError(t, err)
			require.NotNil(t, task)
			require.True(t, task.isQuery())
			protorequire.ProtoEqual(t, request, task.query.request)
			task.finish(nil)
			answer := payloads.EncodeString("answer")
			require.NoError(t, s.matchingEngine.RespondQueryTaskCompleted(ctx, &matchingservice.RespondQueryTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(), TaskId: task.query.taskID,
				CompletedRequest: &workflowservice.RespondQueryTaskCompletedRequest{
					CompletedType: enumspb.QUERY_RESULT_TYPE_ANSWERED, QueryResult: answer,
				},
			}, metrics.NoopMetricsHandler))
			response, err := queryResult.Get(ctx)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, &matchingservice.QueryWorkflowResponse{QueryResult: answer}, response)
		})
	}
}

func (s *matchingEngineSuite) TestRespondQueryTaskCompleted_RejectsOtherNamespace() {
	tqName := "query-tq"
	taskQueue := &taskqueuepb.TaskQueue{Name: tqName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	execution := &commonpb.WorkflowExecution{WorkflowId: "wf1", RunId: uuid.NewString()}

	type queryOutcome struct {
		resp *matchingservice.QueryWorkflowResponse
		err  error
	}
	queryDone := make(chan queryOutcome, 1)
	go func() {
		resp, err := s.matchingEngine.QueryWorkflow(context.Background(), &matchingservice.QueryWorkflowRequest{
			NamespaceId: namespaceID,
			TaskQueue:   taskQueue,
			QueryRequest: &workflowservice.QueryWorkflowRequest{
				Namespace: "ns",
				Execution: execution,
				Query:     &querypb.WorkflowQuery{QueryType: "q"},
			},
		})
		queryDone <- queryOutcome{resp: resp, err: err}
	}()

	s.mockHistoryClient.EXPECT().GetMutableState(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&historyservice.GetMutableStateResponse{
			StickyTaskQueue: &taskqueuepb.TaskQueue{Name: tqName},
		}, nil).Times(1)
	var pollResp *matchingservice.PollWorkflowTaskQueueResponseWithRawHistory
	await.Require(context.Background(), s.T(), func(t *await.T) {
		var err error
		pollResp, err = s.matchingEngine.PollWorkflowTaskQueue(t.Context(), &matchingservice.PollWorkflowTaskQueueRequest{
			NamespaceId: namespaceID,
			PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
				TaskQueue: taskQueue,
				Identity:  "identity",
			},
		}, metrics.NoopMetricsHandler)
		require.NoError(t, err)
		require.NotNil(t, pollResp.GetQuery())
	}, awaitQuickly)

	queryToken, err := s.matchingEngine.tokenSerializer.DeserializeQueryTaskToken(pollResp.GetTaskToken())
	s.NoError(err)

	completed := &workflowservice.RespondQueryTaskCompletedRequest{
		CompletedType: enumspb.QUERY_RESULT_TYPE_ANSWERED,
		QueryResult:   payloads.EncodeString("answer"),
	}
	respond := func(nsID string) error {
		return s.matchingEngine.RespondQueryTaskCompleted(context.Background(), &matchingservice.RespondQueryTaskCompletedRequest{
			NamespaceId:      nsID,
			TaskQueue:        taskQueue,
			TaskId:           queryToken.GetTaskId(),
			CompletedRequest: completed,
		}, metrics.NoopMetricsHandler)
	}

	s.ErrorAs(respond(uuid.NewString()), new(*serviceerror.NotFound))

	s.NoError(respond(namespaceID))
	outcome := await.Rcv(s.T(), queryDone)
	s.NoError(outcome.err)
	protorequire.ProtoEqual(s.T(), completed.GetQueryResult(), outcome.resp.GetQueryResult())
}

func (s *matchingEngineSuite) TestRespondNexusTask_RejectsOtherNamespace() {
	for _, kind := range []enumspb.TaskQueueKind{
		enumspb.TASK_QUEUE_KIND_NORMAL,
		enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
	} {
		for _, method := range []string{"completed", "failed"} {
			s.Run(kind.String()+"/"+method, func() {
				s.matchingEngine.nexusResults = collection.NewSyncMap[taskResultKey, chan *nexusResult]()
				s.matchingEngine.outstandingPollers = collection.NewSyncMap[string, context.CancelFunc]()
				s.matchingEngine.shutdownWorkers = cache.New(100, &cache.Options{TTL: 30 * time.Second})
				taskQueue := &taskqueuepb.TaskQueue{Name: "nexus-tq-" + uuid.NewString(), Kind: kind}

				type dispatchOutcome struct {
					resp *matchingservice.DispatchNexusTaskResponse
					err  error
				}
				dispatchDone := make(chan dispatchOutcome, 1)
				go func() {
					resp, err := s.matchingEngine.DispatchNexusTask(context.Background(), &matchingservice.DispatchNexusTaskRequest{
						NamespaceId: namespaceID,
						TaskQueue:   taskQueue,
						Request:     &nexuspb.Request{},
					})
					dispatchDone <- dispatchOutcome{resp: resp, err: err}
				}()

				var pollResp *matchingservice.PollNexusTaskQueueResponse
				await.Require(context.Background(), s.T(), func(t *await.T) {
					var err error
					pollResp, err = s.matchingEngine.PollNexusTaskQueue(t.Context(), &matchingservice.PollNexusTaskQueueRequest{
						NamespaceId: namespaceID,
						Request: &workflowservice.PollNexusTaskQueueRequest{
							TaskQueue: taskQueue,
							Identity:  "identity",
						},
					}, metrics.NoopMetricsHandler)
					require.NoError(t, err)
					require.NotNil(t, pollResp.GetResponse())
				}, awaitQuickly)

				nexusToken, err := s.matchingEngine.tokenSerializer.DeserializeNexusTaskToken(pollResp.GetResponse().GetTaskToken())
				s.NoError(err)

				var respond func(nsID string) error
				var expected *matchingservice.DispatchNexusTaskResponse
				if method == "completed" {
					completed := &workflowservice.RespondNexusTaskCompletedRequest{Response: &nexuspb.Response{}}
					respond = func(nsID string) error {
						_, err := s.matchingEngine.RespondNexusTaskCompleted(context.Background(), &matchingservice.RespondNexusTaskCompletedRequest{
							NamespaceId: nsID,
							TaskQueue:   taskQueue,
							TaskId:      nexusToken.GetTaskId(),
							Request:     completed,
						}, metrics.NoopMetricsHandler)
						return err
					}
					expected = &matchingservice.DispatchNexusTaskResponse{
						Outcome: &matchingservice.DispatchNexusTaskResponse_Response{Response: completed.GetResponse()},
					}
				} else {
					failed := &workflowservice.RespondNexusTaskFailedRequest{Failure: &failurepb.Failure{Message: "failed"}}
					respond = func(nsID string) error {
						_, err := s.matchingEngine.RespondNexusTaskFailed(context.Background(), &matchingservice.RespondNexusTaskFailedRequest{
							NamespaceId: nsID,
							TaskQueue:   taskQueue,
							TaskId:      nexusToken.GetTaskId(),
							Request:     failed,
						}, metrics.NoopMetricsHandler)
						return err
					}
					expected = &matchingservice.DispatchNexusTaskResponse{
						Outcome: &matchingservice.DispatchNexusTaskResponse_Failure{Failure: failed.GetFailure()},
					}
				}

				s.ErrorAs(respond(uuid.NewString()), new(*serviceerror.NotFound))

				s.NoError(respond(namespaceID))
				outcome := await.Rcv(s.T(), dispatchDone)
				s.NoError(outcome.err)
				protorequire.ProtoEqual(s.T(), expected, outcome.resp)
			})
		}
	}
}

func (s *matchingEngineSuite) TestAddThenConsumeActivities() {
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(10 * time.Millisecond)

	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	const taskCount = 1000
	// TODO: Understand why publish is low when rangeSize is 3
	const rangeSize = 30

	namespaceID := uuid.NewString()
	tl := "makeToast"
	tlID := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.matchingEngine.config.RangeSize = rangeSize // override to low number for the test

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	for i := range int64(taskCount) {
		scheduledEventID := i * 3
		addRequest := matchingservice.AddActivityTaskRequest{
			NamespaceId:            namespaceID,
			Execution:              workflowExecution,
			ScheduledEventId:       scheduledEventID,
			TaskQueue:              taskQueue,
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
		}

		_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
		s.NoError(err)
	}
	s.Equal(taskCount, s.taskManager.getTaskCount(tlID))

	activityTypeName := "activity1"
	activityID := "activityId1"
	activityType := &commonpb.ActivityType{Name: activityTypeName}
	activityInput := payloads.EncodeString("Activity1 Input")

	identity := "nobody"

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordActivityTaskStartedRequest, arg2 ...any) (*historyservice.RecordActivityTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordActivityTaskStartedRequest")
			resp := &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1,
				ScheduledEvent: newActivityTaskScheduledEvent(taskRequest.ScheduledEventId, 0,
					&commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activityID,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue.Name,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						ActivityType:           activityType,
						Input:                  activityInput,
						ScheduleToCloseTimeout: durationpb.New(100 * time.Second),
						ScheduleToStartTimeout: durationpb.New(50 * time.Second),
						StartToCloseTimeout:    durationpb.New(50 * time.Second),
						HeartbeatTimeout:       durationpb.New(10 * time.Second),
					}),
			}
			resp.StartedTime = timestamp.TimeNowPtrUtc()
			return resp, nil
		}).AnyTimes()

	// Backlog dispatch order is not guaranteed (for example, the task validator can briefly
	// hold tasks from the head of the backlog), so check that every task is delivered exactly
	// once instead of checking the order.
	delivered := make(map[int64]bool, taskCount)
	for i := int64(0); i < taskCount; {
		result, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
			NamespaceId: namespaceID,
			PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				TaskQueue: taskQueue,
				Identity:  identity,
			},
		}, metrics.NoopMetricsHandler)

		s.NoError(err)
		s.NotNil(result)
		if len(result.TaskToken) == 0 {
			s.logger.Debug("empty poll returned")
			continue
		}
		s.Equal(activityID, result.ActivityId)
		s.Equal(activityType, result.ActivityType)
		s.Equal(activityInput, result.Input)
		s.Equal(workflowExecution, result.WorkflowExecution)
		s.True(validateTimeRange(result.ScheduledTime.AsTime(), time.Minute))
		s.Equal(time.Second*100, result.ScheduleToCloseTimeout.AsDuration())
		s.True(validateTimeRange(result.StartedTime.AsTime(), time.Minute))
		s.Equal(time.Second*50, result.StartToCloseTimeout.AsDuration())
		s.Equal(time.Second*10, result.HeartbeatTimeout.AsDuration())

		resultToken, err := s.matchingEngine.tokenSerializer.Deserialize(result.TaskToken)
		s.NoError(err)
		scheduledEventID := resultToken.GetScheduledEventId()
		s.Zero(scheduledEventID%3, "unexpected scheduled event ID %d", scheduledEventID)
		s.Less(scheduledEventID, int64(taskCount*3))
		s.False(delivered[scheduledEventID], "task with scheduled event ID %d delivered twice", scheduledEventID)
		delivered[scheduledEventID] = true

		taskToken := &tokenspb.Task{
			Attempt:          1,
			NamespaceId:      namespaceID,
			WorkflowId:       workflowID,
			RunId:            runID,
			ScheduledEventId: scheduledEventID,
			ActivityId:       activityID,
			ActivityType:     activityTypeName,
		}
		protorequire.ProtoEqual(s.T(), taskToken, resultToken)
		i++
	}
	s.Len(delivered, taskCount)
	s.expectEmptyBacklog(tlID)
	expectedRange := int64((taskCount + 1) / rangeSize)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(tlID).rangeID)
}

// TODO: this unit test does not seem to belong to matchingEngine, move it to the right place
func (s *matchingEngineSuite) TestSyncMatchActivities() {
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")

	// Set a short long poll expiration so that we don't have to wait too long for 0 throttling cases
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(2 * time.Second)
	s.matchingEngine.config.RangeSize = 30 // override to low number for the test

	s.matchingEngine.config.AdminNamespaceToPartitionDispatchRate = dynamicconfig.GetFloatPropertyFnFilteredByNamespace(25000)
	s.matchingEngine.config.AdminNamespaceTaskqueueToPartitionDispatchRate = dynamicconfig.GetFloatPropertyFnFilteredByTaskQueue(25000)

	namespaceID := uuid.NewString()
	tl := "makeToast"
	dbq := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	mgr := s.newPartitionManager(dbq.partition, s.matchingEngine.config)

	s.matchingEngine.updateTaskQueue(dbq.partition, mgr)
	mgr.Start()

	// Directly override admin rate limits to simulate dynamic config at rateLimitManager.
	// Must happen after Start, which registers the dynamic config subscriptions and
	// initializes the admin rates from config.
	mgr.GetRateLimitManager().SetAdminRateForTesting(25000.0)

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	activityTypeName := "activity1"
	activityID := "activityId1"
	activityType := &commonpb.ActivityType{Name: activityTypeName}
	activityInput := payloads.EncodeString("Activity1 Input")

	identity := "nobody"

	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordActivityTaskStartedRequest, arg2 ...any) (*historyservice.RecordActivityTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordActivityTaskStartedRequest")
			return &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1,
				ScheduledEvent: newActivityTaskScheduledEvent(taskRequest.ScheduledEventId, 0,
					&commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activityID,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue.Name,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						ActivityType:           activityType,
						Input:                  activityInput,
						ScheduleToStartTimeout: durationpb.New(1 * time.Second),
						ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
						StartToCloseTimeout:    durationpb.New(1 * time.Second),
						HeartbeatTimeout:       durationpb.New(1 * time.Second),
					}),
			}, nil
		}).AnyTimes()

	const taskCount = 10
	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}
	pollFunc := func(maxDispatch float64) (*matchingservice.PollActivityTaskQueueResponse, error) {
		return s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
			NamespaceId: namespaceID,
			PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				TaskQueue:         taskQueue,
				Identity:          identity,
				TaskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: &wrapperspb.DoubleValue{Value: maxDispatch}},
			},
		}, metrics.NoopMetricsHandler)
	}
	for i := range int64(taskCount) {
		scheduledEventID := i * 3

		var wg sync.WaitGroup
		var result *matchingservice.PollActivityTaskQueueResponse
		var pollErr error
		maxDispatch := defaultTaskDispatchRPS
		if i == taskCount/2 {
			maxDispatch = 0
		}
		wg.Go(func() {
			result, pollErr = pollFunc(maxDispatch)
		})
		time.Sleep(20 * time.Millisecond) // Necessary for sync match to happen

		addRequest := matchingservice.AddActivityTaskRequest{
			NamespaceId:            namespaceID,
			Execution:              workflowExecution,
			ScheduledEventId:       scheduledEventID,
			TaskQueue:              taskQueue,
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
		}
		_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
		wg.Wait()
		s.NoError(err)
		s.NoError(pollErr)
		s.NotNil(result)

		if len(result.TaskToken) == 0 {
			// when ratelimit is set to zero, poller is expected to return empty result
			// reset ratelimit, poll again and make sure task is returned this time
			s.logger.Debug("empty poll returned")
			s.Equal(float64(0), maxDispatch)
			maxDispatch = defaultTaskDispatchRPS
			wg.Go(func() {
				result, pollErr = pollFunc(maxDispatch)
			})
			wg.Wait()
			s.NoError(err)
			s.NoError(pollErr)
			s.NotNil(result)
			s.NotEmpty(result.TaskToken)
		}

		s.Equal(activityID, result.ActivityId)
		s.Equal(activityType, result.ActivityType)
		s.Equal(activityInput, result.Input)
		s.Equal(workflowExecution, result.WorkflowExecution)

		taskToken := &tokenspb.Task{
			Attempt:          1,
			NamespaceId:      namespaceID,
			WorkflowId:       workflowID,
			RunId:            runID,
			ScheduledEventId: scheduledEventID,
			ActivityId:       activityID,
			ActivityType:     activityTypeName,
		}
		serializedToken, _ := s.matchingEngine.tokenSerializer.Serialize(taskToken)
		s.Equal(serializedToken, result.TaskToken)
	}

	s.EventuallyWithT(func(collect *assert.CollectT) {
		assert.EqualValues(collect, 1, s.taskManager.getCreateTaskCount(dbq)) // Check times zero rps is set = Tasks stored in persistence
		assert.EqualValues(collect, 0, s.taskManager.getTaskCount(dbq))
	}, 2*time.Second, 100*time.Millisecond)

	expectedRange := int64((taskCount + 1) / 30)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(dbq).rangeID)

	// check the poller information
	tlType := enumspb.TASK_QUEUE_TYPE_ACTIVITY
	descResp, err := s.matchingEngine.DescribeTaskQueue(context.Background(), &matchingservice.DescribeTaskQueueRequest{
		NamespaceId: namespaceID,
		DescRequest: &workflowservice.DescribeTaskQueueRequest{
			TaskQueue:              taskQueue,
			TaskQueueType:          tlType,
			IncludeTaskQueueStatus: true,
		},
	})
	s.NoError(err)
	s.Len(descResp.DescResponse.Pollers, 1)
	s.Equal(identity, descResp.DescResponse.Pollers[0].GetIdentity())
	s.NotEmpty(descResp.DescResponse.Pollers[0].GetLastAccessTime())
	s.Equal(defaultTaskDispatchRPS, descResp.DescResponse.Pollers[0].GetRatePerSecond())
	s.NotNil(descResp.DescResponse.GetTaskQueueStatus())
	numPartitions := float64(s.matchingEngine.config.NumTaskqueueWritePartitions("", "", tlType))
	//nolint:staticcheck // checking deprecated field
	s.GreaterOrEqual(descResp.DescResponse.GetTaskQueueStatus().GetRatePerSecond()*numPartitions,
		(defaultTaskDispatchRPS - 1))
}

func (s *matchingEngineSuite) TestRateLimiterAcrossVersionedQueues() {
	/*
		1. Start a versioned poller with maxTasksPerSecond = defaultTaskDispatchRPS
		2. Start another versioned poller, polling a different version, maxTasksPerSecond = 0
		3. Add tasks to both these versioned queues and notice no dispatch of tasks.
		4. Restart the pollers with maxTasksPerSecond = defaultTaskDispatchRPS
		5. Verify that both the pollers have received tasks.
	*/

	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")

	scope := tally.NewTestScope("test", nil)
	s.matchingEngine.metricsHandler = metrics.NewTallyMetricsHandler(metrics.ClientConfig{}, scope).WithTags(metrics.ServiceNameTag(primitives.MatchingService))

	// Set a short long poll expiration so that the pollers don't wait too long for tasks
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(5 * time.Second)
	// Disable deployment versions since a nil DeploymentClient is used in unit tests
	s.matchingEngine.config.EnableDeploymentVersions = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	tl := "makeToast"
	dbq := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)

	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}
	deploymentName := "test-deployment"

	mgr := s.newPartitionManager(dbq.partition, s.matchingEngine.config)
	tqPTM, ok := mgr.(*taskQueuePartitionManagerImpl)
	s.True(ok)

	s.matchingEngine.updateTaskQueue(dbq.partition, mgr)
	mgr.Start()

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	activityTypeName := "activity1"
	activityID := "activityId1"
	activityType := &commonpb.ActivityType{Name: activityTypeName}
	activityInput := payloads.EncodeString("Activity1 Input")

	identity := "nobody"

	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordActivityTaskStartedRequest, arg2 ...any) (*historyservice.RecordActivityTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordActivityTaskStartedRequest")
			return &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1,
				ScheduledEvent: newActivityTaskScheduledEvent(taskRequest.ScheduledEventId, 0,
					&commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activityID,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue.Name,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						ActivityType:           activityType,
						Input:                  activityInput,
						ScheduleToStartTimeout: durationpb.New(1 * time.Second),
						ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
						StartToCloseTimeout:    durationpb.New(1 * time.Second),
						HeartbeatTimeout:       durationpb.New(1 * time.Second),
					}),
			}, nil
		}).Times(2)

	pollFunc := func(maxDispatch float64, buildID string) (*matchingservice.PollActivityTaskQueueResponse, error) {
		return s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
			NamespaceId: namespaceID,
			PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				TaskQueue:         taskQueue,
				Identity:          identity,
				TaskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: &wrapperspb.DoubleValue{Value: maxDispatch}},
				DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName:       deploymentName,
					BuildId:              buildID,
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
				},
			},
		}, metrics.NoopMetricsHandler)
	}

	const taskCount = 2
	resultChan := make(chan *matchingservice.PollActivityTaskQueueResponse)

	for i := range int64(taskCount) {
		maxDispatch := defaultTaskDispatchRPS
		if i == 1 {
			maxDispatch = 0 // second poller overrides the dispatch rate to 0
		}
		go func() {
			result, _ := pollFunc(float64(maxDispatch), strconv.FormatInt(int64(i), 10))
			resultChan <- result
		}()

		//nolint:forbidigo
		time.Sleep(10 * time.Millisecond) // Delay to allow the second poller coming in a little later.
	}

	// Update user data of the task queue so that the activity tasks generated are not treated as independent activities.
	// Independent activity tasks are those if the task queue the task is scheduled on is not part of the workflow's pinned
	// deployment.
	updateOptions := UserDataUpdateOptions{Source: "SyncDeploymentUserData"}
	_, err := tqPTM.GetUserDataManager().UpdateUserData(context.Background(), updateOptions, func(data *persistencespb.TaskQueueUserData) (*persistencespb.TaskQueueUserData, bool, error) {

		newData := &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {
					DeploymentData: &persistencespb.DeploymentData{
						Versions: []*deploymentspb.DeploymentVersionData{
							{
								Version: &deploymentspb.WorkerDeploymentVersion{
									DeploymentName: deploymentName,
									BuildId:        strconv.FormatInt(int64(0), 10),
								},
								RoutingUpdateTime: timestamppb.Now(),
								CurrentSinceTime:  timestamppb.Now(),
							},
							{
								Version: &deploymentspb.WorkerDeploymentVersion{
									DeploymentName: deploymentName,
									BuildId:        strconv.FormatInt(int64(1), 10),
								},
								RoutingUpdateTime: timestamppb.Now(),
								RampingSinceTime:  timestamppb.Now(),
							},
						},
					},
				},
			},
		}
		return newData, true, nil
	})
	s.NoError(err)

	for i := range int64(taskCount) {
		scheduledEventID := i * 3
		addRequest := matchingservice.AddActivityTaskRequest{
			NamespaceId:            namespaceID,
			Execution:              workflowExecution,
			ScheduledEventId:       scheduledEventID,
			TaskQueue:              taskQueue,
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			VersionDirective: &taskqueuespb.TaskVersionDirective{
				Behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
				DeploymentVersion: &deploymentspb.WorkerDeploymentVersion{
					DeploymentName: deploymentName,
					BuildId:        strconv.FormatInt(int64(i), 10),
				},
			},
		}

		_, _, err = s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
		s.NoError(err)
	}

	// Verifying that both the pollers don't receive any tasks since the overall dispatch rate has been set to 0
	for range int64(taskCount) {
		receivedResult := <-resultChan
		s.Nil(receivedResult.TaskToken)
	}

	// Restart the pollers with maxTasksPerSecond = defaultTaskDispatchRPS so that they can receive tasks
	maxDispatch := float64(defaultTaskDispatchRPS)
	for i := range int64(taskCount) {
		go func() {
			result, _ := pollFunc(maxDispatch, strconv.FormatInt(int64(i), 10))
			resultChan <- result
		}()
	}

	// Verifying that both the pollers receive the tasks which were added previously
	for range int64(taskCount) {
		receivedResult := <-resultChan

		s.NotNil(receivedResult)
		s.NotNil(receivedResult.TaskToken)
	}
}

func (s *matchingEngineSuite) TestConcurrentPublishConsumeActivities() {
	const workerCount = 20
	const taskCount = 100

	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	const rangeSize = 3
	var scheduledEventID int64 = 123
	namespaceID := uuid.NewString()
	tl := "makeToast"
	dbq := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.matchingEngine.config.RangeSize = rangeSize // override to low number for the test

	mgr := s.newPartitionManager(dbq.partition, s.matchingEngine.config)
	s.matchingEngine.updateTaskQueue(dbq.partition, mgr)
	mgr.Start()

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	var wg sync.WaitGroup

	for range workerCount {
		wg.Go(func() {
			for i := int64(0); i < taskCount; i++ {
				addRequest := matchingservice.AddActivityTaskRequest{
					NamespaceId:            namespaceID,
					Execution:              workflowExecution,
					ScheduledEventId:       scheduledEventID,
					TaskQueue:              taskQueue,
					ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
				}

				_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
				if err != nil {
					s.logger.Info("Failure in AddActivityTask", tag.Error(err))
					i--
				}
			}
		})
	}

	activityTypeName := "activity1"
	activityID := "activityId1"
	activityType := &commonpb.ActivityType{Name: activityTypeName}
	activityInput := payloads.EncodeString("Activity1 Input")
	activityHeader := &commonpb.Header{
		Fields: map[string]*commonpb.Payload{"tracing": payload.EncodeString("tracing data")},
	}

	identity := "nobody"

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordActivityTaskStartedRequest, arg2 ...any) (*historyservice.RecordActivityTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordActivityTaskStartedRequest")
			return &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1,
				ScheduledEvent: newActivityTaskScheduledEvent(taskRequest.ScheduledEventId, 0,
					&commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activityID,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue.Name,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						ActivityType:           activityType,
						Input:                  activityInput,
						Header:                 activityHeader,
						ScheduleToStartTimeout: durationpb.New(1 * time.Second),
						ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
						StartToCloseTimeout:    durationpb.New(1 * time.Second),
						HeartbeatTimeout:       durationpb.New(1 * time.Second),
					}),
			}, nil
		}).AnyTimes()

	for range workerCount {
		wg.Go(func() {
			for i := int64(0); i < taskCount; {
				result, err := s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
					NamespaceId: namespaceID,
					PollRequest: &workflowservice.PollActivityTaskQueueRequest{
						TaskQueue:         taskQueue,
						Identity:          identity,
						TaskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: &wrapperspb.DoubleValue{Value: defaultTaskDispatchRPS}},
					},
				}, metrics.NoopMetricsHandler)
				s.NoError(err)
				s.NotNil(result)
				if len(result.TaskToken) == 0 {
					s.logger.Debug("empty poll returned")
					continue
				}
				s.EqualValues(activityID, result.ActivityId)
				s.EqualValues(activityType, result.ActivityType)
				s.EqualValues(activityInput, result.Input)
				s.EqualValues(activityHeader, result.Header)
				s.EqualValues(workflowExecution, result.WorkflowExecution)
				taskToken := &tokenspb.Task{
					Attempt:          1,
					NamespaceId:      namespaceID,
					WorkflowId:       workflowID,
					RunId:            runID,
					ScheduledEventId: scheduledEventID,
					ActivityId:       activityID,
					ActivityType:     activityTypeName,
				}
				resultToken, err := s.matchingEngine.tokenSerializer.Deserialize(result.TaskToken)
				s.NoError(err)
				protoassert.ProtoEqual(s.T(), taskToken, resultToken)
				i++
			}
		})
	}
	wg.Wait()
	totalTasks := int(taskCount) * workerCount
	persisted := s.taskManager.getCreateTaskCount(dbq)
	s.Less(persisted, totalTasks)
	expectedRange := int64((persisted + 1) / rangeSize)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(dbq).rangeID)
	s.expectEmptyBacklog(dbq)
}

func (s *matchingEngineSuite) TestConcurrentPublishConsumeWorkflowTasks() {
	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	const workerCount = 20
	const taskCount = 100
	const rangeSize = 5
	var scheduledEventID int64 = 123
	var startedEventID int64 = 1412

	namespaceID := uuid.NewString()
	tl := "makeToast"
	tlID := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	s.matchingEngine.config.RangeSize = rangeSize // override to low number for the test

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	var wg sync.WaitGroup
	wg.Add(2 * workerCount)
	for range workerCount {
		go func() {
			for range int64(taskCount) {
				addRequest := matchingservice.AddWorkflowTaskRequest{
					NamespaceId:            namespaceID,
					Execution:              workflowExecution,
					ScheduledEventId:       scheduledEventID,
					TaskQueue:              taskQueue,
					ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
				}

				_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
				if err != nil {
					panic(err)
				}
			}
			wg.Done()
		}()
	}
	workflowTypeName := "workflowType1"
	workflowType := &commonpb.WorkflowType{Name: workflowTypeName}

	identity := "nobody"

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordWorkflowTaskStartedRequest, arg2 ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			s.logger.Debug("Mock Received RecordWorkflowTaskStartedRequest")
			return &historyservice.RecordWorkflowTaskStartedResponse{
				PreviousStartedEventId: startedEventID,
				StartedEventId:         startedEventID,
				ScheduledEventId:       scheduledEventID,
				WorkflowType:           workflowType,
				Attempt:                1,
				History:                &historypb.History{Events: []*historypb.HistoryEvent{}},
				NextPageToken:          nil,
			}, nil
		}).AnyTimes()

	for range workerCount {
		go func() {
			for i := int64(0); i < taskCount; {
				result, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
					NamespaceId: namespaceID,
					PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
						TaskQueue: taskQueue,
						Identity:  identity,
					},
				}, metrics.NoopMetricsHandler)
				if err != nil {
					panic(err)
				}
				s.NotNil(result)
				if len(result.TaskToken) == 0 {
					s.logger.Debug("empty poll returned")
					continue
				}
				s.EqualValues(workflowExecution, result.WorkflowExecution)
				s.EqualValues(workflowType, result.WorkflowType)
				s.EqualValues(startedEventID, result.StartedEventId)
				s.EqualValues(workflowExecution, result.WorkflowExecution)
				taskToken := &tokenspb.Task{
					Attempt:          1,
					NamespaceId:      namespaceID,
					WorkflowId:       workflowID,
					RunId:            runID,
					ScheduledEventId: scheduledEventID,
					StartedEventId:   startedEventID,
				}
				resultToken, err := s.matchingEngine.tokenSerializer.Deserialize(result.TaskToken)
				if err != nil {
					panic(err)
				}
				protoassert.ProtoEqual(s.T(), taskToken, resultToken)
				i++
			}
			wg.Done()
		}()
	}
	wg.Wait()
	s.expectEmptyBacklog(tlID)
	totalTasks := taskCount * workerCount
	persisted := s.taskManager.getCreateTaskCount(tlID)
	s.Less(persisted, totalTasks)
	expectedRange := int64((persisted + 1) / rangeSize)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(tlID).rangeID)
}

func (s *matchingEngineSuite) TestCreatePollActivityTaskQueueResponse_ActivityAttemptStamp() {
	testCases := []struct {
		name                  string
		componentRef          []byte
		wantActivityTaskStamp int32
	}{
		{
			name: "WorkflowActivity",
		},
		{
			name:                  "StandaloneActivity",
			componentRef:          []byte("standalone-activity-component-ref"),
			wantActivityTaskStamp: 17,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			namespaceID := uuid.NewString()
			workflowID := "workflow1"
			runID := uuid.NewString()
			activityID := "activity1"
			activityType := "activityType"
			scheduledEventID := int64(10)
			attempt := int32(1)
			taskStamp := int32(17)

			task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
				NamespaceId:      namespaceID,
				WorkflowId:       workflowID,
				RunId:            runID,
				ScheduledEventId: scheduledEventID,
				Stamp:            taskStamp,
				ComponentRef:     tc.componentRef,
				CreateTime:       timestamppb.Now(),
			}, nil, 0, nil)

			resp := s.matchingEngine.createPollActivityTaskQueueResponse(task, &historyservice.RecordActivityTaskStartedResponse{
				Attempt: attempt,
				ScheduledEvent: &historypb.HistoryEvent{
					EventId: scheduledEventID,
					Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
						ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
							ActivityId:   activityID,
							ActivityType: &commonpb.ActivityType{Name: activityType},
						},
					},
				},
			}, metrics.NoopMetricsHandler)

			token, err := s.matchingEngine.tokenSerializer.Deserialize(resp.GetTaskToken())
			s.NoError(err)
			s.Equal(namespaceID, token.GetNamespaceId())
			s.Equal(workflowID, token.GetWorkflowId())
			s.Equal(runID, token.GetRunId())
			s.Equal(scheduledEventID, token.GetScheduledEventId())
			s.Equal(activityID, token.GetActivityId())
			s.Equal(activityType, token.GetActivityType())
			s.Equal(attempt, token.GetAttempt())
			s.Equal(tc.componentRef, token.GetComponentRef())
			s.Equal(tc.wantActivityTaskStamp, token.GetActivityAttemptStamp())
		})
	}
}

func (s *matchingEngineSuite) TestPollWithExpiredContext() {
	identity := "nobody"
	namespaceID := namespace.ID(uuid.NewString())
	tl := "makeToast"

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	// Try with cancelled context
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	cancel()
	_, err := s.matchingEngine.PollActivityTaskQueue(ctx, &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  identity,
		},
	}, metrics.NoopMetricsHandler)

	s.Equal(ctx.Err(), err)

	// Try with expired context
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := s.matchingEngine.PollActivityTaskQueue(ctx, &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  identity,
		},
	}, metrics.NoopMetricsHandler)
	s.NoError(err)
	s.Equal(emptyPollActivityTaskQueueResponse, resp)
}

func (s *matchingEngineSuite) TestForceUnloadTaskQueue() {
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task", tag.Error(errTaskQueueClosed))

	ctx := context.Background()
	namespaceID := uuid.NewString()
	identity := "nobody"

	// We unload a sticky queue so that we can verify the unload took effect by
	// attempting to add a task to it
	stickyQueue := &taskqueuepb.TaskQueue{Name: "sticky-queue", Kind: enumspb.TASK_QUEUE_KIND_STICKY}

	addTaskRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:      namespaceID,
		Execution:        &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId: int64(0),
		TaskQueue:        stickyQueue,
	}

	// Poll to create the queue
	pollResp, err := s.matchingEngine.PollWorkflowTaskQueue(ctx, &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: stickyQueue,
			Identity:  identity,
		}},
		metrics.NoopMetricsHandler)
	s.NoError(err)
	s.NotNil(pollResp)

	// Sanity check: adding a task should succeed with the queue loaded
	_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &addTaskRequest)
	s.NoError(err)

	// Force unload the sticky queue
	unloadResp, err := s.matchingEngine.ForceUnloadTaskQueuePartition(ctx, &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: namespaceID,
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyQueue.Name,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	})
	s.NoError(err)
	s.NotNil(unloadResp)
	s.True(unloadResp.WasLoaded)

	// Adding a task should now fast fail
	_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &addTaskRequest)
	s.ErrorAs(err, new(*serviceerrors.StickyWorkerUnavailable))
}

func (s *matchingEngineSuite) TestMultipleEnginesActivitiesRangeStealing() {
	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	const engineCount = 2
	const taskCount = 400
	const iterations = 2
	const rangeSize = 10
	var scheduledEventID int64 = 123

	namespaceID := uuid.NewString()
	tl := "makeToast"
	tlID := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.matchingEngine.config.RangeSize = rangeSize // override to low number for the test

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	engines := make([]*matchingEngineImpl, engineCount)
	for p := range engineCount {
		e := s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
		e.config.RangeSize = rangeSize
		engines[p] = e
		e.Start()
	}

	for range iterations {
		for p := range engineCount {
			engine := engines[p]
			for i := int64(0); i < taskCount; i++ {
				addRequest := matchingservice.AddActivityTaskRequest{
					NamespaceId:            namespaceID,
					Execution:              workflowExecution,
					ScheduledEventId:       scheduledEventID,
					TaskQueue:              taskQueue,
					ScheduleToStartTimeout: timestamp.DurationFromSeconds(600),
				}
				// scheduledEventID is the key for the workflow task, so needs a different
				// scheduledEventID for each task for deduplication logic below
				scheduledEventID++

				_, _, err := engine.AddActivityTask(context.Background(), &addRequest)
				if err != nil {
					if _, ok := err.(*persistence.ConditionFailedError); ok {
						i-- // retry adding
					} else {
						panic(fmt.Sprintf("errType=%T, err=%v", err, err))
					}
				}
			}
		}
	}

	s.Equal(iterations*engineCount*taskCount, s.taskManager.getCreateTaskCount(tlID))

	activityTypeName := "activity1"
	activityID := "activityId1"
	activityType := &commonpb.ActivityType{Name: activityTypeName}
	activityInput := payloads.EncodeString("Activity1 Input")

	identity := "nobody"

	startedTasks := make(map[int64]struct{})

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordActivityTaskStartedRequest, arg2 ...any) (*historyservice.RecordActivityTaskStartedResponse, error) {
			if _, ok := startedTasks[taskRequest.GetScheduledEventId()]; ok {
				s.logger.Debug("From error function Mock Received DUPLICATED RecordActivityTaskStartedRequest", tag.Int64("scheduled-event-id", taskRequest.GetScheduledEventId()))
				return nil, serviceerror.NewNotFound("already started")
			}

			s.logger.Debug("Mock Received RecordActivityTaskStartedRequest", tag.Int64("scheduled-event-id", taskRequest.GetScheduledEventId()))
			startedTasks[taskRequest.GetScheduledEventId()] = struct{}{}
			return &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1,
				ScheduledEvent: newActivityTaskScheduledEvent(taskRequest.ScheduledEventId, 0,
					&commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: activityID,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueue.Name,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						ActivityType:           activityType,
						Input:                  activityInput,
						ScheduleToStartTimeout: durationpb.New(600 * time.Second),
						ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
						StartToCloseTimeout:    durationpb.New(1 * time.Second),
						HeartbeatTimeout:       durationpb.New(1 * time.Second),
					}),
			}, nil
		}).AnyTimes()
	// If tasks are lost, we'd poll forever. Give up after a deadline and check below.
	pollDeadline := time.Now().Add(30 * time.Second)
	for range iterations {
		for p := range engineCount {
			engine := engines[p]
			for i := int64(0); i < taskCount && time.Now().Before(pollDeadline); /* incremented explicitly to skip empty polls */ {
				result, err := engine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
					NamespaceId: namespaceID,
					PollRequest: &workflowservice.PollActivityTaskQueueRequest{
						TaskQueue: taskQueue,
						Identity:  identity,
					},
				}, metrics.NoopMetricsHandler)
				if err != nil {
					panic(err)
				}
				s.NotNil(result)
				if len(result.TaskToken) == 0 {
					s.logger.Debug("empty poll returned")
					continue
				}
				s.Equal(activityID, result.ActivityId)
				s.Equal(activityType, result.ActivityType)
				s.Equal(activityInput, result.Input)
				s.Equal(workflowExecution, result.WorkflowExecution)
				taskToken := &tokenspb.Task{
					Attempt:      1,
					NamespaceId:  namespaceID,
					WorkflowId:   workflowID,
					RunId:        runID,
					ActivityId:   activityID,
					ActivityType: activityTypeName,
				}
				resultToken, err := engine.tokenSerializer.Deserialize(result.TaskToken)
				if err != nil {
					panic(err)
				}

				// we don't know the expected scheduledEventID for the task polled, so just set it to the result
				taskToken.ScheduledEventId = resultToken.ScheduledEventId
				protoassert.ProtoEqual(s.T(), taskToken, resultToken)
				i++
			}
		}
	}

	for _, e := range engines {
		e.Stop()
	}

	totalTasks := taskCount * engineCount * iterations
	s.Len(startedTasks, totalTasks, "some tasks were never dispatched")
	persisted := s.taskManager.getCreateTaskCount(tlID)
	// No sync matching as all messages are published first
	s.Equal(totalTasks, persisted)
	expectedRange := int64((persisted + 1) / rangeSize)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(tlID).rangeID)
}

func (s *matchingEngineSuite) TestMultipleEnginesWorkflowTasksRangeStealing() {
	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}

	const engineCount = 2
	const taskCount = 400
	const iterations = 2
	const rangeSize = 10
	var scheduledEventID int64 = 123

	namespaceID := uuid.NewString()
	tl := "makeToast"
	tlID := newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	s.matchingEngine.config.RangeSize = rangeSize // override to low number for the test

	taskQueue := &taskqueuepb.TaskQueue{
		Name: tl,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}

	engines := make([]*matchingEngineImpl, engineCount)
	for p := range engineCount {
		e := s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
		e.config.RangeSize = rangeSize
		engines[p] = e
		e.Start()
	}

	for range iterations {
		for p := range engineCount {
			engine := engines[p]
			for i := int64(0); i < taskCount; i++ {
				addRequest := matchingservice.AddWorkflowTaskRequest{
					NamespaceId:            namespaceID,
					Execution:              workflowExecution,
					ScheduledEventId:       scheduledEventID,
					TaskQueue:              taskQueue,
					ScheduleToStartTimeout: timestamp.DurationFromSeconds(600),
				}
				// scheduledEventID is the key for the workflow task, so needs a different
				// scheduledEventID for each task for deduplication logic below
				scheduledEventID++

				_, _, err := engine.AddWorkflowTask(context.Background(), &addRequest)
				if err != nil {
					if _, ok := err.(*persistence.ConditionFailedError); ok {
						i-- // retry adding
					} else {
						panic(fmt.Sprintf("errType=%T, err=%v", err, err))
					}
				}
			}
		}
	}
	workflowTypeName := "workflowType1"
	workflowType := &commonpb.WorkflowType{Name: workflowTypeName}

	identity := "nobody"
	var startedEventID int64 = 1412

	startedTasks := make(map[int64]struct{})

	// History service is using mock
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordWorkflowTaskStartedRequest, arg2 ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			if _, ok := startedTasks[taskRequest.GetScheduledEventId()]; ok {
				s.logger.Debug("From error function Mock Received DUPLICATED RecordWorkflowTaskStartedRequest", tag.Int64("scheduled-event-id", taskRequest.GetScheduledEventId()))
				return nil, serviceerrors.NewTaskAlreadyStarted("Workflow")
			}

			s.logger.Debug("Mock Received RecordWorkflowTaskStartedRequest", tag.Int64("scheduled-event-id", taskRequest.GetScheduledEventId()))
			startedTasks[taskRequest.GetScheduledEventId()] = struct{}{}
			return &historyservice.RecordWorkflowTaskStartedResponse{
				PreviousStartedEventId: startedEventID,
				StartedEventId:         startedEventID,
				ScheduledEventId:       taskRequest.GetScheduledEventId(),
				WorkflowType:           workflowType,
				Attempt:                1,
				History:                &historypb.History{Events: []*historypb.HistoryEvent{}},
				NextPageToken:          nil,
			}, nil
		}).AnyTimes()

	// If tasks are lost, we'd poll forever. Give up after a deadline and check below.
	pollDeadline := time.Now().Add(30 * time.Second)
	for range iterations {
		for p := range engineCount {
			engine := engines[p]
			for i := int64(0); i < taskCount && time.Now().Before(pollDeadline); /* incremented explicitly to skip empty polls */ {
				result, err := engine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
					NamespaceId: namespaceID,
					PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
						TaskQueue: taskQueue,
						Identity:  identity,
					},
				}, metrics.NoopMetricsHandler)
				if err != nil {
					panic(err)
				}
				s.NotNil(result)
				if len(result.TaskToken) == 0 {
					s.logger.Debug("empty poll returned")
					continue
				}
				s.Equal(workflowExecution, result.WorkflowExecution)
				s.Equal(workflowType, result.WorkflowType)
				s.Equal(startedEventID, result.StartedEventId)
				s.Equal(workflowExecution, result.WorkflowExecution)
				taskToken := &tokenspb.Task{
					Attempt:        1,
					NamespaceId:    namespaceID,
					WorkflowId:     workflowID,
					RunId:          runID,
					StartedEventId: startedEventID,
				}
				resultToken, err := engine.tokenSerializer.Deserialize(result.TaskToken)
				if err != nil {
					panic(err)
				}

				// we don't know the expected scheduledEventID for the task polled, so just set it to the result
				taskToken.ScheduledEventId = resultToken.ScheduledEventId
				protoassert.ProtoEqual(s.T(), taskToken, resultToken)
				i++
			}
		}
	}

	for _, e := range engines {
		e.Stop()
	}

	totalTasks := taskCount * engineCount * iterations
	s.Len(startedTasks, totalTasks, "some tasks were never dispatched")
	persisted := s.taskManager.getCreateTaskCount(tlID)
	// No sync matching as all messages are published first
	s.Equal(totalTasks, persisted)
	expectedRange := int64((persisted + 1) / rangeSize)
	// Due to conflicts some ids are skipped and more real ranges are used.
	s.LessOrEqual(expectedRange, s.taskManager.getQueueDataByKey(tlID).rangeID)
}

func (s *matchingEngineSuite) TestTaskQueueManager_CyclingBehavior() {
	config := s.newConfig()
	dbq := newUnversionedRootQueueKey(uuid.NewString(), "makeToast", enumspb.TASK_QUEUE_TYPE_ACTIVITY)

	for range 4 {
		prevGetTasksCount := s.taskManager.getGetTasksCount(dbq)

		mgr := s.newPartitionManager(dbq.partition, config)
		mgr.Start()

		// tlMgr.taskWriter startup is async so give it time to complete
		time.Sleep(100 * time.Millisecond)
		mgr.Stop(unloadCauseUnspecified)

		s.LessOrEqual(s.taskManager.getGetTasksCount(dbq)-prevGetTasksCount, 1)
	}
}

func (s *matchingEngineSuite) TestGetVersioningData() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	// Ensure we can fetch without first needing to set anything
	res, err := s.matchingEngine.GetWorkerBuildIdCompatibility(context.Background(), &matchingservice.GetWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID.String(),
		Request: &workflowservice.GetWorkerBuildIdCompatibilityRequest{
			Namespace: namespaceID.String(),
			TaskQueue: tq,
			MaxSets:   0,
		},
	})
	s.NoError(err)
	s.NotNil(res)

	// Set a long list of versions
	for i := range 10 {
		id := fmt.Sprintf("%d", i)
		res, err := s.matchingEngine.UpdateWorkerBuildIdCompatibility(context.Background(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
			NamespaceId: namespaceID.String(),
			TaskQueue:   tq,
			Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{
				ApplyPublicRequest: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{
					Request: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{
						Namespace: namespaceID.String(),
						TaskQueue: tq,
						Operation: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{
							AddNewBuildIdInNewDefaultSet: id,
						},
					},
				},
			},
		})
		s.NoError(err)
		s.NotNil(res)
	}
	// Make a long compat-versions chain
	for i := range 80 {
		id := fmt.Sprintf("9.%d", i)
		prevCompat := fmt.Sprintf("9.%d", i-1)
		if i == 0 {
			prevCompat = "9"
		}
		res, err := s.matchingEngine.UpdateWorkerBuildIdCompatibility(context.Background(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
			NamespaceId: namespaceID.String(),
			TaskQueue:   tq,
			Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{
				ApplyPublicRequest: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{
					Request: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{
						Namespace: namespaceID.String(),
						TaskQueue: tq,
						Operation: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleBuildId{
							AddNewCompatibleBuildId: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleVersion{
								NewBuildId:                id,
								ExistingCompatibleBuildId: prevCompat,
								MakeSetDefault:            false,
							},
						},
					},
				},
			},
		})
		s.NoError(err)
		s.NotNil(res)
	}

	// Ensure they all exist
	res, err = s.matchingEngine.GetWorkerBuildIdCompatibility(context.Background(), &matchingservice.GetWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID.String(),
		Request: &workflowservice.GetWorkerBuildIdCompatibilityRequest{
			Namespace: namespaceID.String(),
			TaskQueue: tq,
			MaxSets:   0,
		},
	})
	s.NoError(err)
	majorSets := res.GetResponse().GetMajorVersionSets()
	curDefault := majorSets[len(majorSets)-1]
	s.NotNil(curDefault)
	s.Equal("9", curDefault.GetBuildIds()[0])
	lastNode := curDefault.GetBuildIds()[len(curDefault.GetBuildIds())-1]
	s.Equal("9.79", lastNode)
	s.Equal("0", majorSets[0].GetBuildIds()[0])

	// Ensure depth limiting works
	res, err = s.matchingEngine.GetWorkerBuildIdCompatibility(context.Background(), &matchingservice.GetWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID.String(),
		Request: &workflowservice.GetWorkerBuildIdCompatibilityRequest{
			Namespace: namespaceID.String(),
			TaskQueue: tq,
			MaxSets:   1,
		},
	})
	s.NoError(err)
	majorSets = res.GetResponse().GetMajorVersionSets()
	curDefault = majorSets[len(majorSets)-1]
	s.Equal("9", curDefault.GetBuildIds()[0])
	lastNode = curDefault.GetBuildIds()[len(curDefault.GetBuildIds())-1]
	s.Equal("9.79", lastNode)
	s.Len(majorSets, 1)

	res, err = s.matchingEngine.GetWorkerBuildIdCompatibility(context.Background(), &matchingservice.GetWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID.String(),
		Request: &workflowservice.GetWorkerBuildIdCompatibilityRequest{
			Namespace: namespaceID.String(),
			TaskQueue: tq,
			MaxSets:   5,
		},
	})
	s.NoError(err)
	majorSets = res.GetResponse().GetMajorVersionSets()
	s.Equal("5", majorSets[0].GetBuildIds()[0])
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_NoData() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID.String(),
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	s.Nil(res.UserData.GetData())
}

func (s *matchingEngineSuite) applyTaskQueueUserDataReplicationEvent(
	taskQueue string,
	data *persistencespb.TaskQueueUserData,
) *persistencespb.TaskQueueUserData {
	taskQueueFamily, err := tqid.NewTaskQueueFamily(s.ns.ID().String(), taskQueue)
	s.Require().NoError(err)
	pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(
		context.Background(),
		taskQueueFamily.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition(),
		true,
		loadCauseUserData,
	)
	s.Require().NoError(err)

	_, err = s.matchingEngine.ApplyTaskQueueUserDataReplicationEvent(context.Background(), &matchingservice.ApplyTaskQueueUserDataReplicationEventRequest{
		NamespaceId: s.ns.ID().String(),
		TaskQueue:   taskQueue,
		UserData:    data,
	})
	s.Require().NoError(err)

	userData, _, err := pm.GetUserDataManager().GetUserData()
	s.Require().NoError(err)
	s.Require().NotNil(userData.GetData())
	return userData.GetData()
}

func (s *matchingEngineSuite) seedTaskQueueUserData(taskQueue string, data *persistencespb.TaskQueueUserData) {
	s.Require().NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: s.ns.ID().String(),
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			taskQueue: {UserData: &persistencespb.VersionedTaskQueueUserData{Data: data}},
		},
	}))
}

func (s *matchingEngineSuite) TestApplyTaskQueueUserDataReplicationEventEmitsDeploymentMerge() {
	logger := &userDataReplicationEventLogger{records: make(chan otellog.Record, 1)}
	s.matchingEngine.eventLogger = logger
	s.matchingEngine.config.TaskQueueUserDataReplicationEvents = dynamicconfig.GetBoolPropertyFn(true)
	taskQueue := testvars.New(s.T()).TaskQueue().GetName()
	s.seedTaskQueueUserData(taskQueue, deploymentMergeTestSnapshot(10, &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"cached-only": {RevisionNumber: 1}},
	}))
	incoming := deploymentMergeTestSnapshot(20, &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"incoming-only": {RevisionNumber: 2}},
	})

	result := s.applyTaskQueueUserDataReplicationEvent(taskQueue, incoming)
	protorequire.ProtoEqual(s.T(), incoming, result)
	details := readUserDataReplicationEvent(s.T(), logger, wideevents.TaskQueueUserDataRootApply)
	s.Equal(map[string]any{
		"counts": map[string]any{"added_from_incoming": json.Number("1"), "cached_only_dropped": json.Number("1")},
		"entries": []any{
			map[string]any{
				"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "version", "deployment": "payments",
				"build_id": "cached-only", "cached_revision": json.Number("1"), "outcome": "cached_only_dropped",
			},
			map[string]any{
				"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "version", "deployment": "payments",
				"build_id": "incoming-only", "incoming_revision": json.Number("2"), "result_revision": json.Number("2"), "outcome": "added_from_incoming",
			},
		},
		"truncated": false,
	}, details["deployment_merge"])
}

func (s *matchingEngineSuite) TestApplyTaskQueueUserDataReplicationEventAcceptsClocklessData() {
	deploymentData := &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
				DeploymentData: &persistencespb.DeploymentData{
					DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
						"deployment": {
							RoutingConfig: &deploymentpb.RoutingConfig{RevisionNumber: 1},
						},
					},
				},
			},
		},
	}
	fairnessData := &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {FairnessState: enumsspb.FAIRNESS_STATE_V2},
		},
	}
	tests := []struct {
		name     string
		current  *persistencespb.TaskQueueUserData
		incoming *persistencespb.TaskQueueUserData
	}{
		{
			name:     "deployment data replaces persisted empty payload",
			current:  &persistencespb.TaskQueueUserData{},
			incoming: deploymentData,
		},
		{
			name:     "fairness data replaces absent payload",
			incoming: fairnessData,
		},
		{
			name: "incoming data replaces different clockless payload",
			current: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {FairnessState: enumsspb.FAIRNESS_STATE_V1},
				},
			},
			incoming: fairnessData,
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			taskQueue := uuid.NewString()
			if test.current != nil {
				s.seedTaskQueueUserData(taskQueue, test.current)
			}

			got := s.applyTaskQueueUserDataReplicationEvent(taskQueue, test.incoming)

			protorequire.ProtoEqual(s.T(), test.incoming, got)
		})
	}
}

func (s *matchingEngineSuite) TestApplyTaskQueueUserDataReplicationEventKeepsClockedCurrent() {
	clockedCurrent := &persistencespb.TaskQueueUserData{
		Clock: &clockspb.HybridLogicalClock{WallClock: 10, ClusterId: 1},
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V1},
		},
	}
	tests := []struct {
		name     string
		incoming *persistencespb.TaskQueueUserData
	}{
		{
			name: "clockless incoming",
			incoming: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V2},
				},
			},
		},
		{
			name: "older clocked incoming",
			incoming: &persistencespb.TaskQueueUserData{
				Clock: &clockspb.HybridLogicalClock{WallClock: 5, ClusterId: 1},
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V2},
				},
			},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			taskQueue := uuid.NewString()
			s.seedTaskQueueUserData(taskQueue, clockedCurrent)

			got := s.applyTaskQueueUserDataReplicationEvent(taskQueue, test.incoming)

			protorequire.ProtoEqual(s.T(), clockedCurrent, got)
		})
	}
}

func (s *matchingEngineSuite) TestApplyTaskQueueUserDataReplicationEventPreservesSelectedClock() {
	s.Run("incoming wins", func() {
		incomingClock := &clockspb.HybridLogicalClock{WallClock: 20, Version: 2, ClusterId: 3}
		incoming := &persistencespb.TaskQueueUserData{
			Clock: incomingClock,
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V2},
			},
		}
		wantClock := common.CloneProto(incomingClock)

		got := s.applyTaskQueueUserDataReplicationEvent(uuid.NewString(), incoming)

		protorequire.ProtoEqual(s.T(), wantClock, got.GetClock())
		s.NotSame(incomingClock, got.GetClock())
		incomingClock.WallClock++
		protorequire.ProtoEqual(s.T(), wantClock, got.GetClock())
	})

	s.Run("current is newer", func() {
		taskQueue := uuid.NewString()
		currentClock := &clockspb.HybridLogicalClock{WallClock: 20, Version: 2, ClusterId: 3}
		current := &persistencespb.TaskQueueUserData{
			Clock: currentClock,
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V1},
			},
		}
		incoming := &persistencespb.TaskQueueUserData{
			Clock: &clockspb.HybridLogicalClock{WallClock: 10, Version: 2, ClusterId: 3},
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V2},
			},
		}
		s.seedTaskQueueUserData(taskQueue, current)

		got := s.applyTaskQueueUserDataReplicationEvent(taskQueue, incoming)

		protorequire.ProtoEqual(s.T(), currentClock, got.GetClock())
		s.Equal(enumsspb.FAIRNESS_STATE_V1, got.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetFairnessState())
	})
}

func (s *matchingEngineSuite) TestApplyTaskQueueUserDataReplicationEventRevivalUsesMaxClock() {
	taskQueue := uuid.NewString()
	activeClock := &clockspb.HybridLogicalClock{WallClock: 1, ClusterId: 2}
	deletedClock := &clockspb.HybridLogicalClock{WallClock: 2, ClusterId: 2}
	current := &persistencespb.TaskQueueUserData{
		Clock: activeClock,
		VersioningData: &persistencespb.VersioningData{
			VersionSets: []*persistencespb.CompatibleVersionSet{mkNewSet("build-id", activeClock)},
		},
	}
	incoming := common.CloneProto(current)
	incoming.Clock = deletedClock
	incoming.VersioningData.VersionSets[0].BuildIds[0].State = persistencespb.STATE_DELETED
	incoming.VersioningData.VersionSets[0].BuildIds[0].StateUpdateTimestamp = deletedClock
	s.seedTaskQueueUserData(taskQueue, current)
	s.mockVisibilityManager.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 1}, nil)

	got := s.applyTaskQueueUserDataReplicationEvent(taskQueue, incoming)

	gotBuildID := got.GetVersioningData().GetVersionSets()[0].GetBuildIds()[0]
	s.Equal(persistencespb.STATE_ACTIVE, gotBuildID.GetState())
	s.True(hlc.Greater(got.GetClock(), deletedClock))
	protorequire.ProtoEqual(s.T(), gotBuildID.GetStateUpdateTimestamp(), got.GetClock())
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_ReturnsData() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data:    &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 123456}},
	}
	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(),
		&persistence.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID.String(),
			Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
				tq: &persistence.SingleTaskQueueUserDataUpdate{
					UserData: userData,
				},
			},
		}))
	userData.Version++

	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID.String(),
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	protoassert.ProtoEqual(s.T(), res.UserData, userData)
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_ReturnsEmpty() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data:    &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 123456}},
	}
	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(),
		&persistence.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID.String(),
			Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
				tq: &persistence.SingleTaskQueueUserDataUpdate{
					UserData: userData,
				},
			},
		}))
	userData.Version++

	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID.String(),
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: userData.Version,
	})
	s.NoError(err)
	s.Nil(res.UserData.GetData())
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_LongPoll_Expires() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data:    &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 123456}},
	}
	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(),
		&persistence.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID.String(),
			Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
				tq: &persistence.SingleTaskQueueUserDataUpdate{
					UserData: userData,
				},
			},
		}))
	userData.Version++

	// GetTaskQueueUserData will try to return 5s with a min of 1s before the deadline, so this will block 1s
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	start := time.Now()
	res, err := s.matchingEngine.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID.String(),
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: userData.Version,
		WaitNewData:              true,
	})
	s.NoError(err)
	s.Nil(res.UserData.GetData())
	elapsed := time.Since(start)
	s.Greater(elapsed, 900*time.Millisecond)
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_LongPoll_WakesUp_FromNothing() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pollFuture := future.NewFuture[*matchingservice.GetTaskQueueUserDataResponse]()
	go func() {
		res, err := s.matchingEngine.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:              namespaceID.String(),
			TaskQueue:                tq,
			TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion: 0, // must be zero to start
			WaitNewData:              true,
		})
		pollFuture.Set(res, err)
	}()

	await.Require(ctx, s.T(), func(t *await.T) {
		_, err := s.matchingEngine.UpdateWorkerBuildIdCompatibility(context.Background(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
			NamespaceId: namespaceID.String(),
			TaskQueue:   tq,
			Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{
				ApplyPublicRequest: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{
					Request: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{
						Namespace: namespaceID.String(),
						TaskQueue: tq,
						Operation: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{
							AddNewBuildIdInNewDefaultSet: "v1",
						},
					},
				},
			},
		})
		require.NoError(t, err)
	}, await.Timeout(5*time.Second), await.PollFixed(50*time.Millisecond))

	await.Require(ctx, s.T(), func(t *await.T) {
		res, err := pollFuture.Get(t.Context())
		require.NoError(t, err)
		require.NotNil(t, res.UserData.Data.VersioningData)
	}, await.Timeout(5*time.Second), await.PollFixed(50*time.Millisecond))
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_LongPoll_WakesUp_From2to3() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data:    &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 123456}},
	}
	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(),
		&persistence.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID.String(),
			Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
				tq: &persistence.SingleTaskQueueUserDataUpdate{
					UserData: userData,
				},
			},
		}))
	userData.Version++

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pollFuture := future.NewFuture[*matchingservice.GetTaskQueueUserDataResponse]()
	go func() {
		res, err := s.matchingEngine.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:              namespaceID.String(),
			TaskQueue:                tq,
			TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion: userData.Version,
			WaitNewData:              true,
		})
		pollFuture.Set(res, err)
	}()

	await.Require(ctx, s.T(), func(t *await.T) {
		_, err := s.matchingEngine.UpdateWorkerBuildIdCompatibility(context.Background(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
			NamespaceId: namespaceID.String(),
			TaskQueue:   tq,
			Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{
				ApplyPublicRequest: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{
					Request: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{
						Namespace: namespaceID.String(),
						TaskQueue: tq,
						Operation: &workflowservice.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{
							AddNewBuildIdInNewDefaultSet: "v1",
						},
					},
				},
			},
		})
		require.NoError(t, err)
	}, await.Timeout(5*time.Second), await.PollFixed(50*time.Millisecond))

	await.Require(ctx, s.T(), func(t *await.T) {
		res, err := pollFuture.Get(t.Context())
		require.NoError(t, err)
		require.True(t, hlc.Greater(res.UserData.Data.Clock, userData.Data.Clock))
		require.NotNil(t, res.UserData.Data.VersioningData)
	}, await.Timeout(5*time.Second), await.PollFixed(50*time.Millisecond))
}

func (s *matchingEngineSuite) TestGetTaskQueueUserData_LongPoll_Closes() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = s.matchingEngine.ForceUnloadTaskQueuePartition(context.Background(), &matchingservice.ForceUnloadTaskQueuePartitionRequest{
			NamespaceId: namespaceID.String(),
			TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
				TaskQueue:     tq,
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			},
		})
	}()

	res, err := s.matchingEngine.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:   namespaceID.String(),
		TaskQueue:     tq,
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		WaitNewData:   true,
	})
	s.NoError(err)
	s.Nil(res.UserData)
}

func (s *matchingEngineSuite) TestUpdateUserData_FailsOnKnownVersionMismatch() {
	namespaceID := namespace.ID(uuid.NewString())
	tq := "tupac"

	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data:    &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 123456}},
	}

	err := s.v1TaskManager.UpdateTaskQueueUserData(context.Background(),
		&persistence.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID.String(),
			Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
				tq: &persistence.SingleTaskQueueUserDataUpdate{
					UserData: userData,
				},
			},
		})
	s.NoError(err)

	_, err = s.matchingEngine.UpdateWorkerBuildIdCompatibility(context.Background(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID.String(),
		TaskQueue:   tq,
		Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_RemoveBuildIds_{
			RemoveBuildIds: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_RemoveBuildIds{
				KnownUserDataVersion: 1,
			},
		},
	})
	var failedPreconditionError *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPreconditionError)
}

func (s *matchingEngineSuite) TestUnknownBuildId_Match() {
	namespaceID := uuid.NewString()
	tq := "makeToast"

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s.mockMatchingClient.EXPECT().UpdateWorkerBuildIdCompatibility(gomock.Any(), &matchingservice.UpdateWorkerBuildIdCompatibilityRequest{
		NamespaceId: namespaceID,
		TaskQueue:   tq,
		Operation: &matchingservice.UpdateWorkerBuildIdCompatibilityRequest_PersistUnknownBuildId{
			PersistUnknownBuildId: "unknown",
		},
	}).Return(&matchingservice.UpdateWorkerBuildIdCompatibilityResponse{}, nil).AnyTimes() // might get called again on dispatch from spooled

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		_, _, err := s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
			NamespaceId:            namespaceID,
			Execution:              &commonpb.WorkflowExecution{RunId: "run", WorkflowId: "wf"},
			ScheduledEventId:       123,
			TaskQueue:              &taskqueuepb.TaskQueue{Name: tq, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			// do not set ForwardedSource, allow to go to db
			VersionDirective: worker_versioning.MakeBuildIdDirective("unknown"),
		})
		s.NoError(err)
		wg.Done()
	}()

	go func() {
		prtn := newRootPartition(namespaceID, tq, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		task, _, err := s.matchingEngine.pollTask(ctx, prtn, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "unknown",
				UseVersioning: true,
			},
		})
		s.NoError(err)
		s.Equal("wf", task.event.Data.WorkflowId)
		s.Equal(int64(123), task.event.Data.ScheduledEventId)
		task.finish(nil)
		wg.Done()
	}()

	wg.Wait()
}

func (s *matchingEngineSuite) TestDemotedMatch() {
	namespaceID := uuid.NewString()
	tq := "makeToast"
	build0 := "build0"
	build1 := "build1"

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// add build0 as the overall default
	clk := hlc.Zero(1)
	userData := &persistencespb.TaskQueueUserData{
		Clock: clk,
		VersioningData: &persistencespb.VersioningData{
			VersionSets: []*persistencespb.CompatibleVersionSet{
				{
					SetIds: []string{hashBuildId(build0)},
					BuildIds: []*persistencespb.BuildId{
						mkBuildId(build0, clk),
					},
					BecameDefaultTimestamp: clk,
				},
			},
		},
	}

	err := s.v1TaskManager.UpdateTaskQueueUserData(ctx, &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: namespaceID,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			tq: &persistence.SingleTaskQueueUserDataUpdate{
				UserData: &persistencespb.VersionedTaskQueueUserData{
					Data:    userData,
					Version: 34,
				},
			},
		},
	})
	s.NoError(err)

	// add a task for build0, will get spooled in its set
	_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
		NamespaceId:      namespaceID,
		Execution:        &commonpb.WorkflowExecution{RunId: "run", WorkflowId: "wf"},
		ScheduledEventId: 123,
		TaskQueue:        &taskqueuepb.TaskQueue{Name: tq, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		VersionDirective: worker_versioning.MakeBuildIdDirective(build0),
	})
	s.NoError(err)
	// allow taskReader to finish starting dispatch loop so that we can unload tqms cleanly
	time.Sleep(10 * time.Millisecond)

	// unload base and versioned tqMgr. note: unload the partition manager unloads both
	prtn := newRootPartition(namespaceID, tq, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	baseTqm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, prtn, false, loadCauseUnspecified)
	s.NoError(err)
	s.NotNil(baseTqm)
	s.matchingEngine.unloadTaskQueuePartition(baseTqm, unloadCauseUnspecified)
	// wait for taskReader goroutines to exit
	baseTqm.(*taskQueuePartitionManagerImpl).userDataManager.(*userDataManagerImpl).goroGroup.Wait()

	// both are now unloaded. change versioning data to merge unknown into another set.
	userData = &persistencespb.TaskQueueUserData{
		Clock: clk,
		VersioningData: &persistencespb.VersioningData{
			VersionSets: []*persistencespb.CompatibleVersionSet{
				{
					// make build0 set the demoted one to test demoted set loading.
					// it works the other way too but doesn't test anything new.
					SetIds: []string{hashBuildId(build1), hashBuildId(build0)},
					BuildIds: []*persistencespb.BuildId{
						mkBuildId(build0, clk),
						mkBuildId(build1, clk),
					},
					BecameDefaultTimestamp: clk,
				},
			},
		},
	}

	err = s.v1TaskManager.UpdateTaskQueueUserData(ctx, &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: namespaceID,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			tq: &persistence.SingleTaskQueueUserDataUpdate{
				UserData: &persistencespb.VersionedTaskQueueUserData{
					Data:    userData,
					Version: 34,
				},
			},
		},
	})
	s.NoError(err)

	// now poll for the task
	task, _, err := s.matchingEngine.pollTask(ctx, prtn, &pollMetadata{
		workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
			BuildId:       build1,
			UseVersioning: true,
		},
	})
	s.Require().NoError(err)
	s.Equal("wf", task.event.Data.WorkflowId)
	s.Equal(int64(123), task.event.Data.ScheduledEventId)
	task.finish(nil)
}

type mockRoutingMatchingClient struct {
	*matchingservicemock.MockMatchingServiceClient
	sr membership.ServiceResolver
}

func (m mockRoutingMatchingClient) Route(p tqid.Partition) (string, error) {
	key, n := p.RoutingKey(0)
	hosts := m.sr.LookupN(key, n+1)
	if len(hosts) == 0 {
		return "", membership.ErrInsufficientHosts
	}
	return hosts[n%len(hosts)].GetAddress(), nil
}

func (m mockRoutingMatchingClient) NextRouteChange(p tqid.Partition) time.Time {
	key, n := p.RoutingKey(0)
	return m.sr.NextLookupChange(key, n+1)
}

func (s *matchingEngineSuite) TestUnloadOnMembershipChange() {
	// need to create a new engine for this test to customize mockServiceResolver
	s.mockServiceResolver = membership.NewMockServiceResolver(s.controller)
	s.mockServiceResolver.EXPECT().AddListener(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockServiceResolver.EXPECT().RemoveListener(gomock.Any()).AnyTimes()
	s.mockServiceResolver.EXPECT().NextLookupChange(gomock.Any(), gomock.Any()).Return(time.Time{}).AnyTimes()

	// add Route to MockMatchingServiceClient
	routingClient := mockRoutingMatchingClient{
		MockMatchingServiceClient: s.mockMatchingClient,
		sr:                        s.mockServiceResolver,
	}

	self := s.mockHostInfoProvider.HostInfo()
	other := membership.NewHostInfoFromAddress("other")

	config := s.newConfig()
	config.MembershipUnloadDelay = dynamicconfig.GetDurationPropertyFn(10 * time.Millisecond)

	e := newMatchingEngine(config, s.v1TaskManager, s.fairTaskManager, s.mockHistoryClient,
		s.logger, s.mockNamespaceCache, routingClient, s.mockVisibilityManager,
		s.mockHostInfoProvider, s.mockServiceResolver, s.mockNexusEndpointManager)
	e.Start()
	defer e.Stop()

	p1, err := tqid.NormalPartitionFromRpcName("makeToast", uuid.NewString(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	s.NoError(err)
	p2, err := tqid.NormalPartitionFromRpcName("makeToast", uuid.NewString(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.NoError(err)

	_, _, err = e.getTaskQueuePartitionManager(context.Background(), p1, true, loadCauseUnspecified)
	s.NoError(err)
	_, _, err = e.getTaskQueuePartitionManager(context.Background(), p2, true, loadCauseUnspecified)
	s.NoError(err)

	s.Len(e.getTaskQueuePartitions(1000), 2)

	s.mockServiceResolver.EXPECT().Lookup(nexusEndpointsTablePartitionRoutingKey).Return(self, nil).AnyTimes()

	// signal membership changed and give time for loop to wake up
	p1key, p1n := p1.RoutingKey(0)
	p2key, p2n := p2.RoutingKey(0)
	s.mockServiceResolver.EXPECT().LookupN(p1key, p1n+1).Return([]membership.HostInfo{self})
	s.mockServiceResolver.EXPECT().LookupN(p2key, p2n+1).Return([]membership.HostInfo{self})
	e.membershipChangedCh <- nil
	time.Sleep(50 * time.Millisecond)
	s.Len(e.getTaskQueuePartitions(1000), 2, "nothing should be unloaded yet")

	// signal again but p2 doesn't belong to us anymore
	s.mockServiceResolver.EXPECT().LookupN(p1key, p1n+1).Return([]membership.HostInfo{self})
	s.mockServiceResolver.EXPECT().LookupN(p2key, p2n+1).Return([]membership.HostInfo{other}).Times(2)
	e.membershipChangedCh <- nil
	s.Eventually(func() bool {
		return len(e.getTaskQueuePartitions(1000)) == 1
	}, 100*time.Millisecond, 10*time.Millisecond, "p2 should have been unloaded")

	isLoaded := func(p tqid.Partition) bool {
		tqm, _, err := e.getTaskQueuePartitionManager(context.Background(), p, false, loadCauseUnspecified)
		s.NoError(err)
		return tqm != nil
	}
	s.True(isLoaded(p1))
	s.False(isLoaded(p2))
}

func (s *matchingEngineSuite) TestUnloadDuringGradualMembershipChange() {
	// need to create a new engine for this test to customize mockServiceResolver
	s.mockServiceResolver = membership.NewMockServiceResolver(s.controller)
	s.mockServiceResolver.EXPECT().AddListener(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockServiceResolver.EXPECT().RemoveListener(gomock.Any()).AnyTimes()

	routingClient := mockRoutingMatchingClient{
		MockMatchingServiceClient: s.mockMatchingClient,
		sr:                        s.mockServiceResolver,
	}

	self := s.mockHostInfoProvider.HostInfo()
	other := membership.NewHostInfoFromAddress("other")

	config := s.newConfig()
	config.MembershipUnloadDelay = dynamicconfig.GetDurationPropertyFn(10 * time.Millisecond)

	e := newMatchingEngine(config, s.v1TaskManager, s.fairTaskManager, s.mockHistoryClient,
		s.logger, s.mockNamespaceCache, routingClient, s.mockVisibilityManager,
		s.mockHostInfoProvider, s.mockServiceResolver, s.mockNexusEndpointManager)
	e.Start()
	defer e.Stop()

	newPartition := func() tqid.Partition {
		p, err := tqid.NormalPartitionFromRpcName("makeToast", uuid.NewString(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		s.NoError(err)
		return p
	}
	load := func(p tqid.Partition) {
		_, _, err := e.getTaskQueuePartitionManager(context.Background(), p, true, loadCauseUnspecified)
		s.NoError(err)
	}

	s.mockServiceResolver.EXPECT().Lookup(nexusEndpointsTablePartitionRoutingKey).Return(self, nil).AnyTimes()
	s.mockServiceResolver.EXPECT().NextLookupChange(nexusEndpointsTablePartitionRoutingKey, 1).Return(time.Time{}).AnyTimes()

	// p2 and p3 move away partway through a gradual change, without a membership changed
	// event. p1 doesn't move.
	var gradual atomic.Bool
	now := time.Now()
	expectPartition := func(p tqid.Partition, switchAt time.Time, lookups *atomic.Int32) {
		moved := func() bool { return !switchAt.IsZero() && !time.Now().Before(switchAt) }
		key, n := p.RoutingKey(0)
		s.mockServiceResolver.EXPECT().NextLookupChange(key, n+1).DoAndReturn(func(string, int) time.Time {
			if !gradual.Load() || switchAt.IsZero() || moved() {
				return time.Time{}
			}
			return switchAt
		}).AnyTimes()
		s.mockServiceResolver.EXPECT().LookupN(key, n+1).DoAndReturn(func(string, int) []membership.HostInfo {
			lookups.Add(1)
			if moved() {
				return []membership.HostInfo{other}
			}
			return []membership.HostInfo{self}
		}).AnyTimes()
	}
	p1, p2, p3 := newPartition(), newPartition(), newPartition()
	var p1Lookups, p2Lookups, p3Lookups atomic.Int32
	expectPartition(p1, time.Time{}, &p1Lookups)
	expectPartition(p2, now.Add(time.Second), &p2Lookups)
	expectPartition(p3, now.Add(1500*time.Millisecond), &p3Lookups)

	load(p1)
	load(p2)

	// one event for the start of the gradual change, which finds p2's switch time
	gradual.Store(true)
	e.membershipChangedCh <- nil
	await.RequireTrue(s.T(), func() bool { return p1Lookups.Load() > 0 }, await.Timeout(time.Second), await.PollFixed(10*time.Millisecond))

	// p3 is loaded after that, so it's found by the load path
	load(p3)

	s.Len(e.getTaskQueuePartitions(1000), 3, "nothing should be unloaded yet")
	s.Zero(p3Lookups.Load())

	await.RequireTrue(s.T(), func() bool {
		return len(e.getTaskQueuePartitions(1000)) == 1
	}, await.Timeout(5*time.Second), await.PollFixed(10*time.Millisecond), await.Messagef("p2 and p3 should have been unloaded at their switch times"))

	tqm, _, err := e.getTaskQueuePartitionManager(context.Background(), p1, false, loadCauseUnspecified)
	s.NoError(err)
	s.NotNil(tqm)
	s.Equal(int32(1), p1Lookups.Load(), "p1 should only have been checked on the membership event")
}

func (s *matchingEngineSuite) TestNexusEndpointsOwnershipDuringGradualMembershipChange() {
	// need to create a new engine for this test to customize mockServiceResolver
	s.mockServiceResolver = membership.NewMockServiceResolver(s.controller)
	s.mockServiceResolver.EXPECT().AddListener(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockServiceResolver.EXPECT().RemoveListener(gomock.Any()).AnyTimes()

	routingClient := mockRoutingMatchingClient{
		MockMatchingServiceClient: s.mockMatchingClient,
		sr:                        s.mockServiceResolver,
	}

	self := s.mockHostInfoProvider.HostInfo()
	other := membership.NewHostInfoFromAddress("other")

	config := s.newConfig()
	config.MembershipUnloadDelay = dynamicconfig.GetDurationPropertyFn(10 * time.Millisecond)

	e := newMatchingEngine(config, s.v1TaskManager, s.fairTaskManager, s.mockHistoryClient,
		s.logger, s.mockNamespaceCache, routingClient, s.mockVisibilityManager,
		s.mockHostInfoProvider, s.mockServiceResolver, s.mockNexusEndpointManager)
	e.Start()
	defer e.Stop()

	// The endpoints table moves away partway through a gradual change, without a membership
	// changed event.
	switchAt := time.Now().Add(500 * time.Millisecond)
	moved := func() bool { return !time.Now().Before(switchAt) }
	s.mockServiceResolver.EXPECT().Lookup(nexusEndpointsTablePartitionRoutingKey).DoAndReturn(func(string) (membership.HostInfo, error) {
		if moved() {
			return other, nil
		}
		return self, nil
	}).AnyTimes()
	s.mockServiceResolver.EXPECT().NextLookupChange(nexusEndpointsTablePartitionRoutingKey, 1).DoAndReturn(func(string, int) time.Time {
		if moved() {
			return time.Time{}
		}
		return switchAt
	}).AnyTimes()

	isOwner, ownershipLostCh, err := e.checkNexusEndpointsOwnership()
	s.NoError(err)
	s.True(isOwner)

	// one event for the start of the gradual change, which finds the switch time
	e.membershipChangedCh <- nil

	await.Rcv(s.T(), ownershipLostCh)
}

func (s *matchingEngineSuite) TaskQueueMetricValidator(capture *metricstest.Capture, familyCounterLength int, familyCounter float64, queueCounterLength int, queueCounter float64, queuePartitionCounterLength int, queuePartitionCounter float64) {
	// checks the metrics according to the values passed in the parameters
	snapshot := capture.Snapshot()
	familyCounterRecordings := snapshot[metrics.LoadedTaskQueueFamilyGauge.Name()]
	s.Len(familyCounterRecordings, familyCounterLength)
	s.Equal(familyCounter, familyCounterRecordings[familyCounterLength-1].Value.(float64))

	queueCounterRecordings := snapshot[metrics.LoadedTaskQueueGauge.Name()]
	s.Len(queueCounterRecordings, queueCounterLength)
	s.Equal(queueCounter, queueCounterRecordings[queueCounterLength-1].Value.(float64))

	queuePartitionCounterRecordings := snapshot[metrics.LoadedTaskQueuePartitionGauge.Name()]
	s.Len(queuePartitionCounterRecordings, queuePartitionCounterLength)
	s.Equal(queuePartitionCounter, queuePartitionCounterRecordings[queuePartitionCounterLength-1].Value.(float64))
}

func (s *matchingEngineSuite) PhysicalQueueMetricValidator(capture *metricstest.Capture, physicalTaskQueueLength int, physicalTaskQueueCounter float64) {
	// checks the metrics according to the values passed in the parameters
	s.Eventually(func() bool {
		snapshot := capture.Snapshot()
		physicalTaskQueueRecordings := snapshot[metrics.LoadedPhysicalTaskQueueGauge.Name()]
		return len(physicalTaskQueueRecordings) == physicalTaskQueueLength &&
			physicalTaskQueueCounter == physicalTaskQueueRecordings[physicalTaskQueueLength-1].Value.(float64)
	}, 5*time.Second, 100*time.Millisecond)
}

func (s *matchingEngineSuite) TestUpdateTaskQueuePartitionGauge_RootPartitionWorkflowType() {
	// for getting snapshots of metrics
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	rootPrtn := newRootPartition(uuid.NewString(), "MetricTester", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	_, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), rootPrtn, true, loadCauseUnspecified)
	s.Require().NoError(err)

	s.TaskQueueMetricValidator(capture, 1, 1, 1, 1, 1, 1)

	// Calling the update gauge function should increase each of the metrics to 2
	// since we are dealing with a root partition
	s.matchingEngine.updateTaskQueuePartitionGauge(s.ns, rootPrtn, 1)
	s.TaskQueueMetricValidator(capture, 2, 2, 2, 2, 2, 2)
}

func (s *matchingEngineSuite) TestUpdateTaskQueuePartitionGauge_RootPartitionActivityType() {
	// for getting snapshots of metrics
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	rootPrtn := newRootPartition(uuid.NewString(), "MetricTester", enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	_, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), rootPrtn, true, loadCauseUnspecified)
	s.Require().NoError(err)

	// Creation of a new root partition, having an activity task queue, should not have
	// increased FamilyCounter. Other metrics should be 1.
	s.TaskQueueMetricValidator(capture, 1, 0, 1, 1, 1, 1)

	// Calling the update gauge function should increase each of the metrics to 2
	// since we are dealing with a root partition
	s.matchingEngine.updateTaskQueuePartitionGauge(s.ns, rootPrtn, 1)
	s.TaskQueueMetricValidator(capture, 2, 0, 2, 2, 2, 2)
}

func (s *matchingEngineSuite) TestUpdateTaskQueuePartitionGauge_NonRootPartition() {
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	nonRootPrtn := newTestTaskQueue(uuid.NewString(), "MetricTester", enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(31)
	_, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), nonRootPrtn, true, loadCauseUnspecified)
	s.Require().NoError(err)

	// Creation of a non-root partition should only increase the Queue Partition counter
	s.TaskQueueMetricValidator(capture, 1, 0, 1, 0, 1, 1)

	// Calling the update gauge function should increase each of the metrics to 2
	// since we are dealing with a root partition
	s.matchingEngine.updateTaskQueuePartitionGauge(s.ns, nonRootPrtn, 1)
	s.TaskQueueMetricValidator(capture, 2, 0, 2, 0, 2, 2)
}

func (s *matchingEngineSuite) TestUpdatePhysicalTaskQueueGauge_UnVersioned() {
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	prtn := newRootPartition(
		uuid.NewString(),
		"MetricTester",
		enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	tqm, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), prtn, true, loadCauseUnspecified)
	s.Require().NoError(err)

	// Creating a TaskQueuePartitionManager results in creating a PhysicalTaskQueueManager which should increase
	// the size of the map to 1 and it's counter to 1.
	s.PhysicalQueueMetricValidator(capture, 1, 1)

	tlmImpl := s.getPhysicalTaskQueueManagerImpl(tqm)

	s.matchingEngine.updatePhysicalTaskQueueGauge(s.ns, prtn, tlmImpl.queue.version, 1)

	s.PhysicalQueueMetricValidator(capture, 2, 2)

	// Validating if versioned has been set right for the respective parameters
	physicalTaskQueueParameters := taskQueueCounterKey{
		namespaceID:   prtn.NamespaceId(),
		taskType:      prtn.TaskType(),
		partitionType: prtn.Kind(),
		versioned:     "unversioned",
	}
	s.Require().Equal(2, s.matchingEngine.gaugeMetrics.loadedPhysicalTaskQueueCount[physicalTaskQueueParameters])

}

func (s *matchingEngineSuite) TestUpdatePhysicalTaskQueueGauge_VersionSet() {
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	namespaceID := uuid.NewString()
	versionSet := uuid.NewString()
	tl := "MetricTester"
	rootPrtn := newTestTaskQueue(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY).RootPartition()
	dbq := VersionSetQueueKey(rootPrtn, versionSet)
	tqm, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), dbq.Partition(), true, loadCauseUnspecified)
	s.Require().NoError(err)

	// Creating a TaskQueuePartitionManager results in creating a PhysicalTaskQueueManager which should increase
	// the size of the map to 1 and it's counter to 1.
	s.PhysicalQueueMetricValidator(capture, 1, 1)

	vqtpm, err := tqm.(*taskQueuePartitionManagerImpl).getVersionedQueueNoWait(
		versionSet,
		"",
		nil,
		true,
	)
	s.Require().NoError(err)

	// Creating a VersionedQueue results in increasing the size of the map to 2, due to 2 entries now,
	// with it's counter to 1.
	s.PhysicalQueueMetricValidator(capture, 2, 1)
	s.matchingEngine.updatePhysicalTaskQueueGauge(s.ns, rootPrtn, vqtpm.(*physicalTaskQueueManagerImpl).queue.version, 1)
	s.PhysicalQueueMetricValidator(capture, 3, 2)

	// Validating if versioned has been set right for the specific parameters
	physicalTaskQueueParameters := taskQueueCounterKey{
		namespaceID:   dbq.Partition().NamespaceId(),
		taskType:      dbq.Partition().TaskType(),
		partitionType: dbq.Partition().Kind(),
		versioned:     "versionSet",
	}
	s.Require().Equal(2, s.matchingEngine.gaugeMetrics.loadedPhysicalTaskQueueCount[physicalTaskQueueParameters])
}

func (s *matchingEngineSuite) TestUpdatePhysicalTaskQueueGauge_BuildID() {
	s.matchingEngine.metricsHandler = metricstest.NewCaptureHandler()
	captureHandler, ok := s.matchingEngine.metricsHandler.(*metricstest.CaptureHandler)
	s.True(ok)
	capture := captureHandler.StartCapture()

	namespaceID := uuid.NewString()
	buildID := uuid.NewString()
	rootPrtn := newTestTaskQueue(namespaceID, "MetricTester", enumspb.TASK_QUEUE_TYPE_ACTIVITY).RootPartition()
	dbq := BuildIdQueueKey(rootPrtn, buildID)
	tqm, _, err := s.matchingEngine.getTaskQueuePartitionManager(context.Background(), dbq.Partition(), true, loadCauseUnspecified)
	s.Require().NoError(err)

	// Creating a TaskQueuePartitionManager results in creating a PhysicalTaskQueueManager which should increase
	// the size of the map to 1 and it's counter to 1.
	s.PhysicalQueueMetricValidator(capture, 1, 1)

	vqtpm, err := tqm.(*taskQueuePartitionManagerImpl).getVersionedQueueNoWait(
		"",
		buildID,
		nil,
		true,
	)
	s.Require().NoError(err)

	// Creating a VersionedQueue results in increasing the size of the map to 2, due to 2 entries now,
	// with it's counter to 1.
	s.PhysicalQueueMetricValidator(capture, 2, 1)
	s.matchingEngine.updatePhysicalTaskQueueGauge(s.ns, rootPrtn, vqtpm.(*physicalTaskQueueManagerImpl).queue.version, 1)
	s.PhysicalQueueMetricValidator(capture, 3, 2)

	// Validating if versioned has been set right for the specific parameters
	physicalTaskQueueParameters := taskQueueCounterKey{
		namespaceID:   dbq.Partition().NamespaceId(),
		taskType:      dbq.Partition().TaskType(),
		partitionType: dbq.Partition().Kind(),
		versioned:     "buildId",
	}
	s.Require().Equal(2, s.matchingEngine.gaugeMetrics.loadedPhysicalTaskQueueCount[physicalTaskQueueParameters])

}

// generateWorkflowExecution makes a sample workflowExecution and WorkflowType for the required tests
func (s *matchingEngineSuite) generateWorkflowExecution() (*commonpb.WorkflowType, *commonpb.WorkflowExecution) {
	runID := uuid.NewString()
	workflowID := "workflow1"
	workflowType := &commonpb.WorkflowType{
		Name: "workflow",
	}
	workflowExecution := &commonpb.WorkflowExecution{RunId: runID, WorkflowId: workflowID}
	return workflowType, workflowExecution
}

func (s *matchingEngineSuite) mockHistoryWhilePolling(workflowType *commonpb.WorkflowType) {
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, taskRequest *historyservice.RecordWorkflowTaskStartedRequest, arg2 ...any) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			return &historyservice.RecordWorkflowTaskStartedResponse{
				PreviousStartedEventId: 1,
				StartedEventId:         1,
				ScheduledEventId:       1,
				WorkflowType:           workflowType,
				Attempt:                1,
				History:                &historypb.History{Events: []*historypb.HistoryEvent{}},
				NextPageToken:          nil,
			}, nil
		}).AnyTimes()
}

func (s *matchingEngineSuite) createTQAndPTQForBacklogTests() (*taskqueuepb.TaskQueue, *PhysicalTaskQueueKey) {
	s.matchingEngine.config.RangeSize = 10
	tq := "approximateBacklogCounter"
	ptq := newUnversionedRootQueueKey(namespaceID, tq, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	taskQueue := &taskqueuepb.TaskQueue{
		Name: tq,
		Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
	}
	return taskQueue, ptq
}

func (s *matchingEngineSuite) addWorkflowTask(
	workflowExecution *commonpb.WorkflowExecution,
	taskQueue *taskqueuepb.TaskQueue,
) {
	s.EventuallyWithT(func(c *assert.CollectT) {
		addRequest := matchingservice.AddWorkflowTaskRequest{
			NamespaceId:            namespaceID,
			Execution:              workflowExecution,
			ScheduledEventId:       1,
			TaskQueue:              taskQueue,
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
		}
		_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
		require.NoError(c, err)
	}, 10*time.Second, time.Millisecond, "failed to add workflow task")
}

func (s *matchingEngineSuite) createPollWorkflowTaskRequestAndPoll(taskQueue *taskqueuepb.TaskQueue) {
	s.EventuallyWithT(func(c *assert.CollectT) {
		result, err := s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
			NamespaceId: namespaceID,
			PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
				TaskQueue: taskQueue,
				Identity:  "nobody",
			},
		}, metrics.NoopMetricsHandler)
		require.NoError(c, err) // DB could have failed while fetching tasks; try again
		require.NotEmpty(c, result.TaskToken)
		require.NotZero(c, result.Attempt)
	}, 3*time.Second, time.Millisecond, "failed to poll workflow task")
}

// addWorkflowTasks adds taskCount number of tasks sequentially
func (s *matchingEngineSuite) addWorkflowTasks(
	taskCount int, taskQueue *taskqueuepb.TaskQueue, workflowExecution *commonpb.WorkflowExecution,
) {
	for range taskCount {
		s.addWorkflowTask(workflowExecution, taskQueue)
	}
}

// addWorkflowTasksConcurrent adds taskCount number of tasks for each numWorker concurrently
func (s *matchingEngineSuite) addWorkflowTasksConcurrently(
	wg *sync.WaitGroup, numWorkers int, taskCount int,
	taskQueue *taskqueuepb.TaskQueue, workflowExecution *commonpb.WorkflowExecution,
) {
	for range numWorkers {
		wg.Go(func() {
			for range taskCount {
				s.addWorkflowTask(workflowExecution, taskQueue)
			}
		})
	}
}

// pollWorkflowTasks polls tasks sequentially
func (s *matchingEngineSuite) pollWorkflowTasks(
	workflowType *commonpb.WorkflowType, taskCount int,
	ptq *PhysicalTaskQueueKey, taskQueue *taskqueuepb.TaskQueue,
) {
	s.mockHistoryWhilePolling(workflowType)
	tasksPolled := 0
	for range taskCount {
		s.createPollWorkflowTaskRequestAndPoll(taskQueue)
		tasksPolled += 1

		// relax ApproximateBacklogCount for fairness impl
		if !s.fairness {
			// PartitionManager could have been unloaded; fetch the latest copy
			pgMgr := s.getPhysicalTaskQueueManagerImplFromKey(ptq)
			s.LessOrEqual(int64(taskCount-tasksPolled), totalApproximateBacklogCount(pgMgr.backlogMgr))
		}
	}
}

// pollWorkflowTasksConcurrently polls tasks using numWorkers concurrently
func (s *matchingEngineSuite) pollWorkflowTasksConcurrently(
	wg *sync.WaitGroup, workflowType *commonpb.WorkflowType, numPollers int, taskCount int,
	taskQueue *taskqueuepb.TaskQueue,
) {
	s.mockHistoryWhilePolling(workflowType)
	for range numPollers {
		wg.Go(func() {
			for range taskCount {
				s.createPollWorkflowTaskRequestAndPoll(taskQueue)
			}
		})
	}
}

func (s *matchingEngineSuite) getTaskQueuePartitionManagerImpl(ptq *PhysicalTaskQueueKey) *taskQueuePartitionManagerImpl {
	return s.matchingEngine.partitions[ptq.Partition().Key()].(*taskQueuePartitionManagerImpl)
}

// getPhysicalTaskQueueManagerImpl extracts the physicalTaskQueueManagerImpl for the given taskQueuePartitionManager
func (s *matchingEngineSuite) getPhysicalTaskQueueManagerImpl(mgr taskQueuePartitionManager) *physicalTaskQueueManagerImpl {
	defaultQ, err := mgr.(*taskQueuePartitionManagerImpl).defaultQueueFuture.GetIfReady()
	s.Require().NoError(err)
	return defaultQ.(*physicalTaskQueueManagerImpl)
}

func (s *matchingEngineSuite) getPhysicalTaskQueueManagerImplFromKey(ptq *PhysicalTaskQueueKey) *physicalTaskQueueManagerImpl {
	return s.getPhysicalTaskQueueManagerImpl(s.getTaskQueuePartitionManagerImpl(ptq))
}

// expectEmptyBacklog waits for the backlog of ptq to be fully acked. Note that we can't expect
// the task manager to be empty, since task gc is best-effort.
func (s *matchingEngineSuite) expectEmptyBacklog(ptq *PhysicalTaskQueueKey) {
	pqMgr := s.getPhysicalTaskQueueManagerImplFromKey(ptq)
	await.Require(context.Background(), s.T(), func(t *await.T) {
		t.Require().Zero(totalApproximateBacklogCount(pqMgr.backlogMgr))
	}, awaitQuickly)
}

func (s *matchingEngineSuite) addConsumeAllWorkflowTasksNonConcurrently(taskCount int) {
	workflowType, workflowExecution := s.generateWorkflowExecution()
	taskQueue, ptq := s.createTQAndPTQForBacklogTests()

	s.addWorkflowTasks(taskCount, taskQueue, workflowExecution)
	s.Equal(taskCount, s.taskManager.getCreateTaskCount(ptq))
	s.Equal(taskCount, s.taskManager.getTaskCount(ptq))

	pgMgr := s.getPhysicalTaskQueueManagerImplFromKey(ptq)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err := pgMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	cancel()
	backlogCount := totalApproximateBacklogCount(pgMgr.backlogMgr)
	if s.fairness {
		// Relax this condition for fairBacklogManager: it can sometimes reset backlog count on
		// read, making it more accurate in theory, but breaking this test's assumptions.
		s.InDelta(taskCount, backlogCount, 2)
	} else {
		s.EqualValues(taskCount, backlogCount)
	}

	s.pollWorkflowTasks(workflowType, taskCount, ptq, taskQueue)

	s.LessOrEqual(int64(0), totalApproximateBacklogCount(pgMgr.backlogMgr))
}

func (s *matchingEngineSuite) TestAddConsumeWorkflowTasksNoDBErrors() {
	s.addConsumeAllWorkflowTasksNonConcurrently(200)
}

func (s *matchingEngineSuite) TestAddConsumeWorkflowTasksDBErrors() {
	s.logger.Expect(testlogger.Error, "Persistent store operation failure")
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")
	s.taskManager.addFault("CreateTasks", "ConditionFailed", 0.1)
	s.taskManager.addFault("GetTasks", "Unavailable", 0.1)

	s.addConsumeAllWorkflowTasksNonConcurrently(200)
}

// Concurrent tests for testing approximateBacklogCounter

func (s *matchingEngineSuite) concurrentPublishAndConsumeValidateBacklogCounter(
	numWorkers, tasksToAdd, tasksToPoll int,
) {
	s.matchingEngine.config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(10 * time.Millisecond)
	s.matchingEngine.config.UpdateAckInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(1 * time.Millisecond)

	var wg sync.WaitGroup
	workflowType, workflowExecution := s.generateWorkflowExecution()
	taskQueue, ptq := s.createTQAndPTQForBacklogTests()
	s.addWorkflowTasksConcurrently(&wg, numWorkers, tasksToAdd, taskQueue, workflowExecution)
	s.pollWorkflowTasksConcurrently(&wg, workflowType, numWorkers, tasksToPoll, taskQueue)
	wg.Wait()

	ptqMgr := s.getPhysicalTaskQueueManagerImplFromKey(ptq)
	db := ptqMgr.backlogMgr.getDB()
	if s.fairness {
		bm := ptqMgr.backlogMgr.(*fairBacklogManagerImpl)
		bm.subqueueLock.Lock()
		tr := bm.subqueues[subqueueZero]
		bm.subqueueLock.Unlock()
		tr.lock.Lock()
		defer tr.lock.Unlock()

		db.Lock()
		backlogCount := db.subqueues[subqueueZero].ApproximateBacklogCount
		ackLevel := fairLevelFromProto(db.subqueues[subqueueZero].FairAckLevel)
		db.Unlock()
		dbTasks := int64(s.taskManager.getTaskCountAbove(ptq, ackLevel))
		completedTasks := tr.completedTaskCountLocked()

		// Completed tasks above the ack level may already be excluded from the estimate.
		// Require enough backlog for the remaining dispatches, allowing a conservative overestimate.
		s.LessOrEqual(completedTasks, dbTasks)
		s.GreaterOrEqual(backlogCount, dbTasks-completedTasks)
		// This upper bound only holds because these tests don't inject CreateTasks faults.
		// A write that fails without definitely failing (e.g. Unavailable) leaves the count
		// incremented even if no task was written, so the count could legitimately exceed dbTasks.
		s.LessOrEqual(backlogCount, dbTasks)
	} else {
		backlogCount := totalApproximateBacklogCount(ptqMgr.backlogMgr)
		db.Lock()
		ackLevel := fairLevel{id: db.subqueues[subqueueZero].AckLevel}
		db.Unlock()
		dbTasks := int64(s.taskManager.getTaskCountAbove(ptq, ackLevel))
		s.LessOrEqual(dbTasks, backlogCount)
	}
}

func (s *matchingEngineSuite) TestConcurrentAddWorkflowTasksNoDBErrors() {
	s.concurrentPublishAndConsumeValidateBacklogCounter(150, 100, 0)
}

func (s *matchingEngineSuite) TestConcurrentAddWorkflowTasksDBErrors() {
	if s.fairness {
		s.T().Skip("TODO: fair backlog count sometimes under-counts by about one write batch here")
	}
	s.logger.Expect(testlogger.Error, "Persistent store operation failure")
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")
	s.taskManager.addFault("CreateTasks", "ConditionFailed", 0.1)
	s.taskManager.addFault("GetTasks", "Unavailable", 0.1)

	s.concurrentPublishAndConsumeValidateBacklogCounter(150, 100, 0)
}

func (s *matchingEngineSuite) TestConcurrentAdd_PollWorkflowTasksNoDBErrors() {
	s.concurrentPublishAndConsumeValidateBacklogCounter(20, 100, 100)
}

func (s *matchingEngineSuite) TestConcurrentAdd_PollWorkflowTasksDBErrors() {
	s.logger.Expect(testlogger.Error, "Persistent store operation failure")
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")
	s.taskManager.addFault("CreateTasks", "ConditionFailed", 0.1)
	s.taskManager.addFault("GetTasks", "Unavailable", 0.1)

	s.concurrentPublishAndConsumeValidateBacklogCounter(20, 100, 100)
}

func (s *matchingEngineSuite) TestLesserNumberOfPollersThanTasksNoDBErrors() {
	s.concurrentPublishAndConsumeValidateBacklogCounter(1, 500, 200)
}

func (s *matchingEngineSuite) TestLesserNumberOfPollersThanTasksDBErrors() {
	s.logger.Expect(testlogger.Error, "Persistent store operation failure")
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")
	s.taskManager.addFault("CreateTasks", "ConditionFailed", 0.1)
	s.taskManager.addFault("GetTasks", "Unavailable", 0.1)

	s.concurrentPublishAndConsumeValidateBacklogCounter(1, 500, 200)
}

func (s *matchingEngineSuite) TestMultipleWorkersLesserNumberOfPollersThanTasksNoDBErrors() {
	s.concurrentPublishAndConsumeValidateBacklogCounter(5, 500, 200)
}

func (s *matchingEngineSuite) TestMultipleWorkersLesserNumberOfPollersThanTasksDBErrors() {
	s.logger.Expect(testlogger.Error, "Persistent store operation failure")
	s.logger.Expect(testlogger.Error, "unexpected error dispatching task")
	s.taskManager.addFault("CreateTasks", "ConditionFailed", 0.1)
	s.taskManager.addFault("GetTasks", "Unavailable", 0.1)

	s.concurrentPublishAndConsumeValidateBacklogCounter(5, 500, 200)
}

func (s *matchingEngineSuite) TestCheckNexusEndpointsOwnership() {
	isOwner, _, err := s.matchingEngine.checkNexusEndpointsOwnership()
	s.NoError(err)
	s.True(isOwner)
	s.hostInfoForResolver = membership.NewHostInfoFromAddress("other")
	isOwner, _, err = s.matchingEngine.checkNexusEndpointsOwnership()
	s.NoError(err)
	s.False(isOwner)
}

func (s *matchingEngineSuite) TestNotifyNexusEndpointsOwnershipLost() {
	ch := s.matchingEngine.nexusEndpointsOwnershipLostCh.Load().(chan struct{}) //nolint:revive // type is always chan struct{}
	s.matchingEngine.notifyNexusEndpointsOwnershipChange()
	select {
	case <-ch:
		s.Fail("expected nexusEndpointsOwnershipLost channel to not have been closed")
	default:
	}
	s.hostInfoForResolver = membership.NewHostInfoFromAddress("other")
	s.matchingEngine.notifyNexusEndpointsOwnershipChange()
	<-ch
	// If the channel is unblocked the test passed.
}

func (s *matchingEngineSuite) TestPollActivityTaskQueueWithRateLimiterError() {
	mockRateLimiter := quotas.NewMockRequestRateLimiter(s.controller)
	rateLimiterErr := serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "rate limit exceeded")
	s.matchingEngine.rateLimiter = mockRateLimiter

	namespaceID := uuid.NewString()
	tl := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddActivityTaskRequest{
		NamespaceId:      namespaceID,
		Execution:        &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId: int64(5),
		TaskQueue:        taskQueue,
	}

	_, _, err := s.matchingEngine.AddActivityTask(context.Background(), &addRequest)
	s.NoError(err)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_ACTIVITY)))

	mockRateLimiter.EXPECT().
		Wait(gomock.Any(), gomock.Any()).
		Return(rateLimiterErr).Times(1)
	s.matchingEngine.rateLimiter = mockRateLimiter

	_, err = s.matchingEngine.PollActivityTaskQueue(context.Background(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollActivityTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	s.ErrorIs(err, rateLimiterErr)
}

func (s *matchingEngineSuite) TestPollWorkflowTaskQueueWithRateLimiterError() {
	mockRateLimiter := quotas.NewMockRequestRateLimiter(s.controller)
	rateLimiterErr := serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "rate limit exceeded")

	namespaceID := uuid.NewString()
	tl := "queue"
	taskQueue := &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	addRequest := matchingservice.AddWorkflowTaskRequest{
		NamespaceId:      namespaceID,
		Execution:        &commonpb.WorkflowExecution{WorkflowId: "workflowID", RunId: uuid.NewString()},
		ScheduledEventId: int64(5),
		TaskQueue:        taskQueue,
	}

	_, _, err := s.matchingEngine.AddWorkflowTask(context.Background(), &addRequest)
	s.NoError(err)
	s.Equal(1, s.taskManager.getTaskCount(newUnversionedRootQueueKey(namespaceID, tl, enumspb.TASK_QUEUE_TYPE_WORKFLOW)))

	mockRateLimiter.EXPECT().
		Wait(gomock.Any(), gomock.Any()).
		Return(rateLimiterErr).Times(1)
	s.matchingEngine.rateLimiter = mockRateLimiter

	_, err = s.matchingEngine.PollWorkflowTaskQueue(context.Background(), &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID,
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: taskQueue,
			Identity:  "identity",
		},
	}, metrics.NoopMetricsHandler)
	s.ErrorIs(err, rateLimiterErr)
}

func (s *matchingEngineSuite) TestDispatchNexusTask_ValidateTimeoutBuffer() {
	const ctxTimeout = 2 * time.Second
	var defaultTimeoutBuffer = nexusoperations.MinDispatchTaskTimeout.Get(dynamicconfig.NewNoopCollection())("my-nsid")
	var latencySensitiveTimeoutBuffer = dynamicconfig.MatchingLatencySensitiveMinDispatchTimeout.Get(dynamicconfig.NewNoopCollection())("my-nsid")

	type testCase struct {
		name           string
		sleepTime      time.Duration
		workerCommands bool
		assertion      func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error)
	}

	testCases := []testCase{
		{
			name:      "deadline_exceeded_immediately",
			sleepTime: ctxTimeout - defaultTimeoutBuffer,
			assertion: func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error) {
				require.NoError(t, err)
				require.NotNil(t, response.GetRequestTimeout())
			},
		},
		{
			name:      "deadline_exceeded_awaiting_local_dispatch",
			sleepTime: ctxTimeout - defaultTimeoutBuffer - time.Nanosecond,
			assertion: func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error) {
				require.NoError(t, err)
				require.NotNil(t, response.GetRequestTimeout())
			},
		},
		{
			name:      "deadline_not_exceeded_on_forwarding",
			sleepTime: ctxTimeout - defaultTimeoutBuffer - time.Nanosecond,
			assertion: func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error) {
				require.NoError(t, err)
				require.NotNil(t, response.GetResponse())
			},
		},
		{
			name:           "worker_commands_buffer_replaces_default",
			sleepTime:      ctxTimeout - defaultTimeoutBuffer,
			workerCommands: true,
			assertion: func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error) {
				require.NoError(t, err)
				require.NotNil(t, response.GetResponse())
			},
		},
		{
			name:           "worker_commands_deadline_exceeded",
			sleepTime:      ctxTimeout - latencySensitiveTimeoutBuffer,
			workerCommands: true,
			assertion: func(t *testing.T, response *matchingservice.DispatchNexusTaskResponse, err error) {
				require.NoError(t, err)
				require.NotNil(t, response.GetRequestTimeout())
			},
		},
	}

	testFn := func(t *testing.T, tc testCase) {
		synctest.Test(t, func(t *testing.T) {
			nexusRequest := &matchingservice.DispatchNexusTaskRequest{
				NamespaceId: "my-nsid",
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: "my-tq",
					Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
				},
				Request: &nexuspb.Request{
					Header: map[string]string{
						"request-timeout": "2s",
					},
				},
			}
			if tc.workerCommands {
				nexusRequest.TaskQueue.Kind = enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS
			}

			mockPartitionManager := NewMocktaskQueuePartitionManager(s.controller)
			mockPartitionManager.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
			mockPartitionManager.EXPECT().Stop(gomock.Any()).AnyTimes()

			//nolint:forbidigo // We're safe to use the sleep here since we're using synctest to control the timing
			mockPartitionManager.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, taskId string, request *matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
					time.Sleep(tc.sleepTime)
					synctest.Wait()

					if err := ctx.Err(); err != nil {
						return nil, err
					}

					if tc.name == "deadline_exceeded_awaiting_local_dispatch" {
						return nil, nil
					}

					return &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
						Response: &nexuspb.Response{},
					}}, nil
				},
			).Times(1)

			partition, err := tqid.PartitionFromProto(nexusRequest.GetTaskQueue(), "my-nsid", enumspb.TASK_QUEUE_TYPE_NEXUS)
			require.NoError(t, err)
			s.matchingEngine.partitions[partition.Key()] = mockPartitionManager
			s.matchingEngine.nexusResults = collection.NewSyncMap[taskResultKey, chan *nexusResult]()

			ctx, cancel := context.WithTimeout(context.Background(), ctxTimeout)
			defer cancel()

			resp, err := s.matchingEngine.DispatchNexusTask(ctx, nexusRequest)

			tc.assertion(t, resp, err)
		})
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			testFn(t, tc)
		})
	}
}

func (s *matchingEngineSuite) TestPollNexusTaskQueue_TaskTokenContainsTaskQueueKind() {
	testCases := []struct {
		name         string
		kind         enumspb.TaskQueueKind
		expectedKind enumspb.TaskQueueKind
	}{
		{
			name:         "normal kind",
			kind:         enumspb.TASK_QUEUE_KIND_NORMAL,
			expectedKind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		{
			name:         "worker commands kind",
			kind:         enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
			expectedKind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			namespaceID := s.ns.ID().String()
			taskQueueName := "test-nexus-tq"

			dispatchReq := &matchingservice.DispatchNexusTaskRequest{
				NamespaceId: namespaceID,
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: taskQueueName,
					Kind: tc.kind,
				},
				Request: &nexuspb.Request{
					Header: map[string]string{
						"request-timeout": "10s",
					},
				},
			}

			nexusTask := newInternalNexusTask(
				"test-task-id",
				time.Now().Add(10*time.Second),
				time.Time{},
				dispatchReq,
			)

			partition, err := tqid.PartitionFromProto(
				&taskqueuepb.TaskQueue{Name: taskQueueName, Kind: tc.kind},
				namespaceID,
				enumspb.TASK_QUEUE_TYPE_NEXUS,
			)
			s.Require().NoError(err)

			mockPM := NewMocktaskQueuePartitionManager(s.controller)
			mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil)
			mockPM.EXPECT().LongPollExpirationInterval().Return(time.Minute)
			mockPM.EXPECT().Stop(gomock.Any()).AnyTimes()
			mockPM.EXPECT().PollTask(gomock.Any(), gomock.Any()).Return(nexusTask, false, nil)

			s.matchingEngine.partitionsLock.Lock()
			s.matchingEngine.partitions[partition.Key()] = mockPM
			s.matchingEngine.partitionsLock.Unlock()
			s.matchingEngine.nexusResults = collection.NewSyncMap[taskResultKey, chan *nexusResult]()
			s.matchingEngine.outstandingPollers = collection.NewSyncMap[string, context.CancelFunc]()
			s.matchingEngine.shutdownWorkers = cache.New(100, &cache.Options{TTL: 30 * time.Second})

			resp, err := s.matchingEngine.PollNexusTaskQueue(
				context.Background(),
				&matchingservice.PollNexusTaskQueueRequest{
					NamespaceId: namespaceID,
					PollerId:    uuid.NewString(),
					Request: &workflowservice.PollNexusTaskQueueRequest{
						Namespace: string(s.ns.Name()),
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: taskQueueName,
							Kind: tc.kind,
						},
					},
				},
				metrics.NoopMetricsHandler,
			)
			s.Require().NoError(err)

			token, err := s.matchingEngine.tokenSerializer.DeserializeNexusTaskToken(resp.GetResponse().GetTaskToken())
			s.Require().NoError(err)
			s.Require().Equal(tc.expectedKind, token.GetTaskQueueKind())
		})
	}
}

// Following are tests for SyncDeploymentUserData API when it uses the new deployment data format.

// TestSyncDeploymentUserData_NewDeploymentDataRemovesOldVersions verifies that when a new routing config is set for a deployment using the latest deployment data format,
// versions, under the same deployment, that had synced using the old deployment data format are removed.
func (s *matchingEngineSuite) TestSyncDeploymentUserData_NewDeploymentDataRemovesOldVersions() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()

	// Seed user data with old-format versions across two deployments: foo.A and bar.B
	t1 := timestamp.TimePtr(time.Now().Add(-time.Hour))
	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						Versions: []*deploymentspb.DeploymentVersionData{
							{Version: &deploymentspb.WorkerDeploymentVersion{DeploymentName: "foo", BuildId: "A"}, RoutingUpdateTime: t1, CurrentSinceTime: t1},
							{Version: &deploymentspb.WorkerDeploymentVersion{DeploymentName: "bar", BuildId: "B"}, RoutingUpdateTime: t1, CurrentSinceTime: t1},
						},
					},
				},
			},
		},
	}

	// Using the lower level UpdateTaskQueueUserData to set the user data for multiple versions at once.
	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: namespaceID,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			tq: {UserData: userData},
		},
	}))
	userData.Version++

	// Sync new-format routing config for deployment "foo" with a newer revision to trigger cleanup
	rc := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "foo", BuildId: "C"},
		CurrentVersionChangedTime: timestamppb.Now(),
		RevisionNumber:            1,
	}
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      "foo",
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		UpdateRoutingConfig: rc,
	})
	s.NoError(err)

	// Fetch and verify that old-format versions under the same deployment (foo) are removed, others remain
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	//nolint:staticcheck // SA1019 deprecated versions will clean up later
	got := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetVersions()
	s.Require().Len(got, 1)
	s.Equal("bar", got[0].GetVersion().GetDeploymentName())
	s.Equal("B", got[0].GetVersion().GetBuildId())
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_RoutingConfigRevisionGating() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()

	rc1 := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "foo", BuildId: "rev1"},
		RevisionNumber:            1,
		CurrentVersionChangedTime: timestamppb.Now(),
	}
	resp, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      "foo",
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpdateRoutingConfig: rc1,
	})
	s.NoError(err)
	s.True(resp.GetRoutingConfigChanged())

	// Attempt to sync lower revision (0) — should be ignored
	rc0 := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "foo", BuildId: "rev0"},
		RevisionNumber:            0,
		CurrentVersionChangedTime: timestamppb.Now(),
	}
	resp, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      "foo",
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpdateRoutingConfig: rc0,
	})
	s.NoError(err)
	s.False(resp.GetRoutingConfigChanged())

	// Verify still rev 1
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	gotRC := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["foo"].GetRoutingConfig()
	s.Equal(int64(1), gotRC.GetRevisionNumber())
	s.Equal("rev1", gotRC.GetCurrentDeploymentVersion().GetBuildId())

	// Now sync higher revision (2) — should be applied
	rc2 := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "foo", BuildId: "rev2"},
		RevisionNumber:            2,
		CurrentVersionChangedTime: timestamppb.Now(),
	}
	resp, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      "foo",
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpdateRoutingConfig: rc2,
	})
	s.NoError(err)
	s.True(resp.GetRoutingConfigChanged())

	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	gotRC = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["foo"].GetRoutingConfig()
	s.Equal(int64(2), gotRC.GetRevisionNumber())
	s.Equal("rev2", gotRC.GetCurrentDeploymentVersion().GetBuildId())
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_UpsertAndForgetVersions_WithoutRoutingConfig() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"

	// Upsert versions without providing RoutingConfig
	upserts1 := map[string]*deploymentspb.WorkerDeploymentVersionData{
		"b1": {},
		"b2": {},
	}
	resp, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:        namespaceID,
		TaskQueue:          tq,
		DeploymentName:     deploymentName,
		TaskQueueTypes:     []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: upserts1,
		// No UpdateRoutingConfig provided
	})
	s.NoError(err)
	s.False(resp.GetRoutingConfigChanged())

	// Verify both b1 and b2 exist
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Contains(versions, "b1")
	s.Contains(versions, "b2")
	s.Len(versions, 2)

	// Forget b1 and upsert b3, still without RoutingConfig
	upserts2 := map[string]*deploymentspb.WorkerDeploymentVersionData{
		"b3": {},
	}
	resp, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:        namespaceID,
		TaskQueue:          tq,
		DeploymentName:     deploymentName,
		TaskQueueTypes:     []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: upserts2,
		ForgetVersions:     []string{"b1"},
		// No UpdateRoutingConfig provided
	})
	s.NoError(err)
	s.False(resp.GetRoutingConfigChanged())

	// Verify b1 removed, b2 remains, b3 added
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.NotContains(versions, "b1")
	s.Contains(versions, "b2")
	s.Contains(versions, "b3")
	s.Len(versions, 2)
}

//nolint:staticcheck // SA1019 deprecated versions will clean up later
func (s *matchingEngineSuite) TestSyncDeploymentUserData_UnsetOldFormatRamp_ClearsNewFormatRamp() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"

	// New-format ramp for deployment "foo"
	rc := &deploymentpb.RoutingConfig{
		RampingDeploymentVersion:            &deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: "b1"},
		RampingVersionPercentage:            25,
		RampingVersionPercentageChangedTime: timestamppb.Now(),
		RevisionNumber:                      1,
	}
	resp, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      deploymentName,
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpdateRoutingConfig: rc,
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"b1": {
				Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING,
			},
		},
	})
	s.NoError(err)
	s.True(resp.GetRoutingConfigChanged())

	// Verify ramp present in new-format data
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	rcGot := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetRoutingConfig()
	s.NotNil(rcGot.GetRampingDeploymentVersion())
	s.Equal("b1", rcGot.GetRampingDeploymentVersion().GetBuildId())
	s.InDelta(float32(25), rcGot.GetRampingVersionPercentage(), 0.0000)

	// Now unset ramp via old-format unversioned ramp (Version=nil, RampingSinceTime=nil)
	unsetVD := &deploymentspb.DeploymentVersionData{
		// Version: nil (unversioned)
		// RampingSinceTime: nil indicates unset
	}
	resp, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		Operation: &matchingservice.SyncDeploymentUserDataRequest_UpdateVersionData{
			UpdateVersionData: unsetVD,
		},
	})
	s.NoError(err)

	// Verify unversioned ramp cleared and new-format ramp cleared
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	depData := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()
	// old-format unversioned ramp should be nil
	s.Nil(depData.GetUnversionedRampData())
	// new-format ramp entries should be cleared
	rcGot = depData.GetDeploymentsData()[deploymentName].GetRoutingConfig()
	s.Nil(rcGot.GetRampingDeploymentVersion())
	s.InDelta(float32(0), rcGot.GetRampingVersionPercentage(), 0.0000)
	s.Nil(rcGot.GetRampingVersionPercentageChangedTime())
	s.Nil(rcGot.GetRampingVersionChangedTime())
}

//nolint:staticcheck // SA1019 deprecated versions will clean up later
func (s *matchingEngineSuite) TestSyncDeploymentUserData_OldFormatSetSameCurrent_ClearsNewFormatCurrent() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"

	// set current=v1
	rc := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: "v1"},
		CurrentVersionChangedTime: timestamppb.Now(),
		RevisionNumber:            1,
	}
	resp, err := s.matchingEngine.SyncDeploymentUserData(
		context.Background(),
		&matchingservice.SyncDeploymentUserDataRequest{
			NamespaceId:         namespaceID,
			TaskQueue:           tq,
			DeploymentName:      deploymentName,
			TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			UpdateRoutingConfig: rc,
		},
	)
	s.NoError(err)
	s.True(resp.GetRoutingConfigChanged())

	// Verify current=v1 present in new-format
	res, err := s.matchingEngine.GetTaskQueueUserData(
		context.Background(),
		&matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:              namespaceID,
			TaskQueue:                tq,
			TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion: 0,
		},
	)
	s.NoError(err)
	rcGot := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].
		GetDeploymentData().GetDeploymentsData()[deploymentName].GetRoutingConfig()
	s.Equal("v1", rcGot.GetCurrentDeploymentVersion().GetBuildId())

	// Old-format: set SAME version (v1) as current -> should clear new-format current
	vdCurrent := &deploymentspb.DeploymentVersionData{
		Version:           &deploymentspb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: "v1"},
		CurrentSinceTime:  timestamppb.Now(),
		RoutingUpdateTime: timestamppb.Now(),
	}
	_, err = s.matchingEngine.SyncDeploymentUserData(
		context.Background(),
		&matchingservice.SyncDeploymentUserDataRequest{
			NamespaceId:    namespaceID,
			TaskQueue:      tq,
			DeploymentName: deploymentName,
			TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Operation: &matchingservice.SyncDeploymentUserDataRequest_UpdateVersionData{
				UpdateVersionData: vdCurrent,
			},
		},
	)
	s.NoError(err)

	// Verify new-format current cleared
	res, err = s.matchingEngine.GetTaskQueueUserData(
		context.Background(),
		&matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:              namespaceID,
			TaskQueue:                tq,
			TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			LastKnownUserDataVersion: 0,
		},
	)
	s.NoError(err)
	rcGot = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].
		GetDeploymentData().GetDeploymentsData()[deploymentName].GetRoutingConfig()
	s.Nil(rcGot.GetCurrentDeploymentVersion())
}

//nolint:staticcheck // SA1019 deprecated versions will clean up later
func (s *matchingEngineSuite) TestSyncDeploymentUserData_ForgetNewFormat_RemovesOldFormatMembership() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"
	buildID := "b1"

	// Upsert b1 using the old format
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		Operation: &matchingservice.SyncDeploymentUserDataRequest_UpdateVersionData{
			UpdateVersionData: &deploymentspb.DeploymentVersionData{
				Version:           &deploymentspb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID},
				RoutingUpdateTime: timestamppb.Now(),
			},
		},
	})
	s.NoError(err)

	// Upsert b1 using the new format
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: {},
		},
	})
	s.NoError(err)

	// Forget via new-format
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      deploymentName,
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		ForgetVersions:      []string{buildID},
		UpdateRoutingConfig: nil,
	})
	s.NoError(err)

	// Verify removal from both formats
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	depData := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()
	// new-format membership
	_, exists := depData.GetDeploymentsData()[deploymentName].GetVersions()[buildID]
	s.False(exists)
	// old-format slice
	for _, dv := range depData.GetVersions() {
		s.NotEqual(buildID, dv.GetVersion().GetBuildId())
	}
	// and the deployment entry should be removed from DeploymentsData as versions map is now empty
	_, deploymentExists := depData.GetDeploymentsData()[deploymentName]
	s.False(deploymentExists)
}

//nolint:staticcheck // SA1019 deprecated versions will clean up later
func (s *matchingEngineSuite) TestSyncDeploymentUserData_ForgetOldFormat_RemovesNewFormatMembership() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"
	buildID := "b1"

	// Upsert b1 using the old format
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		Operation: &matchingservice.SyncDeploymentUserDataRequest_UpdateVersionData{
			UpdateVersionData: &deploymentspb.DeploymentVersionData{
				Version:           &deploymentspb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID},
				RoutingUpdateTime: timestamppb.Now(),
			},
		},
	})
	s.NoError(err)

	// Upsert b1 using the new format (membership map)
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: {},
		},
	})
	s.NoError(err)

	// Forget via old-format
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		Operation: &matchingservice.SyncDeploymentUserDataRequest_ForgetVersion{
			ForgetVersion: &deploymentspb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID},
		},
	})
	s.NoError(err)

	// Verify removal from both formats
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	depData := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()
	// new-format membership map
	_, exists := depData.GetDeploymentsData()[deploymentName].GetVersions()[buildID]
	s.False(exists)
	// old-format slice
	for _, dv := range depData.GetVersions() {
		s.NotEqual(buildID, dv.GetVersion().GetBuildId())
	}
	// the deployment entry should be removed from DeploymentsData as versions map is now empty
	_, deploymentExists := depData.GetDeploymentsData()[deploymentName]
	s.False(deploymentExists)
}

func newActivityTaskScheduledEvent(eventID int64, workflowTaskCompletedEventID int64,
	scheduleAttributes *commandpb.ScheduleActivityTaskCommandAttributes,
) *historypb.HistoryEvent {
	historyEvent := newHistoryEvent(eventID, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
	historyEvent.Attributes = &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
		ActivityId:                   scheduleAttributes.ActivityId,
		ActivityType:                 scheduleAttributes.ActivityType,
		TaskQueue:                    scheduleAttributes.TaskQueue,
		Input:                        scheduleAttributes.Input,
		Header:                       scheduleAttributes.Header,
		ScheduleToCloseTimeout:       scheduleAttributes.ScheduleToCloseTimeout,
		ScheduleToStartTimeout:       scheduleAttributes.ScheduleToStartTimeout,
		StartToCloseTimeout:          scheduleAttributes.StartToCloseTimeout,
		HeartbeatTimeout:             scheduleAttributes.HeartbeatTimeout,
		WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
	}}
	return historyEvent
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_UpdateRoutingConfig_MigratesOldVersionsToNewFormat() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	depFoo := "foo"
	depBar := "bar"

	// Add old-format versions: foo:A, foo:B, bar:C
	addOldFormatVersion := func(dep, build string) {
		_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
			NamespaceId:    namespaceID,
			TaskQueue:      tq,
			DeploymentName: dep,
			TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Operation: &matchingservice.SyncDeploymentUserDataRequest_UpdateVersionData{
				UpdateVersionData: &deploymentspb.DeploymentVersionData{
					Version:           &deploymentspb.WorkerDeploymentVersion{DeploymentName: dep, BuildId: build},
					RoutingUpdateTime: timestamppb.Now(),
				},
			},
		})
		s.NoError(err)
	}
	addOldFormatVersion(depFoo, "A")
	addOldFormatVersion(depFoo, "B")
	addOldFormatVersion(depBar, "C")

	// Apply new-format routing config for foo with higher revision to trigger migration
	rc := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: depFoo, BuildId: "A"},
		CurrentVersionChangedTime: timestamppb.Now(),
		RevisionNumber:            1,
	}
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:         namespaceID,
		TaskQueue:           tq,
		DeploymentName:      depFoo,
		TaskQueueTypes:      []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpdateRoutingConfig: rc,
	})
	s.NoError(err)

	// Verify: old-format slice retains only bar:C; foo:A & foo:B migrated
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	depData := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData()

	// Old-format slice check
	var oldSliceBuilds []string
	//nolint:staticcheck // SA1019 deprecated versions will clean up later
	for _, dv := range depData.GetVersions() {
		if dv.GetVersion().GetDeploymentName() == depBar {
			oldSliceBuilds = append(oldSliceBuilds, dv.GetVersion().GetBuildId())
		}
		// Ensure none for foo remain
		s.NotEqual(depFoo, dv.GetVersion().GetDeploymentName())
	}
	s.ElementsMatch([]string{"C"}, oldSliceBuilds)

	// New-format membership map for foo should contain A & B
	fooVersions := depData.GetDeploymentsData()[depFoo].GetVersions()
	_, hasA := fooVersions["A"]
	_, hasB := fooVersions["B"]
	s.True(hasA)
	s.True(hasB)
	// And not C
	_, hasC := fooVersions["C"]
	s.False(hasC)
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_VersionDataRevisionGating() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"
	buildID := "v1"

	// Upsert version data with revision 1
	versionData1 := &deploymentspb.WorkerDeploymentVersionData{
		RevisionNumber: 1,
		Status:         enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
	}
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: versionData1,
		},
	})
	s.NoError(err)

	// Verify version data is stored
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Require().Contains(versions, buildID)
	s.Equal(int64(1), versions[buildID].GetRevisionNumber())
	s.Equal(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, versions[buildID].GetStatus())

	// Attempt to upsert with lower revision (0) — should be ignored
	versionData0 := &deploymentspb.WorkerDeploymentVersionData{
		RevisionNumber: 0,
		Status:         enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING,
	}
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: versionData0,
		},
	})
	s.NoError(err)

	// Verify revision still 1 and status unchanged
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Equal(int64(1), versions[buildID].GetRevisionNumber())
	s.Equal(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, versions[buildID].GetStatus())

	// Upsert with equal revision (1) — should be accepted
	versionData1Equal := &deploymentspb.WorkerDeploymentVersionData{
		RevisionNumber: 1,
		Status:         enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING,
	}
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: versionData1Equal,
		},
	})
	s.NoError(err)

	// Verify status changed even though revision is equal
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Equal(int64(1), versions[buildID].GetRevisionNumber())
	s.Equal(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, versions[buildID].GetStatus())

	// Upsert with higher revision (2) — should be accepted
	versionData2 := &deploymentspb.WorkerDeploymentVersionData{
		RevisionNumber: 2,
		Status:         enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
	}
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: versionData2,
		},
	})
	s.NoError(err)

	// Verify revision updated
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Equal(int64(2), versions[buildID].GetRevisionNumber())
	s.Equal(enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, versions[buildID].GetStatus())
}

//nolint:staticcheck // SA1019 deprecated versions will clean up later
func (s *matchingEngineSuite) TestSyncDeploymentUserData_DeletedVersionRemovesOldFormat() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"
	buildID := "v1"

	// Add old-format version
	t1 := timestamppb.Now()
	userData := &persistencespb.VersionedTaskQueueUserData{
		Version: 1,
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						Versions: []*deploymentspb.DeploymentVersionData{
							{
								Version:           &deploymentspb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID},
								RoutingUpdateTime: t1,
								CurrentSinceTime:  t1,
							},
						},
					},
				},
			},
		},
	}

	s.NoError(s.v1TaskManager.UpdateTaskQueueUserData(context.Background(), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: namespaceID,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			tq: {UserData: userData},
		},
	}))

	// Verify old-format version exists
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	//nolint:staticcheck // SA1019 deprecated versions will clean up later
	oldVersions := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetVersions()
	s.Require().Len(oldVersions, 1)
	s.Equal(buildID, oldVersions[0].GetVersion().GetBuildId())

	// Mark version as deleted in new format (with recent update time so it doesn't get cleaned up)
	deletedVersionData := &deploymentspb.WorkerDeploymentVersionData{
		RevisionNumber: 1,
		Deleted:        true,
		UpdateTime:     timestamppb.Now(), // Set recent update time to prevent cleanup
	}
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			buildID: deletedVersionData,
		},
	})
	s.NoError(err)

	// Verify old-format version is removed
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	//nolint:staticcheck // SA1019 deprecated versions will clean up later
	oldVersions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetVersions()
	s.Empty(oldVersions)

	// Verify deleted version still exists in new format
	versions := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Require().Contains(versions, buildID)
	s.True(versions[buildID].GetDeleted())
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_CleanupOldDeletedVersions() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"

	// First, insert versions with recent update times
	recentTime := timestamppb.New(time.Now().Add(-6 * 24 * time.Hour)) // 6 days old (should remain)

	versionsData := map[string]*deploymentspb.WorkerDeploymentVersionData{
		"to-be-old-build": {
			RevisionNumber: 1,
			Deleted:        true,
			UpdateTime:     recentTime, // Start with recent time
		},
		"recent-build": {
			RevisionNumber: 1,
			Deleted:        true,
			UpdateTime:     recentTime,
		},
		"active-build": {
			RevisionNumber: 1,
			Status:         enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
			UpdateTime:     recentTime,
		},
	}

	// Insert all versions
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:        namespaceID,
		TaskQueue:          tq,
		DeploymentName:     deploymentName,
		TaskQueueTypes:     []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: versionsData,
	})
	s.NoError(err)

	// Verify all versions are present
	res, err := s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions := res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Len(versions, 3)
	s.Contains(versions, "to-be-old-build")
	s.Contains(versions, "recent-build")
	s.Contains(versions, "active-build")

	// Now update "to-be-old-build" to have an old timestamp (8 days)
	oldTime := timestamppb.New(time.Now().Add(-8 * 24 * time.Hour))
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"to-be-old-build": {
				RevisionNumber: 2, // Higher revision to allow update
				Deleted:        true,
				UpdateTime:     oldTime,
			},
		},
	})
	s.NoError(err)

	// Trigger cleanup by syncing again (cleanupOldDeletedVersions is called during each sync)
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		// Empty sync to trigger cleanup
	})
	s.NoError(err)

	// Verify only old deleted version is removed
	res, err = s.matchingEngine.GetTaskQueueUserData(context.Background(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:              namespaceID,
		TaskQueue:                tq,
		TaskQueueType:            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownUserDataVersion: 0,
	})
	s.NoError(err)
	versions = res.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[deploymentName].GetVersions()
	s.Len(versions, 2)
	s.NotContains(versions, "to-be-old-build") // Old deleted version should be removed
	s.Contains(versions, "recent-build")       // Recent deleted version should remain
	s.Contains(versions, "active-build")       // Active version should remain
	s.True(versions["recent-build"].GetDeleted())
	s.False(versions["active-build"].GetDeleted())
}

func (s *matchingEngineSuite) TestSyncDeploymentUserData_UpsertedVersionsData() {
	tv := testvars.New(s.T())
	namespaceID := tv.NamespaceID().String()
	tq := tv.TaskQueue().GetName()
	deploymentName := "foo"

	// Test single upsert
	_, err := s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"v1": {RevisionNumber: 1},
		},
	})
	s.NoError(err)

	// Test multiple upserts
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"v2": {RevisionNumber: 1},
			"v3": {RevisionNumber: 1},
		},
	})
	s.NoError(err)

	// Test upsert with one stale version (should not be included in response)
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"v1": {RevisionNumber: 0}, // Stale, should be rejected
			"v4": {RevisionNumber: 1}, // New, should be accepted
		},
	})
	s.NoError(err)

	// Test no upserts
	_, err = s.matchingEngine.SyncDeploymentUserData(context.Background(), &matchingservice.SyncDeploymentUserDataRequest{
		NamespaceId:    namespaceID,
		TaskQueue:      tq,
		DeploymentName: deploymentName,
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	s.NoError(err)
}

func newHistoryEvent(eventID int64, eventType enumspb.EventType) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventTime: timestamppb.New(time.Now().UTC()),
		EventType: eventType,
	}
}

var _ persistence.TaskManager = (*testTaskManager)(nil)     // Asserts that interface is indeed implemented
var _ persistence.FairTaskManager = (*testTaskManager)(nil) // Asserts that interface is indeed implemented

type testTaskManager struct {
	sync.Mutex
	queues   map[dbTaskQueueKey]*testQueueData
	logger   log.Logger
	fairness bool

	faultInjection map[string]float32 // "op:error" -> fraction of time
	delayInjection time.Duration
}

type dbTaskQueueKey struct {
	persistenceName string
	namespaceID     string
	taskType        enumspb.TaskQueueType
}

func newTestTaskManager(logger log.Logger) *testTaskManager {
	return &testTaskManager{
		queues: make(map[dbTaskQueueKey]*testQueueData),
		logger: logger,
	}
}

func newTestFairTaskManager(logger log.Logger) *testTaskManager {
	m := newTestTaskManager(logger)
	m.fairness = true
	return m
}

func (m *testTaskManager) GetName() string {
	return "test"
}

func (m *testTaskManager) Close() {
}

func (m *testTaskManager) getQueueDataByKey(dbq *PhysicalTaskQueueKey) *testQueueData {
	return m.getQueueData(dbq.PersistenceName(), dbq.NamespaceId(), dbq.TaskType())
}

func (m *testTaskManager) getQueueData(name, namespaceID string, taskType enumspb.TaskQueueType) *testQueueData {
	key := dbTaskQueueKey{persistenceName: name, namespaceID: namespaceID, taskType: taskType}
	m.Lock()
	defer m.Unlock()
	if queue, ok := m.queues[key]; ok {
		return queue
	}
	queue := newTestQueueData()
	m.queues[key] = queue
	return queue
}

func newUnversionedRootQueueKey(namespaceID string, name string, taskType enumspb.TaskQueueType) *PhysicalTaskQueueKey {
	return UnversionedQueueKey(newTestTaskQueue(namespaceID, name, taskType).RootPartition())
}

func newRootPartition(namespaceID string, name string, taskType enumspb.TaskQueueType) *tqid.NormalPartition {
	return newTestTaskQueue(namespaceID, name, taskType).RootPartition()
}

func newTestTaskQueue(namespaceID string, name string, taskType enumspb.TaskQueueType) *tqid.TaskQueue {
	result, err := tqid.NewTaskQueueFamily(namespaceID, name)
	if err != nil {
		panic(fmt.Sprintf("newTaskQueueID failed with error %v", err))
	}
	return result.TaskQueue(taskType)
}

type testQueueData struct {
	sync.Mutex
	rangeID  int64
	info     *persistencespb.TaskQueueInfo
	tasks    treemap.Map
	userData *persistencespb.VersionedTaskQueueUserData

	testQueuePersistenceStats
}

type testQueuePersistenceStats struct {
	createTaskCount      int
	createTaskBatchCount int
	getTasksCount        int
	getTaskQueueCount    int
	getUserDataCount     int
	createCount          int
	updateCount          int
}

func newTestQueueData() *testQueueData {
	return &testQueueData{tasks: *newFairLevelTreeMap()}
}

func (q *testQueueData) String() string {
	var out strings.Builder
	q.Lock()
	defer q.Unlock()
	fmt.Fprintf(&out, "<task queue ")
	fmt.Fprintf(&out, "rangeID: %d ", q.rangeID)
	fmt.Fprintf(&out, "info: %s ", q.info.String())
	fmt.Fprintf(&out, "tasks: %d>", q.tasks.Size())
	return out.String()
}

func (q *testQueueData) RangeID() int64 {
	q.Lock()
	defer q.Unlock()
	return q.rangeID
}

func (q *testQueueData) persistenceStats() testQueuePersistenceStats {
	q.Lock()
	defer q.Unlock()
	return q.testQueuePersistenceStats
}

func (m *testTaskManager) CreateTaskQueue(
	ctx context.Context,
	request *persistence.CreateTaskQueueRequest,
) (*persistence.CreateTaskQueueResponse, error) {
	tli := request.TaskQueueInfo
	tlm := m.getQueueData(tli.Name, tli.NamespaceId, tli.TaskType)

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	m.delay()
	defer m.delay()

	tlm.Lock()
	defer tlm.Unlock()

	tlm.createCount++

	if tlm.rangeID != 0 {
		return nil, &persistence.ConditionFailedError{
			Msg: fmt.Sprintf("Failed to create task queue: name=%v, type=%v", tli.Name, tli.TaskType),
		}
	}
	tlm.rangeID = request.RangeID
	tlm.info = common.CloneProto(tli)
	return &persistence.CreateTaskQueueResponse{}, nil
}

func (m *testTaskManager) UpdateTaskQueue(
	ctx context.Context,
	request *persistence.UpdateTaskQueueRequest,
) (*persistence.UpdateTaskQueueResponse, error) {
	tli := request.TaskQueueInfo
	tlm := m.getQueueData(tli.Name, tli.NamespaceId, tli.TaskType)

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	m.delay()
	defer m.delay()

	tlm.Lock()
	defer tlm.Unlock()

	tlm.updateCount++

	if m.fault("UpdateTaskQueue", "Internal") {
		return nil, serviceerror.NewInternal("Fake Internal")
	}
	if tlm.rangeID != request.PrevRangeID {
		return nil, &persistence.ConditionFailedError{
			Msg: fmt.Sprintf("Failed to update task queue: name=%v, type=%v", tli.Name, tli.TaskType),
		}
	}
	tlm.rangeID = request.RangeID
	tlm.info = common.CloneProto(tli)
	return &persistence.UpdateTaskQueueResponse{}, nil
}

func (m *testTaskManager) GetTaskQueue(
	ctx context.Context,
	request *persistence.GetTaskQueueRequest,
) (*persistence.GetTaskQueueResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	tlm := m.getQueueData(request.TaskQueue, request.NamespaceID, request.TaskType)
	tlm.Lock()
	defer tlm.Unlock()
	tlm.getTaskQueueCount++

	if tlm.rangeID == 0 {
		return nil, serviceerror.NewNotFound("task queue not found")
	}
	return &persistence.GetTaskQueueResponse{
		RangeID:       tlm.rangeID,
		TaskQueueInfo: common.CloneProto(tlm.info),
	}, nil
}

// getTaskCountAbove returns the number of tasks in a task queue above the given level.
func (m *testTaskManager) getTaskCountAbove(q *PhysicalTaskQueueKey, level fairLevel) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	count := 0
	for _, k := range tlm.tasks.Keys() {
		if level.less(k.(fairLevel)) {
			count++
		}
	}
	return count
}

func (m *testTaskManager) CompleteTasksLessThan(
	ctx context.Context,
	request *persistence.CompleteTasksLessThanRequest,
) (int, error) {
	if m.fairness && request.ExclusiveMaxPass < 1 {
		return 0, serviceerror.NewInternal("invalid CompleteTasksLessThan request on fair queue")
	} else if !m.fairness && (request.ExclusiveMaxPass != 0 || request.ConditionRangeID != 0) {
		return 0, serviceerror.NewInternal("invalid CompleteTasksLessThan request on queue")
	}

	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	m.delay()
	defer m.delay()

	tlm := m.getQueueData(request.TaskQueueName, request.NamespaceID, request.TaskType)
	tlm.Lock()
	defer tlm.Unlock()
	if request.ConditionRangeID != 0 && tlm.rangeID != request.ConditionRangeID {
		return 0, &persistence.ConditionFailedError{
			Msg: fmt.Sprintf("CompleteTasksLessThan failed, range id mismatch. rangeID: %v, db rangeID: %v",
				request.ConditionRangeID, tlm.rangeID),
		}
	}
	keys := tlm.tasks.Keys()
	for _, key := range keys {
		level := key.(fairLevel)
		if m.fairness {
			if level.less(fairLevel{pass: request.ExclusiveMaxPass, id: request.ExclusiveMaxTaskID}) {
				tlm.tasks.Remove(level)
			}
		} else {
			if level.id < request.ExclusiveMaxTaskID {
				tlm.tasks.Remove(level)
			}
		}
	}
	return persistence.UnknownNumRowsAffected, nil
}

func (m *testTaskManager) ListTaskQueue(
	_ context.Context,
	_ *persistence.ListTaskQueueRequest,
) (*persistence.ListTaskQueueResponse, error) {
	return nil, fmt.Errorf("unsupported operation")
}

func (m *testTaskManager) DeleteTaskQueue(
	_ context.Context,
	request *persistence.DeleteTaskQueueRequest,
) error {
	m.Lock()
	defer m.Unlock()
	key := dbTaskQueueKey{persistenceName: request.TaskQueue.TaskQueueName, namespaceID: request.TaskQueue.NamespaceID, taskType: request.TaskQueue.TaskQueueType}
	delete(m.queues, key)
	return nil
}

func (m *testTaskManager) delay() {
	if m.delayInjection > 0 && rand.Int31n(128) >= 13 {
		time.Sleep(time.Duration(rand.Float32() * float32(m.delayInjection))) // nolint:forbidigo
	}
}

// all calls to addFault should be done before starting to call methods on testTaskManager
func (m *testTaskManager) addFault(method, err string, fraction float32) {
	if m.faultInjection == nil {
		m.faultInjection = make(map[string]float32)
	}
	m.faultInjection[method+":"+err] = fraction
}

func (m *testTaskManager) fault(method, err string) bool {
	return rand.Float32() < m.faultInjection[method+":"+err]
}

func (m *testTaskManager) CreateTasks(
	ctx context.Context,
	request *persistence.CreateTasksRequest,
) (*persistence.CreateTasksResponse, error) {
	namespaceID := request.TaskQueueInfo.Data.GetNamespaceId()
	taskQueue := request.TaskQueueInfo.Data.Name
	taskType := request.TaskQueueInfo.Data.TaskType
	rangeID := request.TaskQueueInfo.RangeID

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	m.delay()
	defer m.delay()

	if m.fault("CreateTasks", "ConditionFailed") {
		return nil, &persistence.ConditionFailedError{Msg: "Fake ConditionFailedError"}
	} else if m.fault("CreateTasks", "Unavailable") {
		return nil, serviceerror.NewUnavailable("Fake Unavailable")
	} else if m.fault("CreateTasks", "PersistenceLimit") {
		return nil, persistence.ErrPersistenceNamespaceShardLimitExceeded
	} else if m.fault("CreateTasks", "ConcurrentLimit") {
		return nil, &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: "Fake concurrent request limit exceeded",
		}
	}

	tlm := m.getQueueData(taskQueue, namespaceID, taskType)
	tlm.Lock()
	defer tlm.Unlock()

	if tlm.rangeID != rangeID {
		m.logger.Debug("testTaskManager.CreateTask ConditionFailedError",
			tag.ShardRangeID(rangeID), tag.ShardRangeID(tlm.rangeID))
		return nil, &persistence.ConditionFailedError{
			Msg: fmt.Sprintf("CreateTask failed, range id mismatch. TaskQueue: %v, taskQueueType: %v, rangeID: %v, db rangeID: %v",
				taskQueue, taskType, rangeID, tlm.rangeID),
		}
	}

	// First validate the entire batch
	for _, task := range request.Tasks {
		level := fairLevelFromAllocatedTask(task)
		m.logger.Debug("testTaskManager.CreateTask", tag.ShardRangeID(rangeID), tag.TaskKey(level), tag.Value(task.Data))

		if task.GetTaskId() <= 0 {
			panic(fmt.Errorf("invalid taskID=%v", task.GetTaskId()))
		}
		if m.fairness && task.TaskPass == 0 {
			return nil, serviceerror.NewInternal("invalid fair queue task missing pass number")
		} else if !m.fairness && task.TaskPass != 0 {
			return nil, serviceerror.NewInternal("invalid non-fair queue task with pass number")
		}

		if _, ok := tlm.tasks.Get(level); ok {
			panic(fmt.Sprintf("Duplicated TaskID %v", level))
		}
	}

	// Then insert all tasks if no errors
	for _, task := range request.Tasks {
		tlm.tasks.Put(fairLevelFromAllocatedTask(task), common.CloneProto(task))
		tlm.createTaskCount++
	}
	tlm.createTaskBatchCount++

	resp := &persistence.CreateTasksResponse{}
	if request.UpdateMetadata {
		tlm.info = common.CloneProto(request.TaskQueueInfo.Data)
		resp.UpdatedMetadata = true
	}
	return resp, nil
}

func (m *testTaskManager) GetTasks(
	ctx context.Context,
	request *persistence.GetTasksRequest,
) (*persistence.GetTasksResponse, error) {
	m.logger.Debug("testTaskManager.GetTasks", tag.Value(request))

	if m.fairness && (request.InclusiveMinPass < 1 || request.ExclusiveMaxTaskID != math.MaxInt64) {
		return nil, serviceerror.NewInternal("invalid GetTasks request on fair queue")
	} else if !m.fairness && request.InclusiveMinPass != 0 {
		return nil, serviceerror.NewInternal("invalid GetTasks request on queue")
	}

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	m.delay()
	defer m.delay()

	if m.fault("GetTasks", "Unavailable") {
		return nil, serviceerror.NewUnavailablef("GetTasks operation failed")
	}

	tlm := m.getQueueData(request.TaskQueue, request.NamespaceID, request.TaskType)
	tlm.Lock()
	defer tlm.Unlock()
	var tasks []*persistencespb.AllocatedTaskInfo

	it := tlm.tasks.Iterator()
	for it.Next() && len(tasks) < request.PageSize {
		level := it.Key().(fairLevel)
		if m.fairness {
			if level.less(fairLevel{pass: request.InclusiveMinPass, id: request.InclusiveMinTaskID}) {
				continue
			}
		} else {
			if level.id < request.InclusiveMinTaskID {
				continue
			}
			if level.id >= request.ExclusiveMaxTaskID {
				break
			}
		}
		tasks = append(tasks, it.Value().(*persistencespb.AllocatedTaskInfo))
	}
	tlm.getTasksCount++
	return &persistence.GetTasksResponse{Tasks: tasks}, nil
}

// getTaskCount returns number of tasks in a task queue
func (m *testTaskManager) getTaskCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.tasks.Size()
}

// getCreateTaskCount returns how many tasks were added
func (m *testTaskManager) getCreateTaskCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.createTaskCount
}

// getCreateTaskBatchCount returns how many times CreateTask was called
func (m *testTaskManager) getCreateTaskBatchCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.createTaskBatchCount
}

// getGetTasksCount returns how many times GetTasks was called
func (m *testTaskManager) getGetTasksCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.getTasksCount
}

// getGetUserDataCount returns how many times GetUserData was called
func (m *testTaskManager) getGetUserDataCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.getUserDataCount
}

// getUpdateCount returns how many times UpdateTaskQueue was called
func (m *testTaskManager) getUpdateCount(q *PhysicalTaskQueueKey) int {
	tlm := m.getQueueDataByKey(q)
	tlm.Lock()
	defer tlm.Unlock()
	return tlm.updateCount
}

func (m *testTaskManager) String() string {
	m.Lock()
	defer m.Unlock()
	var out strings.Builder
	fmt.Fprintf(&out, "testTaskManager: %d queues:\n", len(m.queues))
	for k, q := range m.queues {
		fmt.Fprintf(&out, "  %s %s: %s\n", k.persistenceName, k.taskType, q)
	}
	return out.String()
}

// GetTaskQueueData implements persistence.TaskManager
func (m *testTaskManager) GetTaskQueueUserData(_ context.Context, request *persistence.GetTaskQueueUserDataRequest) (*persistence.GetTaskQueueUserDataResponse, error) {
	if m.fairness {
		panic("userdata calls should not to go fair task manager")
	}
	tlm := m.getQueueData(request.TaskQueue, request.NamespaceID, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	tlm.Lock()
	defer tlm.Unlock()
	tlm.getUserDataCount++
	return &persistence.GetTaskQueueUserDataResponse{
		UserData: tlm.userData,
	}, nil
}

// UpdateTaskQueueUserData implements persistence.TaskManager
func (m *testTaskManager) UpdateTaskQueueUserData(_ context.Context, request *persistence.UpdateTaskQueueUserDataRequest) error {
	if m.fairness {
		panic("userdata calls should not to go fair task manager")
	}
	for tq, update := range request.Updates {
		tlm := m.getQueueData(tq, request.NamespaceID, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		tlm.Lock()
		newData := common.CloneProto(update.UserData)
		newData.Version++
		tlm.userData = newData
		tlm.Unlock()
	}
	return nil
}

// ListTaskQueueUserDataEntries implements persistence.TaskManager
func (*testTaskManager) ListTaskQueueUserDataEntries(context.Context, *persistence.ListTaskQueueUserDataEntriesRequest) (*persistence.ListTaskQueueUserDataEntriesResponse, error) {
	// No need to implement this for unit tests
	panic("unimplemented")
}

// GetTaskQueuesByBuildId implements persistence.TaskManager
func (*testTaskManager) GetTaskQueuesByBuildId(context.Context, *persistence.GetTaskQueuesByBuildIdRequest) ([]string, error) {
	// No need to implement this for unit tests
	panic("unimplemented")
}

// CountTaskQueuesByBuildId implements persistence.TaskManager
func (*testTaskManager) CountTaskQueuesByBuildId(context.Context, *persistence.CountTaskQueuesByBuildIdRequest) (int, error) {
	// This is only used to validate that the build ID to task queue mapping is enforced (at the time of writing), report 0.
	return 0, nil
}

// TestLoggerAndMetricsForPartition_BreakdownEnabled verifies the taskqueue and partition metric
// tags for each task queue kind with the default BreakdownMetricsByTaskQueue=true.
func TestLoggerAndMetricsForPartition_BreakdownEnabled(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	ns, mockNamespaceCache := createMockNamespaceCache(controller, matchingTestNamespace)
	config := defaultTestConfig()
	e := createTestMatchingEngine(log.NewTestLogger(), controller, config, nil, mockNamespaceCache)
	captureHandler := metricstest.NewCaptureHandler()
	e.metricsHandler = captureHandler

	tests := []struct {
		name               string
		partition          tqid.Partition
		expectTQValue      string
		expectPartitionTag string
	}{
		{
			name:               "normal",
			partition:          newRootPartition(ns.ID().String(), "my-task-queue", enumspb.TASK_QUEUE_TYPE_NEXUS),
			expectTQValue:      "my-task-queue",
			expectPartitionTag: "0",
		},
		{
			name:               "worker-commands",
			partition:          newTestTaskQueue(ns.ID().String(), "/temporal-sys/worker-commands/ns/key", enumspb.TASK_QUEUE_TYPE_NEXUS).WorkerCommandsPartition(),
			expectTQValue:      "/temporal-sys/worker-commands/ns/key",
			expectPartitionTag: "__worker_commands__",
		},
		{
			name:               "sticky",
			partition:          newTestTaskQueue(ns.ID().String(), "my-task-queue", enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(uuid.NewString()),
			expectTQValue:      "my-task-queue",
			expectPartitionTag: "__sticky__",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			capture := captureHandler.StartCapture()
			tqConfig := newTaskQueueConfig(tc.partition.TaskQueue(), config, matchingTestNamespace)
			_, _, handler := e.loggerAndMetricsForPartition(ns, tc.partition, tqConfig)
			metrics.PollSuccessPerTaskQueueCounter.With(handler).Record(1)
			snap := capture.Snapshot()
			captureHandler.StopCapture(capture)
			recordings := snap["poll_success"]
			require.NotEmpty(t, recordings, "expected poll_success metric to be recorded")
			found := false
			for _, rec := range recordings {
				if rec.Tags["taskqueue"] == tc.expectTQValue && rec.Tags["partition"] == tc.expectPartitionTag {
					found = true
				}
			}
			require.True(t, found, "expected taskqueue=%q partition=%q, got: %v", tc.expectTQValue, tc.expectPartitionTag, recordings)
		})
	}
}

// TestLoggerAndMetricsForPartition_BreakdownDisabled verifies the taskqueue and partition metric
// tags for each task queue kind with BreakdownMetricsByTaskQueue=false.
func TestLoggerAndMetricsForPartition_BreakdownDisabled(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	ns, mockNamespaceCache := createMockNamespaceCache(controller, matchingTestNamespace)
	dc := dynamicconfig.StaticClient{
		dynamicconfig.MetricsBreakdownByTaskQueue.Key(): false,
	}
	config := NewConfig(dynamicconfig.NewCollection(dc, log.NewNoopLogger()))
	config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(100 * time.Millisecond)
	e := createTestMatchingEngine(log.NewTestLogger(), controller, config, nil, mockNamespaceCache)
	captureHandler := metricstest.NewCaptureHandler()
	e.metricsHandler = captureHandler

	tests := []struct {
		name               string
		partition          tqid.Partition
		expectTQValue      string
		expectPartitionTag string
	}{
		{
			name:               "normal",
			partition:          newRootPartition(ns.ID().String(), "my-task-queue", enumspb.TASK_QUEUE_TYPE_NEXUS),
			expectTQValue:      "__omitted__",
			expectPartitionTag: "0",
		},
		{
			name:               "sticky",
			partition:          newTestTaskQueue(ns.ID().String(), "my-task-queue", enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(uuid.NewString()),
			expectTQValue:      "__omitted__",
			expectPartitionTag: "__sticky__",
		},
		{
			name:               "worker-commands",
			partition:          newTestTaskQueue(ns.ID().String(), "/temporal-sys/worker-commands/ns/key", enumspb.TASK_QUEUE_TYPE_NEXUS).WorkerCommandsPartition(),
			expectTQValue:      "__omitted__",
			expectPartitionTag: "__worker_commands__",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			capture := captureHandler.StartCapture()
			tqConfig := newTaskQueueConfig(tc.partition.TaskQueue(), config, matchingTestNamespace)
			_, _, handler := e.loggerAndMetricsForPartition(ns, tc.partition, tqConfig)
			metrics.PollSuccessPerTaskQueueCounter.With(handler).Record(1)
			snap := capture.Snapshot()
			captureHandler.StopCapture(capture)
			recordings := snap["poll_success"]
			require.NotEmpty(t, recordings, "expected poll_success metric to be recorded")
			found := false
			for _, rec := range recordings {
				if rec.Tags["taskqueue"] == tc.expectTQValue && rec.Tags["partition"] == tc.expectPartitionTag {
					found = true
				}
			}
			require.True(t, found, "expected taskqueue=%q partition=%q, got: %v", tc.expectTQValue, tc.expectPartitionTag, recordings)
		})
	}
}

func TestConvertPollWorkflowTaskQueueResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                            string
		inputResp                       *matchingservice.PollWorkflowTaskQueueResponse
		expectHistory                   bool
		expectSearchAttributeProcessing bool
	}{
		{
			name:      "nil response returns nil",
			inputResp: nil,
		},
		{
			name: "response with History field only",
			// History field means it's already processed by history service
			inputResp: &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken: []byte("token"),
				History: &historypb.History{
					Events: []*historypb.HistoryEvent{
						{
							EventId:   1,
							EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
							Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
								WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
									SearchAttributes: &commonpb.SearchAttributes{
										IndexedFields: map[string]*commonpb.Payload{
											"CustomKeywordField": {Data: []byte("test")},
										},
									},
								},
							},
						},
					},
				},
			},
			expectHistory:                   true,
			expectSearchAttributeProcessing: false, // History field = already processed
		},
		{
			name: "response with RawHistory field only",
			// RawHistory field means it came from raw bytes and needs processing
			inputResp: &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken: []byte("token"),
				RawHistory: &historypb.History{
					Events: []*historypb.HistoryEvent{
						{
							EventId:   1,
							EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
							Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
								WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
									SearchAttributes: &commonpb.SearchAttributes{
										IndexedFields: map[string]*commonpb.Payload{
											"CustomKeywordField": {Data: []byte("test")},
										},
									},
								},
							},
						},
					},
				},
			},
			expectHistory:                   true,
			expectSearchAttributeProcessing: true, // RawHistory field = needs processing
		},
		{
			name: "response with both History and RawHistory - History takes precedence",
			// When both are present, History takes precedence and it's already processed
			inputResp: &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken: []byte("token"),
				History: &historypb.History{
					Events: []*historypb.HistoryEvent{
						{
							EventId:   1,
							EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
							Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
								WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
									SearchAttributes: &commonpb.SearchAttributes{
										IndexedFields: map[string]*commonpb.Payload{
											"CustomKeywordField": {Data: []byte("test")},
										},
									},
								},
							},
						},
					},
				},
				RawHistory: &historypb.History{
					Events: []*historypb.HistoryEvent{
						{EventId: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED},
					},
				},
			},
			expectHistory:                   true,
			expectSearchAttributeProcessing: false, // History field takes precedence = already processed
		},
		{
			name: "response with no history",
			inputResp: &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken: []byte("token"),
			},
			expectHistory:                   false,
			expectSearchAttributeProcessing: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockSAProvider := searchattribute.NewMockProvider(ctrl)
			mockSAMapperProvider := searchattribute.NewMockMapperProvider(ctrl)
			mockVisibilityManager := manager.NewMockVisibilityManager(ctrl)

			engine := &matchingEngineImpl{
				config:            defaultTestConfig(),
				saProvider:        mockSAProvider,
				saMapperProvider:  mockSAMapperProvider,
				visibilityManager: mockVisibilityManager,
			}

			// Set up expectations for search attribute processing.
			// Using Times(1) to verify ProcessOutgoingSearchAttributes is actually called.
			if tc.expectSearchAttributeProcessing && tc.inputResp != nil {
				mockVisibilityManager.EXPECT().GetIndexName().Return("test-index").Times(1)
				mockSAProvider.EXPECT().GetSearchAttributes("test-index", false).Return(searchattribute.NameTypeMap{}, nil).Times(1)
				mockSAMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).Times(1)
			}

			result, err := engine.convertPollWorkflowTaskQueueResponse(tc.inputResp, "test-namespace")
			require.NoError(t, err)

			if tc.inputResp == nil {
				assert.Nil(t, result)
				return
			}

			require.NotNil(t, result)
			assert.Equal(t, tc.inputResp.TaskToken, result.TaskToken)

			if tc.expectHistory {
				assert.NotNil(t, result.History)
				// When both History and RawHistory are present, History takes precedence
				if tc.inputResp.History != nil {
					assert.Equal(t, tc.inputResp.History.Events[0].EventId, result.History.Events[0].EventId)
				} else if tc.inputResp.RawHistory != nil {
					assert.Equal(t, tc.inputResp.RawHistory.Events[0].EventId, result.History.Events[0].EventId)
				}
			} else {
				assert.Nil(t, result.History)
			}
		})
	}
}

func TestConvertPollWorkflowTaskQueueResponse_FieldMapping(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSAProvider := searchattribute.NewMockProvider(ctrl)
	mockSAMapperProvider := searchattribute.NewMockMapperProvider(ctrl)
	mockVisibilityManager := manager.NewMockVisibilityManager(ctrl)

	engine := &matchingEngineImpl{
		config:            defaultTestConfig(),
		saProvider:        mockSAProvider,
		saMapperProvider:  mockSAMapperProvider,
		visibilityManager: mockVisibilityManager,
	}

	inputResp := &matchingservice.PollWorkflowTaskQueueResponse{
		TaskToken: []byte("token"),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "wf-id",
			RunId:      "run-id",
		},
		WorkflowType: &commonpb.WorkflowType{
			Name: "test-workflow",
		},
		PreviousStartedEventId: 5,
		StartedEventId:         10,
		Attempt:                2,
		NextEventId:            15,
		BacklogCountHint:       100,
		StickyExecutionEnabled: true,
		Query: &querypb.WorkflowQuery{
			QueryType: "test-query",
		},
		BranchToken:   []byte("branch-token"),
		NextPageToken: []byte("next-page-token"),
		History: &historypb.History{
			Events: []*historypb.HistoryEvent{
				{EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
			},
		},
	}

	result, err := engine.convertPollWorkflowTaskQueueResponse(inputResp, "test-namespace")
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify all fields are correctly mapped
	assert.Equal(t, inputResp.TaskToken, result.TaskToken)
	assert.Equal(t, inputResp.WorkflowExecution.WorkflowId, result.WorkflowExecution.WorkflowId)
	assert.Equal(t, inputResp.WorkflowExecution.RunId, result.WorkflowExecution.RunId)
	assert.Equal(t, inputResp.WorkflowType.Name, result.WorkflowType.Name)
	assert.Equal(t, inputResp.PreviousStartedEventId, result.PreviousStartedEventId)
	assert.Equal(t, inputResp.StartedEventId, result.StartedEventId)
	assert.Equal(t, inputResp.Attempt, result.Attempt)
	assert.Equal(t, inputResp.NextEventId, result.NextEventId)
	assert.Equal(t, inputResp.BacklogCountHint, result.BacklogCountHint)
	assert.Equal(t, inputResp.StickyExecutionEnabled, result.StickyExecutionEnabled)
	assert.Equal(t, inputResp.Query.QueryType, result.Query.QueryType)
	assert.Equal(t, inputResp.BranchToken, result.BranchToken)
	assert.Equal(t, inputResp.NextPageToken, result.NextPageToken)
	assert.Equal(t, inputResp.History.Events[0].EventId, result.History.Events[0].EventId)
}

func TestGetHistoryForQueryTask(t *testing.T) {
	t.Parallel()

	nsID := namespace.ID("test-namespace-id")
	nsName := namespace.Name("test-namespace")
	workflowID := "test-workflow-id"
	runID := "test-run-id"

	tests := []struct {
		name                string
		isStickyEnabled     bool
		setupMocks          func(*historyservicemock.MockHistoryServiceClient, *namespace.MockRegistry)
		expectHistory       bool
		expectNextPageToken bool
		expectError         bool
	}{
		{
			name:            "sticky enabled returns empty history",
			isStickyEnabled: true,
			setupMocks:      func(_ *historyservicemock.MockHistoryServiceClient, _ *namespace.MockRegistry) {},
			expectHistory:   true, // empty history
		},
		{
			name:            "non-sticky uses GetWorkflowExecutionHistory",
			isStickyEnabled: false,
			setupMocks: func(mockHistoryClient *historyservicemock.MockHistoryServiceClient, mockNsRegistry *namespace.MockRegistry) {
				mockNsRegistry.EXPECT().GetNamespaceName(nsID).Return(nsName, nil).Times(1)
				mockHistoryClient.EXPECT().GetWorkflowExecutionHistory(gomock.Any(), gomock.Any()).Return(
					&historyservice.GetWorkflowExecutionHistoryResponse{
						Response: &workflowservice.GetWorkflowExecutionHistoryResponse{
							History: &historypb.History{
								Events: []*historypb.HistoryEvent{
									{EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
								},
							},
							NextPageToken: []byte("next-token"),
						},
					}, nil).Times(1)
			},
			expectHistory:       true,
			expectNextPageToken: true,
		},
		{
			name:            "GetWorkflowExecutionHistory error is propagated",
			isStickyEnabled: false,
			setupMocks: func(mockHistoryClient *historyservicemock.MockHistoryServiceClient, _ *namespace.MockRegistry) {
				mockHistoryClient.EXPECT().GetWorkflowExecutionHistory(gomock.Any(), gomock.Any()).Return(
					nil, errors.New("history service error")).Times(1)
			},
			expectError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockHistoryClient := historyservicemock.NewMockHistoryServiceClient(ctrl)
			mockNsRegistry := namespace.NewMockRegistry(ctrl)
			mockSAProvider := searchattribute.NewMockProvider(ctrl)
			mockSAMapperProvider := searchattribute.NewMockMapperProvider(ctrl)
			mockVisibilityManager := manager.NewMockVisibilityManager(ctrl)

			config := defaultTestConfig()

			// Set up mock expectations for ProcessInternalRawHistory
			if !tc.isStickyEnabled && !tc.expectError {
				mockVisibilityManager.EXPECT().GetIndexName().Return("test-index").AnyTimes()
				mockSAProvider.EXPECT().GetSearchAttributes("test-index", false).Return(searchattribute.NameTypeMap{}, nil).AnyTimes()
				mockSAMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()
			}

			engine := &matchingEngineImpl{
				config:            config,
				historyClient:     mockHistoryClient,
				namespaceRegistry: mockNsRegistry,
				saProvider:        mockSAProvider,
				saMapperProvider:  mockSAMapperProvider,
				visibilityManager: mockVisibilityManager,
				logger:            log.NewNoopLogger(),
			}

			tc.setupMocks(mockHistoryClient, mockNsRegistry)

			// Create a mock task
			task := &internalTask{
				namespace: nsName,
				event: &genericTaskInfo{
					AllocatedTaskInfo: &persistencespb.AllocatedTaskInfo{
						Data: &persistencespb.TaskInfo{
							NamespaceId: nsID.String(),
							WorkflowId:  workflowID,
							RunId:       runID,
						},
					},
				},
			}

			hist, nextPageToken, err := engine.getHistoryForQueryTask(
				context.Background(),
				nsID,
				task,
				tc.isStickyEnabled,
			)

			if tc.expectError {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)

			if tc.isStickyEnabled {
				assert.NotNil(t, hist)
				assert.Empty(t, hist.Events)
				assert.Nil(t, nextPageToken)
				return
			}

			if tc.expectHistory {
				assert.NotNil(t, hist)
			}

			if tc.expectNextPageToken {
				assert.NotNil(t, nextPageToken)
			}
		})
	}
}

func validateTimeRange(t time.Time, expectedDuration time.Duration) bool {
	currentTime := time.Now().UTC()
	diff := time.Duration(currentTime.UnixNano() - t.UnixNano())
	if diff > expectedDuration {
		fmt.Printf("Current time: %v, Application time: %v, Difference: %v \n", currentTime, t, diff)
		return false
	}
	return true
}

func defaultTestConfig() *Config {
	config := NewConfig(dynamicconfig.NewNoopCollection())
	config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(100 * time.Millisecond)
	config.MaxTaskDeleteBatchSize = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(1)
	// Always update metadata on append in tests so backlog count assertions are exact.
	config.MetadataUpdateOnAppendInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(0)
	config.UseSignalsV2ForPollerScaling = dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(false)
	config.PollerScalingTaskAddToDispatchRatio = dynamicconfig.GetFloatPropertyFnFilteredByTaskQueue(1.2)
	config.PollerScalingWaitTime = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(time.Second)
	config.EnablePollerScalingDecisionMetrics = dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(false)
	return config
}

type (
	dynamicRateBurstWrapper struct {
		quotas.MutableRateBurst
		*quotas.RateLimiterImpl
	}
)

func (d *dynamicRateBurstWrapper) SetRPS(rps float64) {
	d.MutableRateBurst.SetRPS(rps)
	d.RateLimiterImpl.SetRPS(rps)
}

func (d *dynamicRateBurstWrapper) SetBurst(burst int) {
	d.MutableRateBurst.SetBurst(burst)
	d.RateLimiterImpl.SetBurst(burst)
}

func (d *dynamicRateBurstWrapper) Rate() float64 {
	return d.RateLimiterImpl.Rate()
}

func (d *dynamicRateBurstWrapper) Burst() int {
	return d.RateLimiterImpl.Burst()
}

func useFairness(config *Config) {
	config.EnableFairnessSub = staticTrueChange
}

func staticTrueChange(_, _ string, _ enumspb.TaskQueueType, _ func(dynamicconfig.GradualChange[bool])) (dynamicconfig.GradualChange[bool], func()) {
	return dynamicconfig.StaticGradualChange(true), func() {}
}

func TestCancelOutstandingWorkerPolls(t *testing.T) {
	t.Parallel()

	t.Run("unknown worker key succeeds", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil)
		engine := &matchingEngineImpl{
			config:                defaultTestConfig(),
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "/_sys/test-queue/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "unknown-worker",
			})

		require.NoError(t, err)
		require.Equal(t, int32(0), resp.CancelledCount)
	})

	t.Run("cancels all polls for worker", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil)
		engine := &matchingEngineImpl{
			config:                defaultTestConfig(),
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		workerKey := "test-worker"
		cancelledCount := 0

		// Set up 3 pollers for this worker
		engine.workerInstancePollers.Add(workerKey, "poller-0", func() { cancelledCount++ })
		engine.workerInstancePollers.Add(workerKey, "poller-1", func() { cancelledCount++ })
		engine.workerInstancePollers.Add(workerKey, "poller-2", func() { cancelledCount++ })

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "/_sys/test-queue/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: workerKey,
			})

		require.NoError(t, err)
		require.Equal(t, int32(3), resp.CancelledCount)
		require.Equal(t, 3, cancelledCount)
	})

	t.Run("does not affect other workers", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil)
		worker1Cancelled := false
		worker2Cancelled := false
		engine := &matchingEngineImpl{
			config:                defaultTestConfig(),
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		// Set up pollers for worker1 and worker2
		engine.workerInstancePollers.Add("worker-1", "poller-1", func() { worker1Cancelled = true })
		engine.workerInstancePollers.Add("worker-2", "poller-2", func() { worker2Cancelled = true })

		// Cancel worker1's polls only
		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "/_sys/test-queue/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-1",
			})

		require.NoError(t, err)
		require.Equal(t, int32(1), resp.CancelledCount)
		require.True(t, worker1Cancelled)
		require.False(t, worker2Cancelled)
	})

	t.Run("cancels forwarded polls with same pollerID on different partitions", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil)
		engine := &matchingEngineImpl{
			config:                defaultTestConfig(),
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		workerKey := "test-worker"
		pollerID := "same-poller-id"
		childCancelled := false
		parentCancelled := false

		// Simulate forwarding: same pollerID registered on child and parent partitions.
		// The key includes partition name to prevent parent from overwriting child.
		engine.workerInstancePollers.Add(workerKey, "/_sys/test-queue/1:"+pollerID, func() { childCancelled = true })
		engine.workerInstancePollers.Add(workerKey, "test-queue:"+pollerID, func() { parentCancelled = true })

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "/_sys/test-queue/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: workerKey,
			})

		require.NoError(t, err)
		require.Equal(t, int32(2), resp.CancelledCount)
		require.True(t, childCancelled, "child partition poll should be cancelled")
		require.True(t, parentCancelled, "parent partition poll should be cancelled")
	})

	t.Run("adds worker to shutdown cache", func(t *testing.T) {
		// Exercises the matching fan-out path (flag=true, root partition).
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		nsName := namespace.Name("test-namespace")
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(nsName, nil)
		mockHostInfoProvider := membership.NewMockHostInfoProvider(ctrl)
		mockHostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("self-host")).AnyTimes()

		config := defaultTestConfig()
		config.EnableMatchingFanOutForPollCancellation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
		config.NumTaskqueueReadPartitions = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(1)

		rootPartition := tqid.UnsafeTaskQueueFamily("test-namespace-id", "test-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0)
		mockPM := NewMocktaskQueuePartitionManager(ctrl)
		mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
		mockPM.EXPECT().GetConfig().Return(newTaskQueueConfig(rootPartition.TaskQueue(), config, nsName))
		mockPM.EXPECT().RemovePoller(gomock.Any()).AnyTimes()
		mockUDM := NewMockuserDataManager(ctrl)
		mockUDM.EXPECT().PartitionScale().Return(nil)
		mockPM.EXPECT().GetUserDataManager().Return(mockUDM)

		mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		rawClient := &routingMatchingClient{
			MockMatchingServiceClient: mockMatchingClient,
			routeFn: func(p tqid.Partition) (string, error) {
				return "self-host", nil
			},
		}

		engine := &matchingEngineImpl{
			config:                config,
			namespaceRegistry:     mockNsRegistry,
			matchingRawClient:     rawClient,
			hostInfoProvider:      mockHostInfoProvider,
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
			partitions:            map[tqid.PartitionKey]taskQueuePartitionManager{rootPartition.Key(): mockPM},
		}

		workerKey := "test-worker"

		_, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: workerKey,
			})

		require.NoError(t, err)
		require.NotNil(t, engine.shutdownWorkers.Get(workerKey), "worker should be in shutdown cache")
	})

	t.Run("fan-out: loads the root and refuses a late poll on a remote host", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ns, registry := createMockNamespaceCache(ctrl, matchingTestNamespace)

		config := defaultTestConfig()
		config.NumTaskqueueReadPartitions = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(2)
		rawClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		rawClient.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).
			Return(&matchingservice.GetTaskQueueUserDataResponse{}, nil).AnyTimes()
		rawClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any()).
			Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()
		rootEngine := createTestMatchingEngine(log.NewNoopLogger(), ctrl, config, &routingMatchingClient{
			MockMatchingServiceClient: rawClient,
			routeFn: func(partition tqid.Partition) (string, error) {
				if partition.IsRoot() {
					return "self", nil
				}
				return "child-host", nil
			},
		}, registry)
		rootEngine.shutdownWorkers = cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL})
		rootEngine.Start()
		t.Cleanup(rootEngine.Stop)

		taskQueue := testvars.New(t).TaskQueue()
		taskType := enumspb.TASK_QUEUE_TYPE_NEXUS
		tq := tqid.UnsafeTaskQueueFamily(ns.ID().String(), taskQueue.GetName()).TaskQueue(taskType)
		child := tq.NormalPartition(1)
		childPM := NewMocktaskQueuePartitionManager(ctrl)
		childPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil)
		childPM.EXPECT().LongPollExpirationInterval().Return(time.Minute)
		childEngine := &matchingEngineImpl{
			namespaceRegistry:     registry,
			logger:                log.NewNoopLogger(),
			timeSource:            clock.NewRealTimeSource(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
			partitions:            map[tqid.PartitionKey]taskQueuePartitionManager{child.Key(): childPM},
		}

		rawClient.EXPECT().CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				return childEngine.CancelOutstandingWorkerPollsPartition(ctx, req)
			})

		require.Empty(t, rootEngine.getTaskQueuePartitions(1))
		workerKey := "test-worker"
		_, err := rootEngine.CancelOutstandingWorkerPolls(t.Context(), &matchingservice.CancelOutstandingWorkerPollsRequest{
			NamespaceId:       ns.ID().String(),
			TaskQueue:         taskQueue,
			TaskQueueType:     taskType,
			WorkerInstanceKey: workerKey,
		})
		require.NoError(t, err)
		rootPM, _, err := rootEngine.getTaskQueuePartitionManager(t.Context(), tq.RootPartition(), false, loadCauseOtherRead)
		require.NoError(t, err)
		require.NotNil(t, rootPM)

		resp, err := childEngine.PollNexusTaskQueue(t.Context(), &matchingservice.PollNexusTaskQueueRequest{
			NamespaceId: ns.ID().String(),
			Request: &workflowservice.PollNexusTaskQueueRequest{
				Namespace:         ns.Name().String(),
				TaskQueue:         &taskqueuepb.TaskQueue{Name: child.RpcName(), Kind: taskQueue.GetKind()},
				WorkerInstanceKey: workerKey,
			},
		}, metrics.NoopMetricsHandler)
		require.NoError(t, err)
		protorequire.ProtoEqual(t, &matchingservice.PollNexusTaskQueueResponse{}, resp)
	})

	t.Run("fan-out: records shutdown even if loading the root fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		registry := namespace.NewMockRegistry(ctrl)
		nsID := namespace.ID("test-namespace-id")
		loadErr := errors.New("could not load namespace")
		registry.EXPECT().GetNamespaceName(nsID).Return(namespace.Name("test-namespace"), nil)
		registry.EXPECT().GetNamespaceByID(nsID).Return(nil, loadErr)
		engine := &matchingEngineImpl{
			config:            defaultTestConfig(),
			namespaceRegistry: registry,
			shutdownWorkers:   cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		workerKey := "test-worker"
		_, err := engine.CancelOutstandingWorkerPolls(t.Context(), &matchingservice.CancelOutstandingWorkerPollsRequest{
			NamespaceId:       nsID.String(),
			TaskQueue:         testvars.New(t).TaskQueue(),
			TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			WorkerInstanceKey: workerKey,
		})
		require.ErrorIs(t, err, loadErr)
		require.NotNil(t, engine.shutdownWorkers.Get(workerKey))
	})

	t.Run("partition API adds worker to shutdown cache", func(t *testing.T) {
		// CancelOutstandingWorkerPollsPartition should also populate the shutdown cache
		// so that child matching hosts reject new polls from shutting-down workers.
		t.Parallel()
		engine := &matchingEngineImpl{
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		workerKey := "test-worker"
		partitionProto := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 1},
		}

		_, err := engine.CancelOutstandingWorkerPollsPartition(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsPartitionRequest{
				NamespaceId:        "test-namespace-id",
				TaskQueuePartition: partitionProto,
				Partitions:         []*taskqueuespb.TaskQueuePartition{partitionProto},
				Workers: []*matchingservice.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{{
					WorkerInstanceKey: workerKey,
				}},
			})

		require.NoError(t, err)
		require.NotNil(t, engine.shutdownWorkers.Get(workerKey), "worker should be in shutdown cache on child host")
	})

	t.Run("empty worker key does not populate shutdown cache", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil)
		engine := &matchingEngineImpl{
			config:                defaultTestConfig(),
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		_, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "/_sys/test-queue/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "",
			})

		require.NoError(t, err)
		require.Equal(t, 0, engine.shutdownWorkers.Size())
	})

	t.Run("repeated calls are idempotent", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockNsRegistry := namespace.NewMockRegistry(ctrl)
		mockNsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil).AnyTimes()
		cfg := defaultTestConfig()
		cfg.EnableMatchingFanOutForPollCancellation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
		engine := &matchingEngineImpl{
			config:                cfg,
			namespaceRegistry:     mockNsRegistry,
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		workerKey := "test-worker"
		cancelCount := 0
		engine.workerInstancePollers.Add(workerKey, "poller-1", func() { cancelCount++ })
		engine.workerInstancePollers.Add(workerKey, "poller-2", func() { cancelCount++ })

		req := &matchingservice.CancelOutstandingWorkerPollsRequest{
			WorkerInstanceKey: workerKey,
		}

		// First call cancels both pollers.
		resp1, err := engine.CancelOutstandingWorkerPolls(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, int32(2), resp1.CancelledCount)
		require.Equal(t, 2, cancelCount)

		// Second call succeeds with zero cancellations — pollers already gone.
		resp2, err := engine.CancelOutstandingWorkerPolls(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, int32(0), resp2.CancelledCount)
		require.Equal(t, 2, cancelCount, "cancel functions should not be called again")

		// Worker remains in shutdown cache after both calls.
		require.NotNil(t, engine.shutdownWorkers.Get(workerKey))
	})

	// Flat fan-out test helper: creates an engine with a mock root PM and routing client.
	// scaleInfo is returned by the mock PartitionScale(). Pass nil to simulate dynamic
	// partitioning not being active (falls back to dcPartitions).
	setupFanOutTest := func(t *testing.T, dcPartitions int, scaleInfo *taskqueuespb.PartitionScaleInfo, routeFn func(p tqid.Partition) (string, error)) (
		*matchingEngineImpl,
		*matchingservicemock.MockMatchingServiceClient,
	) {
		t.Helper()
		ctrl := gomock.NewController(t)
		t.Cleanup(ctrl.Finish)

		namespaceID := "test-namespace-id"
		nsName := namespace.Name("test-namespace")

		mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		mockNamespaceCache := namespace.NewMockRegistry(ctrl)
		mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Eq(namespace.ID(namespaceID))).Return(nsName, nil)
		mockHostInfoProvider := membership.NewMockHostInfoProvider(ctrl)
		mockHostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("self-host")).AnyTimes()

		config := defaultTestConfig()
		config.EnableMatchingFanOutForPollCancellation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
		config.NumTaskqueueReadPartitions = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(dcPartitions)

		rootPartition := tqid.UnsafeTaskQueueFamily(namespaceID, "test-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0)
		mockPM := NewMocktaskQueuePartitionManager(ctrl)
		mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
		mockPM.EXPECT().GetConfig().Return(newTaskQueueConfig(rootPartition.TaskQueue(), config, nsName)).AnyTimes()
		mockPM.EXPECT().RemovePoller(gomock.Any()).AnyTimes()
		mockUDM := NewMockuserDataManager(ctrl)
		mockUDM.EXPECT().PartitionScale().Return(scaleInfo)
		mockPM.EXPECT().GetUserDataManager().Return(mockUDM)

		var rawClient matchingservice.MatchingServiceClient
		if routeFn != nil {
			rawClient = &routingMatchingClient{
				MockMatchingServiceClient: mockMatchingClient,
				routeFn:                   routeFn,
			}
		} else {
			rawClient = mockMatchingClient
		}

		engine := &matchingEngineImpl{
			config:                config,
			namespaceRegistry:     mockNamespaceCache,
			matchingRawClient:     rawClient,
			hostInfoProvider:      mockHostInfoProvider,
			logger:                log.NewNoopLogger(),
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			partitions:            map[tqid.PartitionKey]taskQueuePartitionManager{rootPartition.Key(): mockPM},
		}

		return engine, mockMatchingClient
	}

	t.Run("fan-out: single partition handled locally", func(t *testing.T) {
		t.Parallel()
		// All partitions route to self — no RPCs expected.
		engine, _ := setupFanOutTest(t, 1, nil /* no dynamic partitioning */, func(p tqid.Partition) (string, error) {
			return "self-host", nil
		})
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		require.Equal(t, int32(1), resp.CancelledCount)
	})

	t.Run("fan-out: partitions grouped by host", func(t *testing.T) {
		// 5 partitions: 0 -> self-host (local), 1,2 -> host-a, 3,4 -> host-b.
		// Expect 2 RPCs (one per remote host), local partition processed directly.
		t.Parallel()
		routeFn := func(p tqid.Partition) (string, error) {
			rpcName := p.RpcName()
			if strings.Contains(rpcName, "/3") || strings.Contains(rpcName, "/4") {
				return "host-b", nil
			}
			if strings.Contains(rpcName, "/1") || strings.Contains(rpcName, "/2") {
				return "host-a", nil
			}
			return "self-host", nil // root partition
		}
		engine, mockMatchingClient := setupFanOutTest(t, 5, nil /* no dynamic partitioning */, routeFn)
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		rpcsByHost := map[string][]int32{}
		var mu sync.Mutex
		mockMatchingClient.EXPECT().
			CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				var ids []int32
				for _, p := range req.GetPartitions() {
					ids = append(ids, p.GetNormalPartitionId())
				}
				host, _ := routeFn(tqid.PartitionFromPartitionProto(req.GetTaskQueuePartition(), "test-namespace-id"))
				mu.Lock()
				rpcsByHost[host] = ids
				mu.Unlock()
				return &matchingservice.CancelOutstandingWorkerPollsPartitionResponse{CancelledCount: int32(len(ids))}, nil
			}).
			Times(2) // 2 remote hosts

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		// Local cancels 1 poller + host-a returns 2 + host-b returns 2 = 5 total
		require.Equal(t, int32(5), resp.CancelledCount)
		require.Len(t, rpcsByHost, 2)
		require.ElementsMatch(t, []int32{1, 2}, rpcsByHost["host-a"])
		require.ElementsMatch(t, []int32{3, 4}, rpcsByHost["host-b"])
	})

	t.Run("fan-out: remote host error does not block other hosts", func(t *testing.T) {
		// 3 partitions: 0 -> self-host, 1 -> host-a (fails), 2 -> host-b (succeeds).
		t.Parallel()
		routeFn := func(p tqid.Partition) (string, error) {
			rpcName := p.RpcName()
			if strings.Contains(rpcName, "/1") {
				return "host-a", nil
			}
			if strings.Contains(rpcName, "/2") {
				return "host-b", nil
			}
			return "self-host", nil
		}
		engine, mockMatchingClient := setupFanOutTest(t, 3, nil /* no dynamic partitioning */, routeFn)
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		mockMatchingClient.EXPECT().
			CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				partitionID := req.GetPartitions()[0].GetNormalPartitionId()
				if partitionID == 1 {
					return nil, errors.New("host unavailable")
				}
				return &matchingservice.CancelOutstandingWorkerPollsPartitionResponse{CancelledCount: 1}, nil
			}).
			Times(2)

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		// Local cancels 1 + host-a fails (0) + host-b returns 1 = 2
		require.Equal(t, int32(2), resp.CancelledCount)
	})

	t.Run("fan-out: unimplemented error from old host is handled gracefully", func(t *testing.T) {
		// Simulates a mixed-version deployment where some matching nodes don't have
		// the CancelOutstandingWorkerPollsPartition RPC. The error should be treated
		// like any other RPC failure: logged, counted as failed, no crash or cycle.
		// 3 partitions: 0 -> self-host, 1 -> old-host (Unimplemented), 2 -> new-host (succeeds).
		t.Parallel()
		routeFn := func(p tqid.Partition) (string, error) {
			rpcName := p.RpcName()
			if strings.Contains(rpcName, "/1") {
				return "old-host", nil
			}
			if strings.Contains(rpcName, "/2") {
				return "new-host", nil
			}
			return "self-host", nil
		}
		engine, mockMatchingClient := setupFanOutTest(t, 3, nil /* no dynamic partitioning */, routeFn)
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		mockMatchingClient.EXPECT().
			CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				partitionID := req.GetPartitions()[0].GetNormalPartitionId()
				if partitionID == 1 {
					return nil, serviceerror.NewUnimplemented("method not implemented")
				}
				return &matchingservice.CancelOutstandingWorkerPollsPartitionResponse{CancelledCount: 1}, nil
			}).
			Times(2) // old-host + new-host

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		// Local cancels 1 + old-host fails (0) + new-host returns 1 = 2
		require.Equal(t, int32(2), resp.CancelledCount)
	})

	t.Run("fan-out: no routing client falls back to individual RPCs", func(t *testing.T) {
		// 3 partitions, no routing client. Each remote partition gets its own RPC.
		t.Parallel()
		engine, mockMatchingClient := setupFanOutTest(t, 3, nil /* no dynamic partitioning */, nil /* no routing */)
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		// Without routing, all partitions are "ungrouped" — each gets its own RPC.
		// Root partition (0) also goes as ungrouped since we can't determine self.
		mockMatchingClient.EXPECT().
			CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				require.Len(t, req.GetPartitions(), 1, "without routing, each partition should be individual")
				return &matchingservice.CancelOutstandingWorkerPollsPartitionResponse{CancelledCount: 1}, nil
			}).
			Times(3) // all 3 partitions

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		// 3 RPCs return 1 each = 3 total (no local handling without routing)
		require.Equal(t, int32(3), resp.CancelledCount)
	})

	t.Run("fan-out: uses dynamic partition count from scale info", func(t *testing.T) {
		// Simulate dynamic partitioning by setting scaleInfo.Read=5 while DC=3.
		// If the code correctly reads from PartitionScale(), it fans out to partitions
		// 0-4 (5 total). If it incorrectly uses DC, it would only fan out to 0-2 (3 total).
		// We assert on the actual partition IDs in the remote RPC to distinguish the two.
		t.Parallel()
		scaleInfo := &taskqueuespb.PartitionScaleInfo{Read: 5} // Read=5 differs from DC=3
		routeFn := func(p tqid.Partition) (string, error) {
			rpcName := p.RpcName()
			if strings.Contains(rpcName, "/") {
				return "remote-host", nil // child partitions go remote
			}
			return "self-host", nil // root stays local
		}
		engine, mockMatchingClient := setupFanOutTest(t, 3 /* DC */, scaleInfo, routeFn)
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		var remotePartitionIDs []int32
		var mu sync.Mutex
		mockMatchingClient.EXPECT().
			CancelOutstandingWorkerPollsPartition(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsPartitionRequest, _ ...grpc.CallOption) (*matchingservice.CancelOutstandingWorkerPollsPartitionResponse, error) {
				mu.Lock()
				for _, p := range req.GetPartitions() {
					remotePartitionIDs = append(remotePartitionIDs, p.GetNormalPartitionId())
				}
				mu.Unlock()
				return &matchingservice.CancelOutstandingWorkerPollsPartitionResponse{CancelledCount: 1}, nil
			}).
			Times(1) // all remote partitions grouped to one host

		resp, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       "test-namespace-id",
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		require.Equal(t, int32(2), resp.CancelledCount) // 1 local (root) + 1 remote RPC
		// Key assertion: partitions 3,4 prove scale info (Read=5) was used, not DC (3).
		// With DC=3 this would be [1,2] only.
		require.ElementsMatch(t, []int32{1, 2, 3, 4}, remotePartitionIDs)
	})

	t.Run("fan-out: removePollerFromHistory called for every partition", func(t *testing.T) {
		// Verifies that poller history is cleaned up for each partition, not just
		// the routing partition.
		t.Parallel()
		ctrl := gomock.NewController(t)
		t.Cleanup(ctrl.Finish)

		namespaceID := "test-namespace-id"
		nsName := namespace.Name("test-namespace")
		numPartitions := 3

		mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		mockNamespaceCache := namespace.NewMockRegistry(ctrl)
		mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Eq(namespace.ID(namespaceID))).Return(nsName, nil)
		mockHostInfoProvider := membership.NewMockHostInfoProvider(ctrl)
		mockHostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("self-host")).AnyTimes()

		config := defaultTestConfig()
		config.EnableMatchingFanOutForPollCancellation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
		config.NumTaskqueueReadPartitions = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(numPartitions)

		tqFamily := tqid.UnsafeTaskQueueFamily(namespaceID, "test-queue")
		partitionsMap := map[tqid.PartitionKey]taskQueuePartitionManager{}
		mockPMs := make([]*MocktaskQueuePartitionManager, numPartitions)

		for i := range numPartitions {
			partition := tqFamily.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(i)
			mockPM := NewMocktaskQueuePartitionManager(ctrl)
			mockPM.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
			if i == 0 {
				mockPM.EXPECT().GetConfig().Return(newTaskQueueConfig(partition.TaskQueue(), config, nsName))
				mockUDM := NewMockuserDataManager(ctrl)
				mockUDM.EXPECT().PartitionScale().Return(nil)
				mockPM.EXPECT().GetUserDataManager().Return(mockUDM)
			}
			// Each partition must get RemovePoller called exactly once with the worker identity.
			mockPM.EXPECT().RemovePoller(pollerIdentity("worker-identity")).Times(1)
			mockPMs[i] = mockPM
			partitionsMap[partition.Key()] = mockPM
		}

		rawClient := &routingMatchingClient{
			MockMatchingServiceClient: mockMatchingClient,
			routeFn: func(p tqid.Partition) (string, error) {
				return "self-host", nil
			},
		}

		engine := &matchingEngineImpl{
			config:                config,
			namespaceRegistry:     mockNamespaceCache,
			matchingRawClient:     rawClient,
			hostInfoProvider:      mockHostInfoProvider,
			logger:                log.NewNoopLogger(),
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			partitions:            partitionsMap,
		}

		_, err := engine.CancelOutstandingWorkerPolls(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsRequest{
				NamespaceId:       namespaceID,
				TaskQueue:         &taskqueuepb.TaskQueue{Name: "test-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType:     enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				WorkerInstanceKey: "worker-key",
				WorkerIdentity:    "worker-identity",
			})

		require.NoError(t, err)
		// gomock verifies RemovePoller was called exactly once per partition.
	})

	t.Run("partition API: empty partitions returns gracefully", func(t *testing.T) {
		t.Parallel()
		engine := &matchingEngineImpl{
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		resp, err := engine.CancelOutstandingWorkerPollsPartition(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsPartitionRequest{
				NamespaceId: "test-namespace-id",
				Workers: []*matchingservice.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{{
					WorkerInstanceKey: "worker-key",
				}},
			})
		require.NoError(t, err)
		require.Equal(t, int32(0), resp.GetCancelledCount())
	})

	t.Run("partition API: empty workers returns gracefully", func(t *testing.T) {
		t.Parallel()
		engine := &matchingEngineImpl{
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		partitionProto := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		}
		resp, err := engine.CancelOutstandingWorkerPollsPartition(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsPartitionRequest{
				NamespaceId:        "test-namespace-id",
				TaskQueuePartition: partitionProto,
				Partitions:         []*taskqueuespb.TaskQueuePartition{partitionProto},
			})
		require.NoError(t, err)
		require.Equal(t, int32(0), resp.GetCancelledCount())
	})

	t.Run("partition API: cancels polls and populates shutdown cache", func(t *testing.T) {
		t.Parallel()
		engine := &matchingEngineImpl{
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}
		engine.workerInstancePollers.Add("worker-key", "poller-0", func() {})

		partitionProto := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		}
		resp, err := engine.CancelOutstandingWorkerPollsPartition(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsPartitionRequest{
				NamespaceId:        "test-namespace-id",
				TaskQueuePartition: partitionProto,
				Partitions:         []*taskqueuespb.TaskQueuePartition{partitionProto},
				Workers: []*matchingservice.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{{
					WorkerInstanceKey: "worker-key",
				}},
			})

		require.NoError(t, err)
		require.Equal(t, int32(1), resp.GetCancelledCount())
		require.NotNil(t, engine.shutdownWorkers.Get("worker-key"))
	})

	t.Run("partition API: cancels pollers across multiple batched partitions", func(t *testing.T) {
		t.Parallel()
		engine := &matchingEngineImpl{
			logger:                log.NewNoopLogger(),
			workerInstancePollers: workerPollerTracker{pollers: make(map[string]map[string]context.CancelFunc)},
			shutdownWorkers:       cache.New(shutdownWorkersCacheMaxSize, &cache.Options{TTL: shutdownWorkersCacheTTL}),
		}

		// Register pollers on different partitions for the same worker.
		// In production, each partition's poller gets a unique tracker key.
		var cancelledCount atomic.Int32
		engine.workerInstancePollers.Add("worker-key", "test-queue:poller-0", func() { cancelledCount.Add(1) })
		engine.workerInstancePollers.Add("worker-key", "/_sys/test-queue/1:poller-1", func() { cancelledCount.Add(1) })
		engine.workerInstancePollers.Add("worker-key", "/_sys/test-queue/2:poller-2", func() { cancelledCount.Add(1) })

		partition0 := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		}
		partition1 := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 1},
		}
		partition2 := &taskqueuespb.TaskQueuePartition{
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 2},
		}

		resp, err := engine.CancelOutstandingWorkerPollsPartition(context.Background(),
			&matchingservice.CancelOutstandingWorkerPollsPartitionRequest{
				NamespaceId:        "test-namespace-id",
				TaskQueuePartition: partition0,
				Partitions:         []*taskqueuespb.TaskQueuePartition{partition0, partition1, partition2},
				Workers: []*matchingservice.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{{
					WorkerInstanceKey: "worker-key",
					WorkerIdentity:    "worker-identity",
				}},
			})

		require.NoError(t, err)
		require.Equal(t, int32(3), resp.GetCancelledCount())
		require.Equal(t, int32(3), cancelledCount.Load())
		require.NotNil(t, engine.shutdownWorkers.Get("worker-key"))
	})
}

// routingMatchingClient wraps a mock matching client with a Route() method
// so it satisfies the matching.RoutingClient interface for host-grouping tests.
type routingMatchingClient struct {
	*matchingservicemock.MockMatchingServiceClient
	routeFn func(p tqid.Partition) (string, error)
}

func (r *routingMatchingClient) Route(p tqid.Partition) (string, error) {
	return r.routeFn(p)
}

func TestMatchingConfigIgnoresPersistedFairnessState(t *testing.T) {
	controller := gomock.NewController(t)

	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)

	dcClient := dynamicconfig.NewMemoryClient()
	dcCollection := dynamicconfig.NewCollection(dcClient, logger)
	dcCollection.Start()
	defer dcCollection.Stop()

	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	matchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()

	_, registry := createMockNamespaceCache(controller, namespace.Name(namespaceName))

	config := NewConfig(dcCollection)
	config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(100 * time.Millisecond)
	config.MaxTaskDeleteBatchSize = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(1)

	engine := createTestMatchingEngine(logger, controller, config, matchingClient, registry)
	engine.Start()
	defer engine.Stop()

	cleanupFairness := dcClient.OverrideSetting(dynamicconfig.MatchingEnableFairness, false)
	defer cleanupFairness()

	testNamespaceID := uuid.NewString()
	testTaskQueueName := "test-tq-" + uuid.NewString()

	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace", Id: testNamespaceID},
		nil,
		"",
	)

	f, err := tqid.NewTaskQueueFamily(testNamespaceID, testTaskQueueName)
	require.NoError(t, err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()

	tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, ns.Name())

	userData := &mockUserDataManager{
		data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
						FairnessState: enumsspb.FAIRNESS_STATE_V2,
					},
				},
			},
		},
	}

	pm, err := newTaskQueuePartitionManager(
		engine,
		ns,
		partition,
		tqConfig,
		logger,
		logger,
		metrics.NoopMetricsHandler,
		userData,
	)
	require.NoError(t, err)

	engine.partitions[partition.Key()] = pm

	pm.Start()
	defer pm.Stop(unloadCauseIdle)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = pm.WaitUntilInitialized(ctx)
	require.NoError(t, err)
	require.False(t, pm.config.EnableFairness)

	pq, err := pm.defaultQueueFuture.Get(ctx)
	require.NoError(t, err)

	_ = dcClient.OverrideSetting(dynamicconfig.MatchingEnableFairness, true)

	require.Eventually(t, func() bool {
		return pq.(*physicalTaskQueueManagerImpl).tqCtx.Err() != nil
	}, 2*time.Second, 10*time.Millisecond, "physical queue should be stopped when effective config changes")
}

func TestFairnessConfigOverridesPersistedV0(t *testing.T) {
	controller := gomock.NewController(t)

	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)

	dcClient := dynamicconfig.NewMemoryClient()
	dcCollection := dynamicconfig.NewCollection(dcClient, logger)
	dcCollection.Start()
	defer dcCollection.Stop()

	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	matchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()

	_, registry := createMockNamespaceCache(controller, namespace.Name(namespaceName))

	config := NewConfig(dcCollection)
	config.LongPollExpirationInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(100 * time.Millisecond)
	config.MaxTaskDeleteBatchSize = dynamicconfig.GetIntPropertyFnFilteredByTaskQueue(1)

	engine := createTestMatchingEngine(logger, controller, config, matchingClient, registry)
	engine.Start()
	defer engine.Stop()

	cleanupFairness := dcClient.OverrideSetting(dynamicconfig.MatchingEnableFairness, true)
	defer cleanupFairness()

	testNamespaceID := uuid.NewString()
	testTaskQueueName := "test-tq-" + uuid.NewString()

	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace", Id: testNamespaceID},
		nil,
		"",
	)

	f, err := tqid.NewTaskQueueFamily(testNamespaceID, testTaskQueueName)
	require.NoError(t, err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()

	tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, ns.Name())

	userData := &mockUserDataManager{
		data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
						FairnessState: enumsspb.FAIRNESS_STATE_V0,
					},
				},
			},
		},
	}

	pm, err := newTaskQueuePartitionManager(
		engine,
		ns,
		partition,
		tqConfig,
		logger,
		logger,
		metrics.NoopMetricsHandler,
		userData,
	)
	require.NoError(t, err)

	engine.partitions[partition.Key()] = pm

	pm.Start()
	defer pm.Stop(unloadCauseIdle)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = pm.WaitUntilInitialized(ctx)
	require.NoError(t, err)

	require.True(t, pm.config.EnableFairness)
}

func (s *matchingEngineSuite) TestStickyActivityBacklogSurvivesUnload() {
	s.testStickyActivityRouting(false, false)
}

func (s *matchingEngineSuite) TestStickyActivityVersionedBacklogSurvivesUnload() {
	s.testStickyActivityRouting(true, false)
}

func (s *matchingEngineSuite) TestStickyActivityRejectsMismatchedDeployment() {
	s.testStickyActivityRouting(true, true)
}

func (s *matchingEngineSuite) testStickyActivityRouting(versioned, mismatchedDeployment bool) {
	s.T().Helper()
	tv := testvars.New(s.T()).WithNamespaceID(s.ns.ID()).WithBuildIDNumber(1)
	current := tv
	var directive *taskqueuespb.TaskVersionDirective
	if versioned {
		if mismatchedDeployment {
			current = tv.WithBuildIDNumber(2)
		}
		s.startEngineWithCurrentVersion(tv, current)
		directive = &taskqueuespb.TaskVersionDirective{
			Behavior:          enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
			DeploymentVersion: tv.DeploymentVersion(),
			RevisionNumber:    1,
		}
	}
	queue := &taskqueuepb.TaskQueue{
		Name: "sticky-activity-worker", NormalName: tv.TaskQueue().GetName(), Kind: enumspb.TASK_QUEUE_KIND_STICKY,
	}
	partition, err := tqid.PartitionFromProto(queue, tv.NamespaceID().String(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.Require().NoError(err)
	key := UnversionedQueueKey(partition)
	// A recent poll keeps the sticky worker available; without it the push would fall back to the normal queue.
	stickyManager, _, err := s.matchingEngine.getTaskQueuePartitionManager(s.T().Context(), partition, true, loadCauseUnspecified)
	s.Require().NoError(err)
	s.Require().NoError(stickyManager.WaitUntilInitialized(s.T().Context()))
	_, _, err = stickyManager.PollTask(context.WithValue(s.T().Context(), identityKey, tv.WorkerIdentity()), &pollMetadata{
		conditions: &matchingservice.PollConditions{NoWait: true},
	})
	s.Require().ErrorIs(err, errNoTasks)
	_, syncMatch, err := s.matchingEngine.AddActivityTask(s.T().Context(), &matchingservice.AddActivityTaskRequest{
		NamespaceId: tv.NamespaceID().String(), Execution: tv.WorkflowExecution(),
		TaskQueue: queue, ScheduledEventId: 5, ScheduleToStartTimeout: durationpb.New(time.Minute), VersionDirective: directive,
	})
	queueManager, _, loadErr := s.matchingEngine.getTaskQueuePartitionManager(s.T().Context(), partition, false, loadCauseUnspecified)
	s.Require().NoError(loadErr)
	if versioned {
		userData, _, userDataErr := queueManager.GetUserDataManager().GetUserData()
		s.Require().NoError(userDataErr)
		currentVersion, _, _, _, _, _, _, _ := worker_versioning.CalculateTaskQueueVersioningInfo(
			userData.GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY)].GetDeploymentData(),
		)
		protorequire.ProtoEqual(s.T(), current.DeploymentVersion(), currentVersion)
	}
	if mismatchedDeployment {
		s.Require().ErrorAs(err, new(*serviceerrors.StickyWorkerUnavailable))
		s.Require().False(syncMatch)
		s.Require().Zero(s.v1TaskManager.getTaskCount(key))
		s.Require().Zero(s.v1TaskManager.getTaskCount(newUnversionedRootQueueKey(tv.NamespaceID().String(), queue.NormalName, enumspb.TASK_QUEUE_TYPE_ACTIVITY)))
		return
	}
	s.Require().NoError(err)
	s.Require().False(syncMatch)
	s.Require().Equal(1, s.v1TaskManager.getTaskCount(key))
	s.Require().Zero(s.v1TaskManager.getTaskCount(newUnversionedRootQueueKey(tv.NamespaceID().String(), queue.NormalName, enumspb.TASK_QUEUE_TYPE_ACTIVITY)))
	s.Require().Zero(s.v1TaskManager.getTaskCount(UnversionedQueueKey(newTestTaskQueue(tv.NamespaceID().String(), queue.NormalName, enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(queue.Name))))
	s.Require().Zero(s.v1TaskManager.getTaskCount(UnversionedQueueKey(newTestTaskQueue(tv.NamespaceID().String(), queue.NormalName, enumspb.TASK_QUEUE_TYPE_ACTIVITY).StickyPartition("other-worker"))))

	s.matchingEngine.unloadTaskQueuePartition(queueManager, unloadCauseUnspecified)

	s.mockHistoryClient.EXPECT().RecordActivityTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *historyservice.RecordActivityTaskStartedRequest, _ ...grpc.CallOption) (*historyservice.RecordActivityTaskStartedResponse, error) {
			return &historyservice.RecordActivityTaskStartedResponse{
				Attempt: 1, StartedTime: timestamppb.Now(),
				ScheduledEvent: newActivityTaskScheduledEvent(req.ScheduledEventId, 4, &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: "session-activity", ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(time.Minute),
				}),
			}, nil
		})
	pollRequest := &workflowservice.PollActivityTaskQueueRequest{TaskQueue: queue, Identity: tv.WorkerIdentity()}
	if versioned {
		pollRequest.DeploymentOptions = tv.WorkerDeploymentOptions(true)
	}
	response, err := s.matchingEngine.PollActivityTaskQueue(s.T().Context(), &matchingservice.PollActivityTaskQueueRequest{
		NamespaceId: tv.NamespaceID().String(),
		PollRequest: pollRequest,
	}, metrics.NoopMetricsHandler)
	s.Require().NoError(err)
	s.Require().NotNil(response)
	s.Require().Equal("session-activity", response.GetActivityId())
	s.Require().NotEmpty(response.GetTaskToken())
}

// startEngineWithCurrentVersion restarts the engine so that queues of tv's task queue read user data whose Current
// version is current's, or unversioned when current is nil. Builds 1 and 2 of tv's deployment are registered. The
// returned function moves Current, as a routing config change propagated from the root partition does.
func (s *matchingEngineSuite) startEngineWithCurrentVersion(tv, current *testvars.TestVars) (setCurrent func(*testvars.TestVars)) {
	userDataWithCurrent := func(version int64, current *testvars.TestVars) *persistencespb.VersionedTaskQueueUserData {
		routingConfig := &deploymentpb.RoutingConfig{CurrentVersionChangedTime: timestamppb.Now(), RevisionNumber: version}
		if current != nil {
			routingConfig.CurrentDeploymentVersion = current.ExternalDeploymentVersion()
		}
		deploymentData := &persistencespb.DeploymentData{DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
			tv.DeploymentSeries(): {
				RoutingConfig: routingConfig,
				Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
					tv.WithBuildIDNumber(1).BuildID(): {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
					tv.WithBuildIDNumber(2).BuildID(): {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
				},
			},
		}}
		return &persistencespb.VersionedTaskQueueUserData{Version: version, Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {DeploymentData: deploymentData},
				int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {DeploymentData: deploymentData},
			},
		}}
	}
	var userData atomic.Pointer[persistencespb.VersionedTaskQueueUserData]
	userData.Store(userDataWithCurrent(1, current))
	changed := make(chan struct{})
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(s.controller)
	// A long poll: it returns at once only when the caller's user data is out of date.
	matchingClient.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, req *matchingservice.GetTaskQueueUserDataRequest, _ ...grpc.CallOption) (*matchingservice.GetTaskQueueUserDataResponse, error) {
			if data := userData.Load(); req.GetLastKnownUserDataVersion() < data.GetVersion() {
				return &matchingservice.GetTaskQueueUserDataResponse{UserData: data}, nil
			}
			select {
			case <-changed:
				if data := userData.Load(); req.GetLastKnownUserDataVersion() < data.GetVersion() {
					return &matchingservice.GetTaskQueueUserDataResponse{UserData: data}, nil
				}
				<-ctx.Done()
			case <-ctx.Done():
			}
			return &matchingservice.GetTaskQueueUserDataResponse{}, nil
		}).AnyTimes()
	s.matchingEngine.Stop()
	s.mockMatchingClient = matchingClient
	s.matchingEngine = s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
	s.matchingEngine.Start()
	return func(current *testvars.TestVars) {
		userData.Store(userDataWithCurrent(2, current))
		close(changed)
	}
}

/*
TestStickyTaskFollowsTargetVersion tests that a workflow or activity task on a sticky queue is refused once its
workflow's version is not the task queue's target version, including when the target is unversioned:
 1. Set the task queue's Current version, or leave it unversioned, and keep a recent poller on the sticky queue.
 2. Add an auto-upgrade task on build 1, or an unversioned task, to the sticky queue.
 3. The task is queued on the sticky queue when its version is the target, and refused with StickyWorkerUnavailable
    otherwise, so History sends it to the normal queue and the workflow moves to the target. An activity whose version
    is not registered for activities on the task queue is independent of its workflow's version, so it is queued.
    A task whose revision is newer than the task queue's routing config is also queued, since that partition lags
    behind it.
*/
func (s *matchingEngineSuite) TestStickyTaskFollowsTargetVersion() {
	for _, tc := range []struct {
		name          string
		taskVersioned bool
		currentBuild  int // 0 leaves Current unversioned
		admitted      bool
		// TestStickyActivityRejectsMismatchedDeployment covers the activity task.
		workflowOnly bool
		// The task is on build 3, which is not registered on the task queue.
		unregistered     bool
		activityAdmitted bool
		// The task's revision is newer than the task queue's routing config, so the partition lags behind it.
		taskRevisionAhead bool
		// UseRevisionNumberForWorkerVersioning is off, so the revisions are not compared.
		revisionNumberOff bool
	}{
		{name: "versioned task, Current is its version", taskVersioned: true, currentBuild: 1, admitted: true},
		{name: "versioned task, Current is another version", taskVersioned: true, currentBuild: 2, workflowOnly: true},
		{name: "versioned task not registered, Current is another version", taskVersioned: true, currentBuild: 2, unregistered: true, activityAdmitted: true},
		{name: "versioned task, Current rolled back to unversioned", taskVersioned: true},
		{name: "unversioned task, Current unversioned", admitted: true},
		{name: "unversioned task, Current versioned", currentBuild: 1},
		{name: "versioned task ahead of the partition, Current is another version", taskVersioned: true, currentBuild: 2, taskRevisionAhead: true, admitted: true},
		{name: "versioned task ahead of the partition, revision number off", taskVersioned: true, currentBuild: 2, taskRevisionAhead: true, revisionNumberOff: true},
		{name: "versioned task ahead of the partition, Current rolled back to unversioned", taskVersioned: true, taskRevisionAhead: true},
	} {
		for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			if tc.workflowOnly && taskType == enumspb.TASK_QUEUE_TYPE_ACTIVITY {
				continue
			}
			s.Run(taskType.String()+"/"+tc.name, func() {
				t := s.T()
				ctx := t.Context()
				tv := testvars.New(t).WithNamespaceID(s.ns.ID()).WithBuildIDNumber(1)
				var current *testvars.TestVars
				if tc.currentBuild != 0 {
					current = tv.WithBuildIDNumber(tc.currentBuild)
				}
				s.startEngineWithCurrentVersion(tv, current)
				if tc.revisionNumberOff {
					s.matchingEngine.config.UseRevisionNumberForWorkerVersioning = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
				}
				var directive *taskqueuespb.TaskVersionDirective
				if tc.taskVersioned {
					taskVersion := tv.DeploymentVersion()
					if tc.unregistered {
						taskVersion = tv.WithBuildIDNumber(3).DeploymentVersion()
					}
					// startEngineWithCurrentVersion sets the routing config's revision to 1.
					revisionNumber := int64(1)
					if tc.taskRevisionAhead {
						revisionNumber = 2
					}
					directive = &taskqueuespb.TaskVersionDirective{
						Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, DeploymentVersion: taskVersion, RevisionNumber: revisionNumber,
					}
				}
				partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
				pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
				require.NoError(t, err)
				require.NoError(t, pm.WaitUntilInitialized(ctx))
				// A recent poll keeps the sticky worker available, so only the version decides admission.
				_, _, err = pm.PollTask(context.WithValue(ctx, identityKey, tv.WorkerIdentity()), &pollMetadata{
					conditions: &matchingservice.PollConditions{NoWait: true},
				})
				require.ErrorIs(t, err, errNoTasks)

				if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
					_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
						NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
						ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), VersionDirective: directive,
					})
				} else {
					_, _, err = s.matchingEngine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
						NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
						ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), VersionDirective: directive,
					})
				}
				queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
				if tc.admitted || (tc.activityAdmitted && taskType == enumspb.TASK_QUEUE_TYPE_ACTIVITY) {
					require.NoError(t, err)
					require.Equal(t, 1, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
					if tc.taskRevisionAhead {
						// The task is dispatched with its own version and revision, not the lagging partition's target.
						pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
						defer cancel()
						task, _, err := pm.PollTask(context.WithValue(pollCtx, identityKey, tv.WorkerIdentity()), &pollMetadata{})
						require.NoError(t, err)
						protorequire.ProtoEqual(t, tv.DeploymentVersion(), task.targetWorkerDeploymentVersion)
						require.Equal(t, int64(2), task.taskDispatchRevisionNumber)
						task.finish(nil)
					}
					return
				}
				require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
				require.Zero(t, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
			})
		}
	}
}

/*
TestStickyBacklogUnbindsWhenTargetVersionChanges tests a task waiting on a sticky queue when the task queue's Current
version moves away from its workflow's version:
 1. Keep a recent poller on the sticky queue, and queue an auto-upgrade task on Current build 1. A session task carries
    the non-exclusive session directive of a workflow bound to a multi-session worker; an ordinary sticky task none.
 2. Move Current to build 2, so the task is read back against the new target.
 3. For a session workflow or activity task, ask History to unbind the workflow from the worker's queue, then drop the
    task. The task is retried when History is unavailable.
 4. An ordinary sticky workflow task is dropped without asking History.
*/
func (s *matchingEngineSuite) TestStickyBacklogUnbindsWhenTargetVersionChanges() {
	for _, tc := range []struct {
		name       string
		taskType   enumspb.TaskQueueType
		session    bool
		unbindErrs []error // History's answer to each unbind, in order
	}{
		{name: "session task unbound", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, session: true, unbindErrs: []error{nil}},
		{name: "session task, History unavailable", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, session: true, unbindErrs: []error{serviceerror.NewUnavailable("history"), nil}},
		{name: "ordinary sticky task", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		{name: "session activity unbound", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, session: true, unbindErrs: []error{nil}},
	} {
		taskType := tc.taskType
		s.Run(taskType.String()+"/"+tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID()).WithBuildIDNumber(1)
			setCurrent := s.startEngineWithCurrentVersion(tv, tv)
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
			require.NoError(t, err)
			require.NoError(t, pm.WaitUntilInitialized(ctx))
			metadata := &pollMetadata{conditions: &matchingservice.PollConditions{NoWait: true}}
			var sessionDirective *taskqueuespb.TaskSessionDirective
			if tc.session {
				metadata.workerInstanceKey = tv.WorkerInstanceKey()
				metadata.sessionOptions = multiSessionOptions()
				sessionDirective = &taskqueuespb.TaskSessionDirective{}
			}
			_, _, err = pm.PollTask(context.WithValue(ctx, identityKey, tv.WorkerIdentity()), metadata)
			require.ErrorIs(t, err, errNoTasks)

			directive := &taskqueuespb.TaskVersionDirective{
				Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, DeploymentVersion: tv.DeploymentVersion(), RevisionNumber: 1,
			}
			if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
				_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
					NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
					ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), VersionDirective: directive,
					SessionDirective: sessionDirective,
				})
			} else {
				_, _, err = s.matchingEngine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
					NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
					ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), VersionDirective: directive,
					SessionDirective: sessionDirective,
				})
			}
			require.NoError(t, err)
			queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
			// Sticky queues never use fairness, so the task is in the classic task manager.
			queued := s.v1TaskManager.getQueueDataByKey(queue.queue)
			queued.Lock()
			require.Equal(t, 1, queued.tasks.Size())
			it := queued.tasks.Iterator()
			require.True(t, it.Next())
			// The spooled task keeps the directive, so the reader knows whether its workflow is bound.
			protorequire.ProtoEqual(t, sessionDirective, it.Value().(*persistencespb.AllocatedTaskInfo).GetData().GetSessionDirective())
			queued.Unlock()

			unbindRequest := &historyservice.UnbindSessionRequest{
				NamespaceId: tv.NamespaceID().String(), Execution: tv.WorkflowExecution(), WorkerQueue: tv.StickyTaskQueue().GetName(),
			}
			var unbinds atomic.Int32
			for _, unbindErr := range tc.unbindErrs {
				s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), protomock.Eq(unbindRequest)).DoAndReturn(
					func(context.Context, *historyservice.UnbindSessionRequest, ...grpc.CallOption) (*historyservice.UnbindSessionResponse, error) {
						unbinds.Add(1)
						if unbindErr != nil {
							return nil, unbindErr
						}
						return &historyservice.UnbindSessionResponse{}, nil
					})
			}
			if len(tc.unbindErrs) == 0 {
				s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), gomock.Any()).Times(0)
			}
			if len(tc.unbindErrs) > 1 {
				s.logger.Expect(testlogger.Error, "retryable error unbinding the workflow of a spooled session task")
			}

			setCurrent(tv.WithBuildIDNumber(2))
			await.RequireTrue(t, func() bool {
				return s.v1TaskManager.getTaskCount(queue.queue) == 0
			}, await.PollFixed(50*time.Millisecond))
			require.Equal(t, int32(len(tc.unbindErrs)), unbinds.Load())
		})
	}
}

/*
TestSingleSessionOfflineWorkflowAdmission tests workflow task admission without a session worker:
1. Prepare assigned, ordinary, and missing sticky queue metadata, with queues loaded or unloaded.
2. Add a workflow task with exclusive session context where assigned and verify ordinary queues reject tasks without pollers.
3. Verify assigned queues load if needed and persist the task only in their sticky backlog.
4. Unload and reload the assigned queue, then verify a session poll receives the persisted task.
*/
func (s *matchingEngineSuite) TestSingleSessionOfflineWorkflowAdmission() {
	for _, tc := range []struct {
		name                      string
		assigned, loaded, missing bool
	}{
		{name: "assigned unloaded", assigned: true},
		{name: "assigned loaded without pollers", assigned: true, loaded: true},
		{name: "ordinary unloaded"},
		{name: "ordinary loaded without pollers", loaded: true},
		{name: "metadata missing", missing: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(tv.StickyTaskQueue().GetName())
			queue := UnversionedQueueKey(partition)
			if !tc.missing {
				info := &persistencespb.TaskQueueInfo{
					NamespaceId: queue.NamespaceId(), Name: queue.PersistenceName(), TaskType: queue.TaskType(),
					Kind: enumspb.TASK_QUEUE_KIND_STICKY, LastUpdateTime: timestamppb.Now(),
					ExpiryTime: timestamppb.New(time.Now().Add(time.Hour)),
				}
				_, err := s.v1TaskManager.CreateTaskQueue(ctx, &persistence.CreateTaskQueueRequest{
					RangeID: 1, TaskQueueInfo: info,
				})
				require.NoError(t, err)
				if tc.assigned {
					info = common.CloneProto(info)
					info.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{WorkflowId: tv.WorkflowID()}
					info.ExpiryTime = nil
					_, err = s.v1TaskManager.UpdateTaskQueue(ctx, &persistence.UpdateTaskQueueRequest{
						RangeID: 2, PrevRangeID: 1, TaskQueueInfo: info,
					})
					require.NoError(t, err)
				}
			}
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, tc.loaded, loadCauseUnspecified)
			require.NoError(t, err)
			require.False(t, stickyWorkerAvailable(pm))

			request := &matchingservice.AddWorkflowTaskRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
				ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute),
			}
			if tc.assigned {
				request.SessionDirective = &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: true}
			}
			_, syncMatch, err := s.matchingEngine.AddWorkflowTask(ctx, request)
			require.False(t, syncMatch)
			require.Zero(t, s.v1TaskManager.getTaskCount(newUnversionedRootQueueKey(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)))
			if !tc.assigned {
				require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
				require.Zero(t, s.v1TaskManager.getTaskCount(queue))
				pm, _, err = s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
				require.NoError(t, err)
				require.Equal(t, tc.loaded, pm != nil)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, s.v1TaskManager.getTaskCount(queue))
			pm, _, err = s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
			require.NoError(t, err)
			require.NotNil(t, pm)
			require.False(t, stickyWorkerAvailable(pm))
			s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
			pm, _, err = s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
			require.NoError(t, err)
			task, _, err := pm.PollTask(ctx, &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
				Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tv.StickyTaskQueue().GetName()},
				},
			}})
			require.NoError(t, err)
			require.NotNil(t, task)
			require.Equal(t, tv.WorkflowID(), task.event.GetData().GetWorkflowId())
			require.Equal(t, int64(7), task.event.GetData().GetScheduledEventId())
			task.finish(nil)
		})
	}
}

/*
TestDescribeStickyTaskQueueStats tests the sticky backlog a worker controller reads for an absent single-session worker:
 1. Spool one exclusive session task to a sticky queue without pollers, and assign the queue to a single-session worker.
 2. Describe the sticky queue with ReportStats and its normal name: it reports that backlog, from the sticky partition.
 3. Unload the sticky queue and describe it again: the describe loads it and reports the same backlog.
 4. A sticky queue not assigned to a single-session worker, and a non-root normal partition, reject ReportStats.
*/
func (s *matchingEngineSuite) TestDescribeStickyTaskQueueStats() {
	describe := func(ctx context.Context, tv *testvars.TestVars, queue *taskqueuepb.TaskQueue, taskType enumspb.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
		resp, err := s.matchingEngine.DescribeTaskQueue(ctx, &matchingservice.DescribeTaskQueueRequest{
			NamespaceId: tv.NamespaceID().String(),
			DescRequest: &workflowservice.DescribeTaskQueueRequest{TaskQueue: queue, TaskQueueType: taskType, ReportStats: true},
		})
		return resp.GetDescResponse(), err
	}
	for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		s.Run(taskType.String(), func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			sessionDirective := &taskqueuespb.TaskSessionDirective{
				IsExclusiveWorkerAssigned: true,
			}
			var syncMatch bool
			var err error
			if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
				_, syncMatch, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
					NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
					ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), SessionDirective: sessionDirective,
				})
			} else {
				_, syncMatch, err = s.matchingEngine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
					NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
					ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), SessionDirective: sessionDirective,
				})
			}
			require.NoError(t, err)
			require.False(t, syncMatch)
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
			require.NoError(t, err)
			require.NoError(t, pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl).AssignExclusiveWorker(tv.WorkflowID()))

			resp, err := describe(ctx, tv, tv.StickyTaskQueue(), taskType)
			require.NoError(t, err)
			require.Equal(t, int64(1), resp.GetStats().GetApproximateBacklogCount())

			s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
			resp, err = describe(ctx, tv, tv.StickyTaskQueue(), taskType)
			require.NoError(t, err)
			require.Equal(t, int64(1), resp.GetStats().GetApproximateBacklogCount())
		})
	}
	s.Run("sticky queue without a single-session worker", func() {
		t := s.T()
		tv := testvars.New(t).WithNamespaceID(s.ns.ID())
		_, err := describe(t.Context(), tv, tv.StickyTaskQueue(), enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
		require.ErrorContains(t, err, "sticky task queue assigned to a single-session worker")
	})
	s.Run("non-root normal partition", func() {
		t := s.T()
		tv := testvars.New(t).WithNamespaceID(s.ns.ID())
		partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(1)
		_, err := describe(t.Context(), tv, &taskqueuepb.TaskQueue{Name: partition.RpcName(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
		require.ErrorContains(t, err, "only supported for the root partition")
	})
}

// TestDrainExpiredSessionWorker tests that only a multi-session worker's expiry drains its workflow and activity queues.
func TestDrainExpiredSessionWorker(t *testing.T) {
	t.Parallel()
	client := matchingservicemock.NewMockMatchingServiceClient(gomock.NewController(t))
	drain := getSessionWorkerQueuesDrainer(client, log.NewNoopLogger())

	drain("ns", &workerpb.WorkerHeartbeat{TaskQueue: "tq"})
	// A single-session worker's queue is exclusively assigned, so its tasks wait for its replacement.
	drain("ns", &workerpb.WorkerHeartbeat{WorkerInstanceKey: "worker-queue", TaskQueue: "tq", SessionOptions: &sessionpb.WorkerSessionOptions{
		Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{}},
	}})

	for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		client.EXPECT().DrainSessionWorkerQueue(gomock.Any(), protomock.Eq(&matchingservice.DrainSessionWorkerQueueRequest{
			NamespaceId: "ns",
			TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
				TaskQueue: "tq", TaskQueueType: taskType,
				PartitionId: &taskqueuespb.TaskQueuePartition_StickyName{StickyName: "worker-queue"},
			},
		})).Return(&matchingservice.DrainSessionWorkerQueueResponse{}, nil)
	}
	drain("ns", &workerpb.WorkerHeartbeat{WorkerInstanceKey: "worker-queue", TaskQueue: "tq", SessionOptions: &sessionpb.WorkerSessionOptions{
		Admission: &sessionpb.WorkerSessionOptions_MultiSession{MultiSession: &sessionpb.MultiSessionOptions{}},
	}})
}

/*
TestDrainSessionWorkerQueue tests draining a dead multi-session worker's sticky queue. The task-type cases add tasks
with the exclusive directive only to skip the bound-worker liveness check; their queue is not exclusively assigned.
 1. A task queued on the worker's sticky queue is handed to History to unbind its workflow, then dropped, and the
    partition unloads once nothing is left.
 2. While the drain runs, new tasks are refused with StickyWorkerUnavailable.
 3. A queue that was never persisted is loaded, drained with nothing to unbind, and unloaded.
 4. When History will not release a task's workflow (it is bound to a single-session worker, or this cluster is
    standby), the drain stops: the task stays queued and new tasks are admitted again.
 5. A drain rate of 0 stops the drain before any unbind: the task stays queued.
 6. An exclusively assigned queue is left alone: its tasks wait for the single-session worker's replacement, so nothing
    is unbound or dropped and new tasks are still admitted.
*/
func (s *matchingEngineSuite) TestDrainSessionWorkerQueue() {
	addTask := func(ctx context.Context, tv *testvars.TestVars, taskType enumspb.TaskQueueType) error {
		// The exclusive directive skips the bound-worker liveness check. A workflow task is added to the partition
		// directly, since adding it through the engine would assign the queue to the workflow.
		sessionDirective := &taskqueuespb.TaskSessionDirective{
			IsExclusiveWorkerAssigned: true,
		}
		if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseTask)
			if err != nil {
				return err
			}
			_, _, err = pm.AddTask(ctx, addTaskParams{
				taskInfo: &persistencespb.TaskInfo{
					NamespaceId: tv.NamespaceID().String(), WorkflowId: tv.WorkflowID(), RunId: tv.RunID(),
					ScheduledEventId: 7, CreateTime: timestamppb.Now(),
				},
				sessionDirective: sessionDirective,
			})
			return err
		}
		_, _, err := s.matchingEngine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
			NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
			ScheduledEventId: 7, SessionDirective: sessionDirective,
		})
		return err
	}
	stickyPartition := func(tv *testvars.TestVars, taskType enumspb.TaskQueueType) *taskqueuespb.TaskQueuePartition {
		return &taskqueuespb.TaskQueuePartition{
			TaskQueue: tv.TaskQueue().GetName(), TaskQueueType: taskType,
			PartitionId: &taskqueuespb.TaskQueuePartition_StickyName{StickyName: tv.StickyTaskQueue().GetName()},
		}
	}
	loaded := func(ctx context.Context, tv *testvars.TestVars, taskType enumspb.TaskQueueType) taskQueuePartitionManager {
		partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
		pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
		s.Require().NoError(err)
		return pm
	}

	for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		s.Run(taskType.String(), func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			// The engine reads its metrics handler from background goroutines, so a capturing engine is built
			// before it starts rather than swapped in.
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.matchingEngine.Stop()
			s.matchingEngine = s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
			s.matchingEngine.metricsHandler = metricsHandler
			s.matchingEngine.Start()
			require.NoError(t, addTask(ctx, tv, taskType))

			release := make(chan struct{})
			s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), protomock.Eq(&historyservice.UnbindSessionRequest{
				NamespaceId: tv.NamespaceID().String(), Execution: tv.WorkflowExecution(), WorkerQueue: tv.StickyTaskQueue().GetName(),
			})).DoAndReturn(func(context.Context, *historyservice.UnbindSessionRequest, ...grpc.CallOption) (*historyservice.UnbindSessionResponse, error) {
				<-release
				return &historyservice.UnbindSessionResponse{}, nil
			})

			_, err := s.matchingEngine.DrainSessionWorkerQueue(ctx, &matchingservice.DrainSessionWorkerQueueRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueuePartition: stickyPartition(tv, taskType),
			})
			require.NoError(t, err)

			err = addTask(ctx, tv, taskType)
			require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))

			close(release)
			await.RequireTrue(t, func() bool { return loaded(ctx, tv, taskType) == nil }, await.PollFixed(50*time.Millisecond))
			recordings := capture.SnapshotMetric(metrics.SessionWorkerQueueDrainCounter.Name())
			require.Len(t, recordings, 1, "a completed drain is counted once")
			require.Equal(t, sessionWorkerQueueDrainCompleted, recordings[0].Tags["outcome"])
			require.Equal(t, s.ns.Name().String(), recordings[0].Tags["namespace"])
		})
	}

	s.Run("never persisted", func() {
		t := s.T()
		tv := testvars.New(t).WithNamespaceID(s.ns.ID())
		s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), gomock.Any()).Times(0)
		_, err := s.matchingEngine.DrainSessionWorkerQueue(t.Context(), &matchingservice.DrainSessionWorkerQueueRequest{
			NamespaceId: tv.NamespaceID().String(), TaskQueuePartition: stickyPartition(tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY),
		})
		require.NoError(t, err)
		await.RequireTrue(t, func() bool { return loaded(t.Context(), tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY) == nil }, await.PollFixed(50*time.Millisecond))
	})

	for _, tc := range []struct {
		name      string
		unbindErr error
	}{
		{name: "standby cluster stops the drain", unbindErr: serviceerror.NewNamespaceNotActive("ns", "standby", "active")},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.matchingEngine.Stop()
			s.matchingEngine = s.newMatchingEngine(s.newConfig(), s.v1TaskManager, s.fairTaskManager)
			s.matchingEngine.metricsHandler = metricsHandler
			s.matchingEngine.Start()
			require.NoError(t, addTask(ctx, tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY))
			s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), gomock.Any()).Return(nil, tc.unbindErr)

			_, err := s.matchingEngine.DrainSessionWorkerQueue(ctx, &matchingservice.DrainSessionWorkerQueueRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueuePartition: stickyPartition(tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY),
			})
			require.NoError(t, err)

			await.RequireTrue(t, func() bool {
				return len(capture.SnapshotMetric(metrics.SessionWorkerQueueDrainCounter.Name())) > 0
			}, await.PollFixed(50*time.Millisecond))
			recordings := capture.SnapshotMetric(metrics.SessionWorkerQueueDrainCounter.Name())
			require.Len(t, recordings, 1)
			require.Equal(t, sessionWorkerQueueDrainStopped, recordings[0].Tags["outcome"])
			// A stopped drain keeps the task queued, and the queue takes tasks again.
			pm := loaded(ctx, tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
			require.NotNil(t, pm)
			queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
			require.NoError(t, addTask(ctx, tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY))
			require.Equal(t, 2, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
		})
	}

	s.Run("zero drain rate stops the drain", func() {
		t := s.T()
		ctx := t.Context()
		tv := testvars.New(t).WithNamespaceID(s.ns.ID())
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		config := s.newConfig()
		config.SessionWorkerQueueDrainMaxRatePerSecond = dynamicconfig.GetFloatPropertyFnFilteredByTaskQueue(0)
		s.matchingEngine.Stop()
		s.matchingEngine = s.newMatchingEngine(config, s.v1TaskManager, s.fairTaskManager)
		s.matchingEngine.metricsHandler = metricsHandler
		s.matchingEngine.Start()
		require.NoError(t, addTask(ctx, tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY))
		s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), gomock.Any()).Times(0)

		_, err := s.matchingEngine.DrainSessionWorkerQueue(ctx, &matchingservice.DrainSessionWorkerQueueRequest{
			NamespaceId: tv.NamespaceID().String(), TaskQueuePartition: stickyPartition(tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY),
		})
		require.NoError(t, err)

		await.RequireTrue(t, func() bool {
			return len(capture.SnapshotMetric(metrics.SessionWorkerQueueDrainCounter.Name())) > 0
		}, await.PollFixed(50*time.Millisecond))
		recordings := capture.SnapshotMetric(metrics.SessionWorkerQueueDrainCounter.Name())
		require.Len(t, recordings, 1)
		require.Equal(t, sessionWorkerQueueDrainStopped, recordings[0].Tags["outcome"])
		// No unbind was sent, so the task stays queued.
		pm := loaded(ctx, tv, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
		require.NotNil(t, pm)
		queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
		require.Equal(t, 1, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
	})

	for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		s.Run("exclusive assignment/"+taskType.String(), func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
			require.NoError(t, err)
			require.NoError(t, pm.WaitUntilInitialized(ctx))
			queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
			require.NoError(t, queue.AssignExclusiveWorker(tv.WorkflowID()))
			require.NoError(t, addTask(ctx, tv, taskType))
			s.mockHistoryClient.EXPECT().UnbindSession(gomock.Any(), gomock.Any()).Times(0)

			_, err = s.matchingEngine.DrainSessionWorkerQueue(ctx, &matchingservice.DrainSessionWorkerQueueRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueuePartition: stickyPartition(tv, taskType),
			})
			require.NoError(t, err)

			require.NoError(t, addTask(ctx, tv, taskType))
			require.Equal(t, 2, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
			require.Same(t, pm, loaded(ctx, tv, taskType))
		})
	}
}

// TestQueryWorkflowStickyWithoutSessionDirective tests that a sticky query for a workflow that is not bound to a worker
// fails at once when the queue has no recent poller, without reading the queue's metadata, as for any sticky query.
func TestQueryWorkflowStickyWithoutSessionDirective(t *testing.T) {
	t.Parallel()
	tv := testvars.New(t)
	// The strict mock fails the test on any metadata read.
	engine := &matchingEngineImpl{taskManager: persistence.NewMockTaskManager(gomock.NewController(t)), logger: log.NewTestLogger()}
	response, err := engine.QueryWorkflow(t.Context(), &matchingservice.QueryWorkflowRequest{
		NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(),
	})
	require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
	require.Nil(t, response)
	require.Empty(t, engine.partitions)
}

// TestMultiSessionQueryAdmission verifies that a query on a workflow bound to a multi-session worker waits for a worker
// that heartbeats or polled recently, even after its sticky partition was unloaded, and is reported unavailable only
// when the worker is dead, so History answers it from the normal queue. A registry failure is not a death signal.
func (s *matchingEngineSuite) TestMultiSessionQueryAdmission() {
	for _, tc := range []struct {
		name      string
		recent    bool
		unloaded  bool
		lookup    bool
		lookupErr error
		admitted  bool
	}{
		{name: "live worker without poll history", lookup: true, admitted: true},
		{name: "recent poller", recent: true, admitted: true},
		{name: "reloaded partition, worker still heartbeating", unloaded: true, lookup: true, admitted: true},
		{name: "dead worker", lookup: true, lookupErr: serviceerror.NewNotFound("worker missing")},
		{name: "namespace has no worker observations", lookup: true, lookupErr: serviceerror.NewNamespaceNotFound("empty registry")},
		{name: "reloaded partition, worker gone", unloaded: true, lookup: true, lookupErr: serviceerror.NewNotFound("worker missing")},
		{name: "registry RPC failure", lookup: true, lookupErr: serviceerror.NewUnavailable("registry unavailable")},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).
				StickyPartition(tv.StickyTaskQueue().GetName())
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
			require.NoError(t, err)
			require.NoError(t, pm.WaitUntilInitialized(ctx))
			queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
			metadata := &pollMetadata{
				workerInstanceKey: tv.WorkerInstanceKey(),
				sessionOptions:    multiSessionOptions(),
				conditions:        &matchingservice.PollConditions{NoWait: true},
			}
			_, _, err = pm.PollTask(context.WithValue(ctx, identityKey, tv.WorkerIdentity()), metadata)
			require.ErrorIs(t, err, errNoTasks)
			if !tc.recent {
				queue.RemovePoller(pollerIdentity(tv.WorkerIdentity()))
				require.False(t, stickyWorkerAvailable(pm))
			}
			if tc.lookup {
				s.mockMatchingClient.EXPECT().DescribeWorker(gomock.Any(), &matchingservice.DescribeWorkerRequest{
					NamespaceId: tv.NamespaceID().String(),
					Request:     &workflowservice.DescribeWorkerRequest{Namespace: s.ns.Name().String(), WorkerInstanceKey: partition.RpcName()},
				}).Return(&matchingservice.DescribeWorkerResponse{}, tc.lookupErr)
			}
			if tc.unloaded {
				s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
			}

			request := &matchingservice.QueryWorkflowRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(),
				QueryRequest: &workflowservice.QueryWorkflowRequest{
					Namespace: s.ns.Name().String(), Execution: tv.WorkflowExecution(),
					Query: &querypb.WorkflowQuery{QueryType: "q"},
				},
				SessionDirective: &taskqueuespb.TaskSessionDirective{},
			}
			if !tc.admitted {
				_, err := s.matchingEngine.QueryWorkflow(ctx, request)
				if _, unavailable := errors.AsType[*serviceerror.Unavailable](tc.lookupErr); unavailable {
					require.ErrorIs(t, err, tc.lookupErr)
				} else {
					require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
				}
				return
			}

			queryResult := future.NewFuture[*matchingservice.QueryWorkflowResponse]()
			go func() {
				response, err := s.matchingEngine.QueryWorkflow(ctx, request)
				queryResult.Set(response, err)
			}()
			await.Require(ctx, t, func(t *await.T) {
				current, _, err := s.matchingEngine.getTaskQueuePartitionManager(t.Context(), partition, false, loadCauseUnspecified)
				require.NoError(t, err)
				require.NotNil(t, current)
				data := &current.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl).matcher.data
				data.lock.Lock()
				defer data.lock.Unlock()
				require.Equal(t, 1, data.tasks.Len())
			}, awaitQuickly)
			require.False(t, queryResult.Ready())

			current, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
			require.NoError(t, err)
			task, _, err := current.PollTask(ctx, &pollMetadata{})
			require.NoError(t, err)
			require.NotNil(t, task)
			require.True(t, task.isQuery())
			protorequire.ProtoEqual(t, request, task.query.request)
			task.finish(nil)
			answer := payloads.EncodeString("answer")
			require.NoError(t, s.matchingEngine.RespondQueryTaskCompleted(ctx, &matchingservice.RespondQueryTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(), TaskId: task.query.taskID,
				CompletedRequest: &workflowservice.RespondQueryTaskCompletedRequest{
					CompletedType: enumspb.QUERY_RESULT_TYPE_ANSWERED, QueryResult: answer,
				},
			}, metrics.NoopMetricsHandler))
			response, err := queryResult.Get(ctx)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, &matchingservice.QueryWorkflowResponse{QueryResult: answer}, response)
		})
	}
}

// TestMultiSessionTaskAdmission verifies heartbeat lookup is an additive admission path for a busy multi-session worker,
// for workflow and activity tasks alike. History names the bound worker's instance key in the session directive, so the
// lookup also works after the sticky partition was unloaded or moved and has forgotten its pollers. Ordinary and
// exclusive destinations retain their existing rules, and lookup failures must not become worker-death signals.
func (s *matchingEngineSuite) TestMultiSessionTaskAdmission() {
	for _, tc := range []struct {
		name      string
		mode      string // how the worker polled its sticky queue
		directive string // the session directive history sends with the task
		unloaded  bool
		recent    bool
		lookup    bool
		lookupErr error
		admitted  bool
	}{
		{name: "live worker without poll history", mode: "multi-session", directive: "non-exclusive", lookup: true, admitted: true},
		{name: "missing worker", mode: "multi-session", directive: "non-exclusive", lookup: true, lookupErr: serviceerror.NewNotFound("worker missing")},
		{name: "namespace has no worker observations", mode: "multi-session", directive: "non-exclusive", lookup: true, lookupErr: serviceerror.NewNamespaceNotFound("empty registry")},
		{name: "registry RPC failure", mode: "multi-session", directive: "non-exclusive", lookup: true, lookupErr: serviceerror.NewUnavailable("registry unavailable")},
		{name: "ordinary sticky worker", mode: "ordinary"},
		{name: "exclusive worker without heartbeat", mode: "exclusive", directive: "exclusive", admitted: true},
		{name: "exclusive worker missing directive", mode: "exclusive"},
		{name: "recent multi-session poller", mode: "multi-session", directive: "non-exclusive", recent: true, admitted: true},
		{name: "reloaded partition, worker still heartbeating", mode: "multi-session", directive: "non-exclusive", unloaded: true, lookup: true, admitted: true},
		{name: "reloaded partition, worker gone", mode: "multi-session", directive: "non-exclusive", unloaded: true, lookup: true, lookupErr: serviceerror.NewNotFound("worker missing")},
	} {
		for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			s.Run(taskType.String()+"/"+tc.name, func() {
				t := s.T()
				ctx := t.Context()
				tv := testvars.New(t).WithNamespaceID(s.ns.ID())
				partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
				pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
				require.NoError(t, err)
				require.NoError(t, pm.WaitUntilInitialized(ctx))
				queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
				metadata := &pollMetadata{workerInstanceKey: tv.WorkerInstanceKey(), conditions: &matchingservice.PollConditions{NoWait: true}}
				switch tc.mode {
				case "multi-session":
					metadata.sessionOptions = multiSessionOptions()
				case "exclusive":
					require.NoError(t, queue.AssignExclusiveWorker(tv.WorkflowID()))
					metadata.sessionOptions = &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
						SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: partition.RpcName()},
					}}
				default:
					require.Equal(t, "ordinary", tc.mode)
				}
				pollCtx := context.WithValue(ctx, identityKey, tv.WorkerIdentity())
				_, _, err = pm.PollTask(pollCtx, metadata)
				require.ErrorIs(t, err, errNoTasks)
				if !tc.recent {
					// Poll history can disappear independently while the worker continues heartbeating.
					queue.RemovePoller(pollerIdentity(tv.WorkerIdentity()))
					require.False(t, stickyWorkerAvailable(pm))
				}
				if tc.lookup {
					s.mockMatchingClient.EXPECT().DescribeWorker(gomock.Any(), &matchingservice.DescribeWorkerRequest{
						NamespaceId: tv.NamespaceID().String(),
						Request:     &workflowservice.DescribeWorkerRequest{Namespace: s.ns.Name().String(), WorkerInstanceKey: partition.RpcName()},
					}).Return(&matchingservice.DescribeWorkerResponse{}, tc.lookupErr)
				}

				var sessionDirective *taskqueuespb.TaskSessionDirective
				if tc.directive != "" {
					sessionDirective = &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: tc.directive == "exclusive"}
				}
				if tc.unloaded {
					s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
				}
				var syncMatch bool
				if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
					_, syncMatch, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
						NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
						ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), SessionDirective: sessionDirective,
					})
				} else {
					_, syncMatch, err = s.matchingEngine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
						NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
						ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), SessionDirective: sessionDirective,
					})
				}
				if tc.unloaded {
					current, _, loadErr := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
					require.NoError(t, loadErr)
					require.NotNil(t, current)
					require.NotSame(t, pm, current)
				}
				require.False(t, syncMatch)
				if tc.admitted {
					require.NoError(t, err)
					require.Equal(t, 1, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
				} else {
					if _, unavailable := errors.AsType[*serviceerror.Unavailable](tc.lookupErr); unavailable {
						require.ErrorIs(t, err, tc.lookupErr)
					} else {
						require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
					}
					require.Zero(t, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
				}
				normal := newUnversionedRootQueueKey(tv.NamespaceID().String(), tv.TaskQueue().GetName(), taskType)
				require.Zero(t, s.v1TaskManager.getTaskCount(normal)+s.fairTaskManager.getTaskCount(normal))
			})
		}
	}
}

/*
TestSingleSessionRefusesOtherWorkflow tests that a single-session worker assigned to workflow A is only handed A:
 1. Adding A's workflow task to S's unassigned queue assigns S to A.
 2. Adding a workflow task of B is refused with StickyWorkerUnavailable, so History unbinds B.
 3. S's poll is handed A's task.
*/
func (s *matchingEngineSuite) TestSingleSessionRefusesOtherWorkflow() {
	t := s.T()
	ctx := t.Context()
	tv := testvars.New(t).WithNamespaceID(s.ns.ID())
	other := tv.WithWorkflowIDNumber(2)
	partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(tv.StickyTaskQueue().GetName())
	pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
	require.NoError(t, err)
	require.NoError(t, pm.WaitUntilInitialized(ctx))
	exclusive := &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: true}
	addTask := func(execution *commonpb.WorkflowExecution) error {
		_, _, err := s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
			NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: execution,
			ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute), SessionDirective: exclusive,
		})
		return err
	}

	require.NoError(t, addTask(tv.WorkflowExecution()))
	require.Equal(t, tv.WorkflowID(), pm.ExclusiveWorkerWorkflowID(), "A's task assigns S to A")
	require.ErrorAs(t, addTask(other.WorkflowExecution()), new(*serviceerrors.StickyWorkerUnavailable))

	// A single-session poll checks this node's share of the namespace's single-session queue limit.
	s.mockServiceResolver.EXPECT().MemberCount().Return(1).AnyTimes()
	var started []string
	s.mockHistoryClient.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *historyservice.RecordWorkflowTaskStartedRequest, _ ...grpc.CallOption) (*historyservice.RecordWorkflowTaskStartedResponse, error) {
			started = append(started, request.GetWorkflowExecution().GetWorkflowId())
			return &historyservice.RecordWorkflowTaskStartedResponse{
				ScheduledEventId: 7, Attempt: 1, WorkflowExecutionTaskQueue: tv.TaskQueue(), History: &historypb.History{},
			}, nil
		})
	response, err := s.matchingEngine.PollWorkflowTaskQueue(ctx, &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: tv.NamespaceID().String(),
		PollRequest: &workflowservice.PollWorkflowTaskQueueRequest{
			TaskQueue: tv.StickyTaskQueue(), Identity: tv.WorkerIdentity(),
			SessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
				SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: partition.RpcName()},
			}},
		},
	}, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	require.Equal(t, tv.WorkflowID(), response.GetWorkflowExecution().GetWorkflowId())
	require.Equal(t, []string{tv.WorkflowID()}, started)
}

// TestSingleSessionAssignmentRaceRefused tests that a task whose assignment loses the race to another workflow is
// refused with StickyWorkerUnavailable, so History unbinds it instead of retrying.
func (s *matchingEngineSuite) TestSingleSessionAssignmentRaceRefused() {
	t := s.T()
	ctx := t.Context()
	tv := testvars.New(t).WithNamespaceID(s.ns.ID())
	other := tv.WithWorkflowIDNumber(2)
	partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(tv.StickyTaskQueue().GetName())
	pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
	require.NoError(t, err)
	require.NoError(t, pm.WaitUntilInitialized(ctx))
	s.matchingEngine.testHooks = testhooks.NewTestHooks()
	testhooks.Set(s.matchingEngine.testHooks, testhooks.MatchingSingleSessionAssignmentError, func(workflowID string) error {
		if workflowID == tv.WorkflowID() {
			// The worker acquires the other workflow after A's task found the queue unassigned.
			return pm.AssignExclusiveWorker(other.WorkflowID())
		}
		return nil
	}, s.ns.ID())

	_, _, err = s.matchingEngine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
		NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
		ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute),
		SessionDirective: &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: true},
	})
	require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
	require.Equal(t, other.WorkflowID(), pm.ExclusiveWorkerWorkflowID())
}

// TestSingleSessionWorkflowAdmissionUsesRequestContext verifies exclusive tasks load and spool without a redundant assignment read.
// Persisted assignment alone cannot admit a task whose request omits the exclusive-session directive.
func (s *matchingEngineSuite) TestSingleSessionWorkflowAdmissionUsesRequestContext() {
	for _, tc := range []struct {
		name                string
		loaded, withContext bool
		metadataReads       int
	}{
		{name: "context loaded", loaded: true, withContext: true},
		{name: "context unloaded", withContext: true, metadataReads: 1},
		{name: "missing directive loaded", loaded: true},
		{name: "missing directive unloaded"},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithNamespaceID(s.ns.ID())
			partition := newTestTaskQueue(tv.NamespaceID().String(), tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition(tv.StickyTaskQueue().GetName())
			pm, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, true, loadCauseUnspecified)
			require.NoError(t, err)
			require.NoError(t, pm.WaitUntilInitialized(ctx))
			queue := pm.(*taskQueuePartitionManagerImpl).defaultQueue().(*physicalTaskQueueManagerImpl)
			require.NoError(t, queue.AssignExclusiveWorker(tv.WorkflowID()))
			require.False(t, stickyWorkerAvailable(pm))
			if !tc.loaded {
				s.matchingEngine.unloadTaskQueuePartition(pm, unloadCauseUnspecified)
			}
			data := s.v1TaskManager.getQueueDataByKey(queue.queue)
			readsBefore := data.persistenceStats().getTaskQueueCount
			request := &matchingservice.AddWorkflowTaskRequest{
				NamespaceId: tv.NamespaceID().String(), TaskQueue: tv.StickyTaskQueue(), Execution: tv.WorkflowExecution(),
				ScheduledEventId: 7, ScheduleToStartTimeout: durationpb.New(time.Minute),
			}
			if tc.withContext {
				request.SessionDirective = &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: true}
			}
			_, syncMatch, err := s.matchingEngine.AddWorkflowTask(ctx, request)
			if tc.withContext {
				require.NoError(t, err)
			} else {
				require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
			}
			require.False(t, syncMatch)
			require.Equal(t, tc.metadataReads, data.persistenceStats().getTaskQueueCount-readsBefore)
			expectedTasks := 0
			if tc.withContext {
				expectedTasks = 1
			}
			require.Equal(t, expectedTasks, s.v1TaskManager.getTaskCount(queue.queue)+s.fairTaskManager.getTaskCount(queue.queue))
			current, _, err := s.matchingEngine.getTaskQueuePartitionManager(ctx, partition, false, loadCauseUnspecified)
			require.NoError(t, err)
			if !tc.loaded && !tc.withContext {
				require.Nil(t, current)
				return
			}
			require.NotNil(t, current)
			if tc.loaded {
				require.Same(t, pm, current)
			} else {
				require.NotSame(t, pm, current)
			}
		})
	}
}
