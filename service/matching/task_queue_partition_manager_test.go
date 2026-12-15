package matching

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/clock"
	hlc "go.temporal.io/server/common/clock/hybrid_logical_clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/matching/fc"
	"go.temporal.io/server/service/matching/hooks"
	"go.temporal.io/server/service/matching/simplelimiter"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	namespaceID        = "ns-id"
	namespaceName      = "ns-name"
	taskQueueName      = "my-test-tq"
	defaultPriorityTag = "3" // MatchingTaskPriorityTag(DefaultPriorityKey) with PriorityLevels=5
)

type PartitionManagerTestSuite struct {
	suite.Suite
	protorequire.ProtoAssertions

	fairness       bool
	controller     *gomock.Controller
	userDataMgr    *mockUserDataManager
	partitionMgr   *taskQueuePartitionManagerImpl
	matchingClient *matchingservicemock.MockMatchingServiceClient
	ns             *namespace.Namespace
}

func (s *PartitionManagerTestSuite) newEagerDispatchPartitionManagerWithMetrics(
	defaultBacklogPriority priorityKey,
) (*taskQueuePartitionManagerImpl, *metricstest.Capture, func()) {
	partitionMgr := s.newEagerDispatchPartitionManager(defaultBacklogPriority, nil)
	captureHandler := metricstest.NewCaptureHandler()
	capture := captureHandler.StartCapture()
	partitionMgr.metricsHandler = metrics.GetPerTaskQueuePartitionIDScope(
		captureHandler,
		namespaceName,
		partitionMgr.partition,
		true,
		true,
		metrics.OperationTag(metrics.MatchingTaskQueuePartitionManagerScope),
	)
	partitionMgr.rateLimitManager = newRateLimitManager(partitionMgr.userDataManager, partitionMgr.config, partitionMgr.partition.TaskType())
	partitionMgr.fcManager = s.newEagerDispatchFCManager(partitionMgr)
	return partitionMgr, capture, func() { captureHandler.StopCapture(capture) }
}

func eagerDispatchResultMetrics(capture *metricstest.Capture) map[string]int64 {
	results := make(map[string]int64)
	for _, recording := range capture.SnapshotMetric(metrics.EagerDispatchResults.Name()) {
		results[recording.Tags[metrics.OutcomeTag("").Key]] += recording.Value.(int64)
	}
	return results
}

func TestTaskQueuePartitionManager_Pri_Suite(t *testing.T) {
	t.Parallel()
	suite.Run(t, &PartitionManagerTestSuite{})
}

func TestTaskQueuePartitionManager_Fair_Suite(t *testing.T) {
	t.Parallel()
	suite.Run(t, &PartitionManagerTestSuite{fairness: true})
}

func (s *PartitionManagerTestSuite) SetupTest() {
	s.ProtoAssertions = protorequire.New(s.T())
	s.controller = gomock.NewController(s.T())
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)

	ns, registry := createMockNamespaceCache(s.controller, namespace.Name(namespaceName))
	s.ns = ns
	config := defaultTestConfig()
	if s.fairness {
		useFairness(config)
	}

	s.matchingClient = matchingservicemock.NewMockMatchingServiceClient(s.controller)
	s.matchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()
	engine := createTestMatchingEngine(logger, s.controller, config, s.matchingClient, registry)

	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()
	tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, ns.Name())
	s.userDataMgr = &mockUserDataManager{}

	pm, err := newTaskQueuePartitionManager(engine, ns, partition, tqConfig, logger, logger, metrics.NoopMetricsHandler, s.userDataMgr)
	s.NoError(err)
	s.partitionMgr = pm
	engine.Start()
	pm.Start()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = pm.WaitUntilInitialized(ctx)
	s.NoError(err)
}

func (s *PartitionManagerTestSuite) TestAddTask_Forwarded() {
	_, _, err := s.partitionMgr.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
		forwardInfo: &taskqueuespb.TaskForwardInfo{SourcePartition: "another-partition"},
	})
	s.Equal(errRemoteSyncMatchFailed, err)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatch() {
	items, err := s.partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{
			Count:    2,
			Priority: &commonpb.Priority{PriorityKey: 3, FairnessKey: "key"},
		},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{{GrantedCount: 2}}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchValidation() {
	tests := []struct {
		name string
		item *matchingservice.GrantEagerDispatchRequest_Item
	}{
		{
			name: "zero count",
			item: &matchingservice.GrantEagerDispatchRequest_Item{},
		},
		{
			name: "negative count",
			item: &matchingservice.GrantEagerDispatchRequest_Item{Count: -1},
		},
		{
			name: "invalid version",
			item: &matchingservice.GrantEagerDispatchRequest_Item{
				Count:   1,
				Version: &deploymentspb.WorkerDeploymentVersion{},
			},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			_, err := s.partitionMgr.GrantEagerDispatch(
				context.Background(),
				[]*matchingservice.GrantEagerDispatchRequest_Item{test.item},
			)
			s.Require().Error(err)
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
		})
	}
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchChecksPhysicalQueueBacklogPriority() {
	partitionMgr := s.newEagerDispatchPartitionManager(s.partitionMgr.config.DefaultPriorityKey, nil)

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 2}},
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 3}},
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 4}},
		{Count: 1},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{
		{GrantedCount: 1},
		{},
		{},
		{},
	}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchChecksDefaultBacklogByVersion() {
	partitionMgr := s.newEagerDispatchPartitionManager(
		s.partitionMgr.config.DefaultPriorityKey,
		map[PhysicalTaskQueueVersion]priorityKey{
			{deploymentSeriesName: "deployment", buildId: "current"}: 0,
			{deploymentSeriesName: "deployment", buildId: "ramping"}: 0,
			{deploymentSeriesName: "deployment", buildId: "old"}:     0,
		},
	)
	s.addRoutingConfigUserData("deployment", "current", "ramping", 0)

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: int32(partitionMgr.config.DefaultPriorityKey)},
			Version:  workerDeploymentVersion("ramping"),
		},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{{GrantedCount: 1}}, items)

	s.addRoutingConfigUserData("deployment", "current", "ramping", 50)

	items, err = partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: 2},
			Version:  workerDeploymentVersion("current"),
		},
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: 3},
			Version:  workerDeploymentVersion("current"),
		},
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: 4},
			Version:  workerDeploymentVersion("current"),
		},
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: 3},
			Version:  workerDeploymentVersion("ramping"),
		},
		{
			Count:    1,
			Priority: &commonpb.Priority{PriorityKey: 3},
			Version:  workerDeploymentVersion("old"),
		},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{
		{GrantedCount: 1},
		{},
		{},
		{},
		{GrantedCount: 1},
	}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchChecksVersionBacklog() {
	version := workerDeploymentVersion("old")
	partitionMgr := s.newEagerDispatchPartitionManager(
		0,
		map[PhysicalTaskQueueVersion]priorityKey{
			{deploymentSeriesName: "deployment", buildId: "old"}: s.partitionMgr.config.DefaultPriorityKey,
		},
	)

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 2}, Version: version},
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 3}, Version: version},
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 4}, Version: version},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{
		{GrantedCount: 1},
		{},
		{},
	}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchReturnsPartialRateLimitGrant() {
	partitionMgr := s.newRateLimitedEagerDispatchPartitionManager()

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 3},
		{Count: 1},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{
		{GrantedCount: 1},
		{},
	}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchGrantsHigherPriorityFirst() {
	partitionMgr := s.newEagerDispatchPartitionManager(0, nil)
	partitionMgr.rateLimitManager = &rateLimitManager{
		config: partitionMgr.config,

		wholeQueueLimit: simplelimiter.MakeParams(1, 0),
	}
	partitionMgr.fcManager = s.newEagerDispatchFCManager(partitionMgr)

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 4}},
		{Count: 1, Priority: &commonpb.Priority{PriorityKey: 2}},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{
		{},
		{GrantedCount: 1},
	}, items)
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchMetrics() {
	tests := []struct {
		name            string
		backlogPriority priorityKey
		configure       func(*rateLimitManager)
		items           []*matchingservice.GrantEagerDispatchRequest_Item
		expectedError   bool
		expectedRequest int64
		expectedResults map[string]int64
	}{
		{
			name: "granted",
			items: []*matchingservice.GrantEagerDispatchRequest_Item{
				{Count: 2},
				{Count: 3},
			},
			expectedRequest: 5,
			expectedResults: map[string]int64{eagerDispatchOutcomeGranted: 5},
		},
		{
			name:            "backlog",
			backlogPriority: 2,
			items: []*matchingservice.GrantEagerDispatchRequest_Item{
				{Count: 3, Priority: &commonpb.Priority{PriorityKey: 3}},
			},
			expectedRequest: 3,
			expectedResults: map[string]int64{eagerDispatchOutcomeBacklog: 3},
		},
		{
			name: "general rate limit",
			configure: func(rateLimitManager *rateLimitManager) {
				rateLimitManager.wholeQueueLimit = simplelimiter.MakeParams(1, 0)
			},
			items: []*matchingservice.GrantEagerDispatchRequest_Item{
				{Count: 3},
			},
			expectedRequest: 3,
			expectedResults: map[string]int64{
				eagerDispatchOutcomeGranted:   1,
				eagerDispatchOutcomeRateLimit: 2,
			},
		},
		{
			name: "per-key rate limit",
			configure: func(rateLimitManager *rateLimitManager) {
				rateLimitManager.perKeyLimit = simplelimiter.MakeParams(1, 0)
			},
			items: []*matchingservice.GrantEagerDispatchRequest_Item{
				{Count: 3, Priority: &commonpb.Priority{FairnessKey: "key"}},
			},
			expectedRequest: 3,
			expectedResults: map[string]int64{
				eagerDispatchOutcomeGranted:   1,
				eagerDispatchOutcomeRateLimit: 2,
			},
		},
		{
			name: "error",
			items: []*matchingservice.GrantEagerDispatchRequest_Item{
				{Count: 3, Version: &deploymentspb.WorkerDeploymentVersion{}},
			},
			expectedError:   true,
			expectedRequest: 3,
			expectedResults: map[string]int64{eagerDispatchOutcomeError: 3},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			partitionMgr, capture, cleanup := s.newEagerDispatchPartitionManagerWithMetrics(test.backlogPriority)
			defer cleanup()
			if test.configure != nil {
				test.configure(partitionMgr.rateLimitManager)
			}

			_, err := partitionMgr.GrantEagerDispatch(context.Background(), test.items)
			if test.expectedError {
				s.Require().Error(err)
			} else {
				s.Require().NoError(err)
			}

			requestMetrics := capture.SnapshotMetric(metrics.EagerDispatchRequests.Name())
			s.Require().Len(requestMetrics, 1)
			s.Equal(test.expectedRequest, requestMetrics[0].Value)
			s.Equal(namespaceName, requestMetrics[0].Tags[metrics.NamespaceTag("").Key])
			s.Equal(taskQueueName, requestMetrics[0].Tags[metrics.UnsafeTaskQueueTag("").Key])
			taskQueueTypeTag := metrics.TaskQueueTypeTag(partitionMgr.partition.TaskType())
			s.Equal(taskQueueTypeTag.Value, requestMetrics[0].Tags[taskQueueTypeTag.Key])
			partitionTag := metrics.PartitionTag(partitionMgr.partition.MetricTag(true))
			s.Equal(partitionTag.Value, requestMetrics[0].Tags[partitionTag.Key])
			s.Equal(
				metrics.MatchingTaskQueuePartitionManagerScope,
				requestMetrics[0].Tags[metrics.OperationTag("").Key],
			)
			s.Equal(test.expectedResults, eagerDispatchResultMetrics(capture))
		})
	}
}

func (s *PartitionManagerTestSuite) TestGrantEagerDispatchValidationDoesNotConsumeTokens() {
	partitionMgr := s.newRateLimitedEagerDispatchPartitionManager()

	_, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 1},
		{Count: 0}, // this causes the whole request to fail, so the previous item does not consume tokens
	})
	s.Require().Error(err)
	var invalidArgument *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArgument)

	items, err := partitionMgr.GrantEagerDispatch(context.Background(), []*matchingservice.GrantEagerDispatchRequest_Item{
		{Count: 1},
	})
	s.Require().NoError(err)
	s.Require().Equal([]*matchingservice.GrantEagerDispatchResponse_Item{{GrantedCount: 1}}, items)
}

func (s *PartitionManagerTestSuite) TestAddTaskNoRules_NoVersionDirective() {
	s.validateAddTask("", false, nil, nil)
	s.validatePollTask("", false)

	// a poller with non-empty build ID should go to unversioned queue when useVersioning=false
	s.validateAddTask("", false, nil, nil)
	s.validatePollTask("buildXYZ", false)
}

func (s *PartitionManagerTestSuite) TestAddTaskNoRules_AssignedTask() {
	bld := "buildXYZ"
	s.validateAddTask("", false, nil, worker_versioning.MakeBuildIdDirective(bld))
	s.validatePollTask(bld, true)
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_MultipleBuildIds() {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// adding multiple tasks to queues with different buildIds
	bld1 := "build1"
	bld2 := "build2"
	s.validateAddTask("", false, nil, worker_versioning.MakeBuildIdDirective(bld1))
	s.validateAddTask("", false, nil, worker_versioning.MakeBuildIdDirective(bld2))
	buildIds := make(map[string]bool)
	buildIds[bld1] = true
	buildIds[bld2] = true

	// validating TQ Stats
	resp, err := s.partitionMgr.Describe(ctx, buildIds, false, true, true, false, false)
	s.NoError(err)
	s.Equal(2, len(resp.VersionsInfoInternal))

	// validate PhysicalTaskQueueInfo structures
	info1 := resp.VersionsInfoInternal[bld1].GetPhysicalTaskQueueInfo()
	s.NotNil(info1)
	info2 := resp.VersionsInfoInternal[bld2].GetPhysicalTaskQueueInfo()
	s.NotNil(info2)
	// check rate manually
	s.Greater(info1.TaskQueueStats.TasksAddRate, float32(0))
	s.Greater(info2.TaskQueueStats.TasksAddRate, float32(0))
	// reset so we can compare the rest exactly
	info1.TaskQueueStats.TasksAddRate = 0
	info1.TaskQueueStatsByPriorityKey[3].TasksAddRate = 0
	info2.TaskQueueStats.TasksAddRate = 0
	info2.TaskQueueStatsByPriorityKey[3].TasksAddRate = 0

	expectedPhysicalTQInfo := &taskqueuespb.PhysicalTaskQueueInfo{
		Pollers: nil, // no pollers polling
		TaskQueueStats: &taskqueuepb.TaskQueueStats{
			ApproximateBacklogAge:   durationpb.New(0),
			ApproximateBacklogCount: 1,
		},
		TaskQueueStatsByPriorityKey: map[int32]*taskqueuepb.TaskQueueStats{
			3: {
				ApproximateBacklogAge:   durationpb.New(0),
				ApproximateBacklogCount: 1,
			},
		},
	}
	s.ProtoEqual(expectedPhysicalTQInfo, resp.VersionsInfoInternal[bld1].PhysicalTaskQueueInfo)
	s.ProtoEqual(expectedPhysicalTQInfo, resp.VersionsInfoInternal[bld2].PhysicalTaskQueueInfo)

	// adding pollers
	s.validatePollTask(bld1, true)
	s.validatePollTask(bld2, true)

	// fresher call of the describe API
	resp, err = s.partitionMgr.Describe(ctx, buildIds, false, true, true, true, false)
	s.NoError(err)

	// validate TQ internal statistics (not exposed via public API)
	var status0 *taskqueuespb.InternalTaskQueueStatus
	if s.fairness {
		status0 = &taskqueuespb.InternalTaskQueueStatus{
			FairReadLevel:           fairLevel{pass: 1000, id: 1}.toProto(),
			FairAckLevel:            fairLevel{}.toProto(),
			TaskIdBlock:             &taskqueuepb.TaskIdBlock{StartId: 2, EndId: 100000},
			LoadedTasks:             1,
			FairMaxReadLevel:        fairLevel{pass: 1000, id: 1}.toProto(),
			ApproximateBacklogCount: 1,
		}
	} else {
		status0 = &taskqueuespb.InternalTaskQueueStatus{
			ReadLevel:               1,
			AckLevel:                0,
			TaskIdBlock:             &taskqueuepb.TaskIdBlock{StartId: 2, EndId: 100000},
			LoadedTasks:             1,
			MaxReadLevel:            1,
			ApproximateBacklogCount: 1,
		}
	}

	// Fresh migrating queues briefly expose a draining backlog in their internal
	// status; only the active (non-draining) backlog is relevant here.
	status1 := activeInternalStatus(resp.VersionsInfoInternal[bld1].PhysicalTaskQueueInfo.GetInternalTaskQueueStatus())
	s.Equal(1, len(status1))
	s.ProtoEqual(status0, status1[0])
	status2 := activeInternalStatus(resp.VersionsInfoInternal[bld2].PhysicalTaskQueueInfo.GetInternalTaskQueueStatus())
	s.Equal(1, len(status2))
	s.ProtoEqual(status0, status2[0])
}

func TestDescribeSkipMarkAlive(t *testing.T) {
	controller := gomock.NewController(t)
	physicalQueue := NewMockphysicalTaskQueueManager(controller)
	physicalQueue.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).Times(2)
	physicalQueue.EXPECT().GetInternalTaskQueueStatus().Return(nil).Times(2)
	physicalQueue.EXPECT().MarkAlive().Times(1)

	const buildID = "build-id"
	pm := &taskQueuePartitionManagerImpl{
		partition: tqid.MustNormalPartitionFromRpcName(
			taskQueueName,
			namespaceID,
			enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		),
		versionedQueues: map[PhysicalTaskQueueVersion]physicalTaskQueueManager{
			{buildId: buildID}: physicalQueue,
		},
		userDataManager: &mockUserDataManager{},
	}
	buildIDs := map[string]bool{buildID: true}

	_, err := pm.Describe(context.Background(), buildIDs, false, false, false, true, true)
	require.NoError(t, err)
	_, err = pm.Describe(context.Background(), buildIDs, false, false, false, true, false)
	require.NoError(t, err)
}

// activeInternalStatus filters out any draining backlog entries, leaving only
// the active backlog(s). Migrating queues transiently report a draining backlog
// alongside the active one.
func activeInternalStatus(status []*taskqueuespb.InternalTaskQueueStatus) []*taskqueuespb.InternalTaskQueueStatus {
	active := make([]*taskqueuespb.InternalTaskQueueStatus, 0, len(status))
	for _, st := range status {
		if !st.Draining {
			active = append(active, st)
		}
	}
	return active
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_UnloadedVersionedQueues() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// adding a task to a versioned queue
	bld := "buildXYZ"
	s.validateAddTask("", false, nil, worker_versioning.MakeBuildIdDirective(bld))
	buildIds := make(map[string]bool)
	buildIds[bld] = true

	// task is backlogged in the source queue so it is loaded by now
	sourceQ, err := s.partitionMgr.getVersionedQueue(ctx, "", bld, nil, false)
	s.NoError(err)
	s.NotNil(sourceQ)

	// unload sourceQ
	s.partitionMgr.unloadPhysicalQueue(sourceQ, unloadCauseUnspecified)

	s.describeStatsEventually(buildIds, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		// 1 task in the backlog
		stats := resp.VersionsInfoInternal[bld].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		return stats != nil && stats.GetApproximateBacklogCount() == 1
	})
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_CurrentAndRampingSplitDefaultBacklog() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	const (
		deploymentName = "foo"
		currentBuildID = "A"
		rampingBuildID = "B"
		rampPct        = float32(30)
	)

	// Seed user data with deployment routing config that marks current/ramping.
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        currentBuildID,
									},
									RampingDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        rampingBuildID,
									},
									RampingVersionPercentage:            rampPct,
									RampingVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
									RampingVersionPercentageChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
									CurrentVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
								},
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
									rampingBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}

	err := s.partitionMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	dQueue := s.partitionMgr.defaultQueue()
	// Backlog 10 tasks in the unversioned/default queue.
	for i := range 10 {
		err := dQueue.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-%d", i),
		})
		s.Require().NoError(err)
	}

	currentQ, err := s.partitionMgr.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.NoError(err)

	// Make this a pinned task so that it goes to the current versioned queue.
	err = currentQ.SpoolTask(&persistencespb.TaskInfo{
		NamespaceId: namespaceID,
		RunId:       "run",
		WorkflowId:  "wf-current-extra",
		VersionDirective: &taskqueuespb.TaskVersionDirective{
			Behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			DeploymentVersion: &deploymentspb.WorkerDeploymentVersion{
				DeploymentName: deploymentName,
				BuildId:        currentBuildID,
			},
			RevisionNumber: 1,
		},
	})
	s.Require().NoError(err)

	buildIds := map[string]bool{
		worker_versioning.BuildIDToStringV32(deploymentName, currentBuildID): true,
		worker_versioning.BuildIDToStringV32(deploymentName, rampingBuildID): true,
		"": true, // also request unversioned stats; it should have the attributed portion removed
	}

	currentKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)
	rampingKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: rampingBuildID},
	)

	s.describeStatsEventually(buildIds, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		currentStats := resp.VersionsInfoInternal[currentKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		rampingStats := resp.VersionsInfoInternal[rampingKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		unversionedStats := resp.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()

		// 7 unversioned tasks + 1 pinned task
		if currentStats.GetApproximateBacklogCount() != 8 {
			return false
		}
		// 3 unversioned tasks
		if rampingStats.GetApproximateBacklogCount() != 3 {
			return false
		}
		// 0 unversioned tasks after subtraction
		return unversionedStats.GetApproximateBacklogCount() == 0
	})
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_OneUnversionedTask_OverAttributesToCurrentAndRamping() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
		rampingBuildID = "B"
		rampPct        = float32(30)
	)

	// Seed user data with deployment routing config that marks current/ramping.
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        currentBuildID,
									},
									RampingDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        rampingBuildID,
									},
									RampingVersionPercentage:            rampPct,
									RampingVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
									RampingVersionPercentageChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
									CurrentVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
								},
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
									rampingBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := s.partitionMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	// Backlog exactly 1 task in the unversioned/default queue.
	err = s.partitionMgr.defaultQueue().SpoolTask(&persistencespb.TaskInfo{
		NamespaceId: namespaceID,
		RunId:       "run",
		WorkflowId:  "wf-single",
	})
	s.Require().NoError(err)

	buildIds := map[string]bool{
		worker_versioning.BuildIDToStringV32(deploymentName, currentBuildID): true,
		worker_versioning.BuildIDToStringV32(deploymentName, rampingBuildID): true,
		"": true, // also request unversioned stats; it should have the attributed portion removed
	}

	currentKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)
	rampingKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: rampingBuildID},
	)

	s.describeStatsEventually(buildIds, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		currentStats := resp.VersionsInfoInternal[currentKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		rampingStats := resp.VersionsInfoInternal[rampingKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		unversionedStats := resp.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()

		return currentStats.GetApproximateBacklogCount() == 1 &&
			rampingStats.GetApproximateBacklogCount() == 1 &&
			unversionedStats.GetApproximateBacklogCount() == 0
	})
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_OnlyCurrentNoRampingTakesAllUnversionedBacklog() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
	)

	// Seed user data with deployment routing config that marks only current (no ramping).
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        currentBuildID,
									},
									RampingDeploymentVersion:            nil,
									RampingVersionPercentage:            0,
									CurrentVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
									RampingVersionPercentageChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
								},
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := s.partitionMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	dQueue := s.partitionMgr.defaultQueue()
	// Backlog 10 tasks in the unversioned/default queue.
	for i := range 10 {
		err = dQueue.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-only-current-%d", i),
		})
		s.Require().NoError(err)
	}

	buildIds := map[string]bool{
		worker_versioning.BuildIDToStringV32(deploymentName, currentBuildID): true,
		"": true,
	}

	currentKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)

	s.describeStatsEventually(buildIds, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		currentStats := resp.VersionsInfoInternal[currentKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		unversionedStats := resp.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		if currentStats == nil || unversionedStats == nil {
			return false
		}
		// With only current (no ramping), all unversioned backlog is attributed to current.
		return currentStats.GetApproximateBacklogCount() == 10 && unversionedStats.GetApproximateBacklogCount() == 0
	})
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_OnlyRampingNoCurrentSplitsUnversionedBacklog() {
	const (
		deploymentName = "foo"
		rampingBuildID = "B"
		rampPct        = float32(30)
	)

	// Seed user data with deployment routing config that marks only ramping (no current).
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: nil,
									RampingDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        rampingBuildID,
									},
									RampingVersionPercentage:            rampPct,
									CurrentVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
									RampingVersionChangedTime:           timestamppb.New(time.Now().Add(-1 * time.Hour)),
									RampingVersionPercentageChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
								},
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									rampingBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := s.partitionMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	dQueue := s.partitionMgr.defaultQueue()
	// Backlog 10 tasks in the unversioned/default queue.
	for i := range 10 {
		err = dQueue.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-only-ramp-%d", i),
		})
		s.Require().NoError(err)
	}

	buildIds := map[string]bool{
		worker_versioning.BuildIDToStringV32(deploymentName, rampingBuildID): true,
		"": true,
	}

	rampingKey := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: rampingBuildID},
	)

	s.describeStatsEventually(buildIds, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		rampingStats := resp.VersionsInfoInternal[rampingKey].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		unversionedStats := resp.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		return rampingStats.GetApproximateBacklogCount() == 3 && unversionedStats.GetApproximateBacklogCount() == 7
	})
}

func (s *PartitionManagerTestSuite) TestDescribeTaskQueuePartition_UnversionedDoesNotDoubleCount() {
	// Current is unversioned (no current/ramping deployment versions set).
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							"foo": {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: nil,
									RampingDeploymentVersion: nil,
									RampingVersionPercentage: 0,
								},
							},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := s.partitionMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	dQueue := s.partitionMgr.defaultQueue()
	// Backlog 5 tasks in the unversioned/default queue.
	for i := range 5 {
		err = dQueue.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-uv-%d", i),
		})
		s.Require().NoError(err)
	}

	s.describeStatsEventually(map[string]bool{"": true}, false, false, false, func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool {
		uvStats := resp.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
		return uvStats != nil && uvStats.GetApproximateBacklogCount() == 5
	})
}

// latestLogicalBacklogCount returns the most recent approximate_backlog_count
// recording for the given worker_version and task_priority tag values.
func latestLogicalBacklogCount(snap map[string][]*metricstest.CapturedRecording, workerVersion, priorityTag string) (float64, bool) {
	var latest float64
	found := false
	for _, rec := range snap[metrics.ApproximateBacklogCount.Name()] {
		if rec.Tags["worker_version"] == workerVersion && rec.Tags[metrics.TaskPriorityTagName] == priorityTag {
			latest = rec.Value.(float64)
			found = true
		}
	}
	return latest, found
}

// latestLogicalBacklogCountsByPriority returns the most recent approximate_backlog_count recording
// for the given worker_version tag value, per task_priority tag value.
func latestLogicalBacklogCountsByPriority(snap map[string][]*metricstest.CapturedRecording, workerVersion string) map[string]float64 {
	return latestLogicalBacklogByPriority(snap, metrics.ApproximateBacklogCount.Name(), workerVersion)
}

// latestLogicalBacklogAgesByPriority is latestLogicalBacklogCountsByPriority for approximate_backlog_age_seconds.
func latestLogicalBacklogAgesByPriority(snap map[string][]*metricstest.CapturedRecording, workerVersion string) map[string]float64 {
	return latestLogicalBacklogByPriority(snap, metrics.ApproximateBacklogAgeSeconds.Name(), workerVersion)
}

func latestLogicalBacklogByPriority(snap map[string][]*metricstest.CapturedRecording, metricName, workerVersion string) map[string]float64 {
	latest := make(map[string]float64)
	for _, rec := range snap[metricName] {
		if rec.Tags["worker_version"] == workerVersion {
			latest[rec.Tags[metrics.TaskPriorityTagName]] = rec.Value.(float64)
		}
	}
	return latest
}

// backlogWriteGate pauses the first non-zero approximate_backlog_count write made through a wrapped
// metrics handler after arm is called, until open is called. written is closed once that write is done.
// While the logical backlog emitter is enabled, physical queues record physical_approximate_backlog_count
// instead, so the paused write is always the emitter's.
type backlogWriteGate struct {
	armed   atomic.Bool
	once    sync.Once
	paused  chan struct{}
	release chan struct{}
	written chan struct{}
	opened  sync.Once
}

func newBacklogWriteGate() *backlogWriteGate {
	return &backlogWriteGate{paused: make(chan struct{}), release: make(chan struct{}), written: make(chan struct{})}
}

func (g *backlogWriteGate) arm() { g.armed.Store(true) }

func (g *backlogWriteGate) open() { g.opened.Do(func() { close(g.release) }) }

func (g *backlogWriteGate) wrap(h metrics.Handler) metrics.Handler {
	return gatedMetricsHandler{Handler: h, gate: g}
}

type gatedMetricsHandler struct {
	metrics.Handler
	gate *backlogWriteGate
}

func (h gatedMetricsHandler) WithTags(tags ...metrics.Tag) metrics.Handler {
	return gatedMetricsHandler{Handler: h.Handler.WithTags(tags...), gate: h.gate}
}

func (h gatedMetricsHandler) Gauge(name string) metrics.GaugeIface {
	gauge := h.Handler.Gauge(name)
	if name != metrics.ApproximateBacklogCount.Name() {
		return gauge
	}
	return gatedGauge{GaugeIface: gauge, gate: h.gate}
}

type gatedGauge struct {
	metrics.GaugeIface
	gate *backlogWriteGate
}

func (g gatedGauge) Record(v float64, tags ...metrics.Tag) {
	var paused bool
	if v != 0 && g.gate.armed.Load() {
		g.gate.once.Do(func() {
			paused = true
			close(g.gate.paused)
			<-g.gate.release
		})
	}
	g.GaugeIface.Record(v, tags...)
	if paused {
		close(g.gate.written)
	}
}

// latestLogicalBacklogAge returns the most recent approximate_backlog_age_seconds
// recording for the given worker_version and task_priority tag values.
func latestLogicalBacklogAge(snap map[string][]*metricstest.CapturedRecording, workerVersion, priorityTag string) (float64, bool) {
	var latest float64
	found := false
	for _, rec := range snap[metrics.ApproximateBacklogAgeSeconds.Name()] {
		if rec.Tags["worker_version"] == workerVersion && rec.Tags[metrics.TaskPriorityTagName] == priorityTag {
			latest = rec.Value.(float64)
			found = true
		}
	}
	return latest, found
}

func (s *PartitionManagerTestSuite) TestEphemeralDataChanged_UpdatesRateLimitPartitionCount() {
	rlm := s.partitionMgr.rateLimitManager
	configured := rlm.GetNumReadPartitionsForTesting()
	// The user data manager merges ephemeral data and then notifies the partition manager.
	scaleChanged := func(scale *taskqueuespb.PartitionScaleInfo) {
		s.userDataMgr.setPartitionScale(scale)
		s.partitionMgr.ephemeralDataChanged(&taskqueuespb.EphemeralData{Scale: scale})
	}

	scaleChanged(&taskqueuespb.PartitionScaleInfo{Read: 8, Write: 6})
	s.Equal(8, rlm.GetNumReadPartitionsForTesting())

	// invalid scale info falls back to dynamic config
	scaleChanged(&taskqueuespb.PartitionScaleInfo{Read: 4, Write: 6})
	s.Equal(configured, rlm.GetNumReadPartitionsForTesting())

	scaleChanged(&taskqueuespb.PartitionScaleInfo{Read: 8, Write: 8})
	s.Equal(8, rlm.GetNumReadPartitionsForTesting())

	// missing scale info falls back to dynamic config
	scaleChanged(nil)
	s.Equal(configured, rlm.GetNumReadPartitionsForTesting())
}

func (s *PartitionManagerTestSuite) TestPartitionScaleChangeRefreshesLimiters() {
	const rps = 20
	pm, userData, queue := s.newPartitionManagerForRateChange()
	// The partition count only matters with a limit set via API or by workers. UserDataChanged
	// on the rate limit manager alone doesn't notify queues.
	userData.data = &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {Config: &taskqueuepb.TaskQueueConfig{
				QueueRateLimit: &taskqueuepb.RateLimitConfig{RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rps}},
			}},
		},
	}}
	pm.rateLimitManager.UserDataChanged()
	s.Require().NotEqual(8, pm.rateLimitManager.GetNumReadPartitionsForTesting())

	queue.EXPECT().RefreshLimiters().Do(func() {
		s.Equal(8, pm.rateLimitManager.GetNumReadPartitionsForTesting())
		s.requireQueueRateLimit(pm.rateLimitManager, rps)
	}).Times(1)

	scale := &taskqueuespb.PartitionScaleInfo{Read: 8, Write: 8}
	userData.setPartitionScale(scale)
	s.T().Cleanup(func() { userData.setPartitionScale(nil) })
	pm.ephemeralDataChanged(&taskqueuespb.EphemeralData{Scale: scale})
}

func (s *PartitionManagerTestSuite) TestEphemeralDataChanged_StickyIgnoresScale() {
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	sticky := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition("sticky-name")
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	tqConfig := newTaskQueueConfig(sticky.TaskQueue(), s.partitionMgr.engine.config, s.ns.Name())
	scale := &taskqueuespb.PartitionScaleInfo{Read: 8, Write: 8}
	userData := &mockUserDataManager{scaleInfo: scale}
	pm, err := newTaskQueuePartitionManager(s.partitionMgr.engine, s.ns, sticky, tqConfig, logger, logger, metrics.NoopMetricsHandler, userData)
	s.Require().NoError(err)
	pm.rateLimitManager.Start()
	defer pm.rateLimitManager.Stop()
	// pm is never initialized, and sticky partitions wait for initialization before handling
	// backlog data. Fail initialization so that ephemeralDataChanged returns.
	pm.defaultQueueFuture.Set(nil, errors.New("not initialized"))
	configured := pm.rateLimitManager.GetNumReadPartitionsForTesting()

	// sticky queues receive the normal workflow queue's ephemeral data, including its scale
	pm.ephemeralDataChanged(&taskqueuespb.EphemeralData{Scale: scale})
	s.Equal(configured, pm.rateLimitManager.GetNumReadPartitionsForTesting())
}

// addRoutingConfigUserData sets up deployment user data with a current version and an optional
// ramping version. Pass "" for rampingBuildID to omit ramping. Note, this only adds the routing config
// for the Workflow Task Queue Type.
func (s *PartitionManagerTestSuite) addRoutingConfigUserData(deploymentName, currentBuildID, rampingBuildID string, rampPct float32) {
	routingConfig := &deploymentpb.RoutingConfig{
		CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
			DeploymentName: deploymentName,
			BuildId:        currentBuildID,
		},
		CurrentVersionChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
	}
	versions := map[string]*deploymentspb.WorkerDeploymentVersionData{
		currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
	}
	if rampingBuildID != "" {
		routingConfig.RampingDeploymentVersion = &deploymentpb.WorkerDeploymentVersion{
			DeploymentName: deploymentName,
			BuildId:        rampingBuildID,
		}
		routingConfig.RampingVersionPercentage = rampPct
		routingConfig.RampingVersionChangedTime = timestamppb.New(time.Now().Add(-1 * time.Hour))
		routingConfig.RampingVersionPercentageChangedTime = timestamppb.New(time.Now().Add(-1 * time.Hour))
		versions[rampingBuildID] = &deploymentspb.WorkerDeploymentVersionData{RevisionNumber: 1, UpdateTime: timestamppb.Now()}
	}
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: routingConfig,
								Versions:      versions,
							},
						},
					},
				},
			},
		},
	}
}

// spoolDefaultTasks spools n tasks to the partition manager's default queue.
func (s *PartitionManagerTestSuite) spoolDefaultTasks(pm *taskQueuePartitionManagerImpl, n int) {
	dQueue := pm.defaultQueue()
	for i := range n {
		err := dQueue.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-%d", i),
		})
		s.Require().NoError(err)
	}
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_NoVersioning() {
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime: 1 * time.Minute,
	})
	defer cleanup()

	s.spoolDefaultTasks(pm, 5)

	// Wait for backlog stats to stabilize, then emit logical metrics. Both the count and
	// the age gauge are emitted per priority under the default task_priority tag.
	s.Require().Eventually(func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		pm.fetchAndEmitLogicalBacklogMetrics(ctx)

		snap := capture.Snapshot()
		count, ok := latestLogicalBacklogCount(snap, "__unversioned__", defaultPriorityTag)
		if !ok || count != float64(5) {
			return false
		}
		_, ageOk := latestLogicalBacklogAge(snap, "__unversioned__", defaultPriorityTag)
		return ageOk
	}, 2*time.Second, 50*time.Millisecond)
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_InFlightWriteDoesNotOutliveStop() {
	gate := newBacklogWriteGate()
	defer gate.open()
	// The test stops pm itself, so the returned cleanup (which also stops it) isn't used.
	pm, capture, _ := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:                   1 * time.Minute,
		backlogMetricsEmitInterval: 10 * time.Millisecond,
		wrapMetricsHandler:         gate.wrap,
	})
	s.spoolDefaultTasks(pm, 5)

	// Pause the emitter's write of the backlog, stop the partition, then let the write through.
	gate.arm()
	<-gate.paused
	pm.Stop(unloadCauseUnspecified)
	gate.open()
	<-gate.written

	await.RequireTrue(s.T(), func() bool {
		counts := latestLogicalBacklogCountsByPriority(capture.Snapshot(), "__unversioned__")
		for _, count := range counts {
			if count != 0 {
				return false
			}
		}
		return len(counts) > 0
	}, await.Timeout(2*time.Second), await.PollFixed(10*time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_AttributedSeriesZeroedOnStop() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
		priorityKey    = 1 // not the default, so the current version's queue has no subqueue for it
	)
	s.addRoutingConfigUserData(deploymentName, currentBuildID, "", 0)

	// The test stops pm itself, so the returned cleanup (which also stops it) isn't used.
	pm, capture, _ := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:                   1 * time.Minute,
		backlogMetricsEmitInterval: 10 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, currentVersionTag := s.loadCurrentVersionWithAttributedBacklog(ctx, pm, deploymentName, currentBuildID, priorityKey)

	attributedPriority := metrics.MatchingTaskPriorityTag(priorityKey).Value
	await.RequireTrue(s.T(), func() bool {
		return latestLogicalBacklogCountsByPriority(capture.Snapshot(), currentVersionTag)[attributedPriority] > 0
	}, await.PollFixed(10*time.Millisecond))

	pm.Stop(unloadCauseUnspecified)

	await.RequireTrue(s.T(), func() bool {
		for _, count := range latestLogicalBacklogCountsByPriority(capture.Snapshot(), currentVersionTag) {
			if count != 0 {
				return false
			}
		}
		return true
	}, await.Timeout(2*time.Second), await.PollFixed(10*time.Millisecond))
}

// loadCurrentVersionWithAttributedBacklog spools tasks at priorityKey onto the unversioned queue and loads
// the (empty) current version's queue, so the emitter reports that version with backlog it only has
// through attribution. Returns the loaded queue and its worker_version tag value.
func (s *PartitionManagerTestSuite) loadCurrentVersionWithAttributedBacklog(
	ctx context.Context,
	pm *taskQueuePartitionManagerImpl,
	deploymentName, currentBuildID string,
	priorityKey int32,
) (physicalTaskQueueManager, string) {
	for i := range 4 {
		err := pm.defaultQueue().SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-%d", i),
			Priority:    &commonpb.Priority{PriorityKey: priorityKey},
		})
		s.Require().NoError(err)
	}
	// The emitter can't describe the version until its queue is initialized.
	currentQ, err := pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.Require().NoError(err)
	s.Require().NoError(currentQ.WaitUntilInitialized(ctx))

	versionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)
	return currentQ, versionTag
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_AttributedSeriesZeroedWhenNoLongerCurrent() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
		priorityKey    = 1 // not the default, so the current version's queue has no subqueue for it
	)
	s.addRoutingConfigUserData(deploymentName, currentBuildID, "", 0)

	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:                   1 * time.Minute,
		backlogMetricsEmitInterval: 10 * time.Millisecond,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, currentVersionTag := s.loadCurrentVersionWithAttributedBacklog(ctx, pm, deploymentName, currentBuildID, priorityKey)

	attributedPriority := metrics.MatchingTaskPriorityTag(priorityKey).Value
	await.RequireTrue(s.T(), func() bool {
		return latestLogicalBacklogCountsByPriority(capture.Snapshot(), currentVersionTag)[attributedPriority] > 0
	}, await.PollFixed(10*time.Millisecond))

	// Make another build current. A's queue stays loaded but no longer gets any attributed backlog,
	// so the priority it only had through attribution must be zeroed.
	s.userDataMgr.Lock()
	s.addRoutingConfigUserData(deploymentName, "B", "", 0)
	s.userDataMgr.Unlock()

	await.RequireTrue(s.T(), func() bool {
		snap := capture.Snapshot()
		return latestLogicalBacklogCountsByPriority(snap, currentVersionTag)[attributedPriority] == 0 &&
			latestLogicalBacklogAgesByPriority(snap, currentVersionTag)[attributedPriority] == 0
	}, await.Timeout(2*time.Second), await.PollFixed(10*time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_CurrentOnly() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
	)

	s.addRoutingConfigUserData(deploymentName, currentBuildID, "", 0)

	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime: 1 * time.Minute,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s.spoolDefaultTasks(pm, 10)

	// Create versioned queue and spool 2 pinned tasks.
	currentQ, err := pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.Require().NoError(err)
	for i := range 2 {
		err = currentQ.SpoolTask(&persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  fmt.Sprintf("wf-pinned-%d", i),
			VersionDirective: &taskqueuespb.TaskVersionDirective{
				Behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
				DeploymentVersion: &deploymentspb.WorkerDeploymentVersion{
					DeploymentName: deploymentName,
					BuildId:        currentBuildID,
				},
				RevisionNumber: 1,
			},
		})
		s.Require().NoError(err)
	}

	currentVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)

	// Wait for backlog stats to stabilize, then emit logical metrics.
	s.Require().Eventually(func() bool {
		pm.fetchAndEmitLogicalBacklogMetrics(ctx)
		snap := capture.Snapshot()

		unvCount, unvOk := latestLogicalBacklogCount(snap, "__unversioned__", defaultPriorityTag)
		curCount, curOk := latestLogicalBacklogCount(snap, currentVersionTag, defaultPriorityTag)
		return unvOk && unvCount == float64(0) &&
			curOk && curCount == float64(12)
	}, 2*time.Second, 50*time.Millisecond)
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_CurrentAndRamping() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
		rampingBuildID = "B"
		rampPct        = float32(30)
	)

	s.addRoutingConfigUserData(deploymentName, currentBuildID, rampingBuildID, rampPct)

	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime: 1 * time.Minute,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.spoolDefaultTasks(pm, 10)

	// Create versioned queues so includeAllActive picks them up.
	_, err := pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.Require().NoError(err)
	_, err = pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    rampingBuildID,
	}, true)
	s.Require().NoError(err)

	currentVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)
	rampingVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: rampingBuildID},
	)

	// ceil(10 * 70/100) = 7 for current, ceil(10 * 30/100) = 3 for ramping
	s.Require().Eventually(func() bool {
		iterCtx, iterCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer iterCancel()
		pm.fetchAndEmitLogicalBacklogMetrics(iterCtx)
		snap := capture.Snapshot()

		unvCount, unvOk := latestLogicalBacklogCount(snap, "__unversioned__", defaultPriorityTag)
		curCount, curOk := latestLogicalBacklogCount(snap, currentVersionTag, defaultPriorityTag)
		rmpCount, rmpOk := latestLogicalBacklogCount(snap, rampingVersionTag, defaultPriorityTag)
		// Age is emitted per version under the same task_priority tag as the count.
		_, curAgeOk := latestLogicalBacklogAge(snap, currentVersionTag, defaultPriorityTag)
		_, rmpAgeOk := latestLogicalBacklogAge(snap, rampingVersionTag, defaultPriorityTag)
		return unvOk && unvCount == float64(0) &&
			curOk && curCount == float64(7) &&
			rmpOk && rmpCount == float64(3) &&
			curAgeOk && rmpAgeOk
	}, 2*time.Second, 50*time.Millisecond)
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_SmallBacklog() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
		rampingBuildID = "B"
		rampPct        = float32(30)
	)

	s.addRoutingConfigUserData(deploymentName, currentBuildID, rampingBuildID, rampPct)

	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime: 1 * time.Minute,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.spoolDefaultTasks(pm, 1)

	// Create versioned queues so includeAllActive picks them up.
	_, err := pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.Require().NoError(err)
	_, err = pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    rampingBuildID,
	}, true)
	s.Require().NoError(err)

	currentVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
	)
	rampingVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
		&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: rampingBuildID},
	)

	// ceil(1 * 70/100) = 1 for current, ceil(1 * 30/100) = 1 for ramping.
	// Over-attribution: both get 1, unversioned is max(0, 1-1-1) = 0.
	s.Require().Eventually(func() bool {
		iterCtx, iterCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer iterCancel()
		pm.fetchAndEmitLogicalBacklogMetrics(iterCtx)
		snap := capture.Snapshot()

		unvCount, unvOk := latestLogicalBacklogCount(snap, "__unversioned__", defaultPriorityTag)
		curCount, curOk := latestLogicalBacklogCount(snap, currentVersionTag, defaultPriorityTag)
		rmpCount, rmpOk := latestLogicalBacklogCount(snap, rampingVersionTag, defaultPriorityTag)
		return unvOk && unvCount == float64(0) &&
			curOk && curCount == float64(1) &&
			rmpOk && rmpCount == float64(1)
	}, 2*time.Second, 50*time.Millisecond)
}

func (s *PartitionManagerTestSuite) TestLogicalBacklogMetrics_BreakdownByBuildIDDisabled() {
	const (
		deploymentName = "foo"
		currentBuildID = "A"
	)

	s.addRoutingConfigUserData(deploymentName, currentBuildID, "", 0)

	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime: 1 * time.Minute,
	})
	defer cleanup()

	// Disable BreakdownMetricsByBuildID. When disabled, versioned entries would all share the
	// "__versioned__" tag, producing non-deterministic gauge values. The function should skip
	// versioned entries and only emit the unversioned metric.
	pm.config.BreakdownMetricsByBuildID = func() bool { return false }

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s.spoolDefaultTasks(pm, 5)

	// Create the versioned queue so it would appear in Describe output.
	_, err := pm.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    currentBuildID,
	}, true)
	s.Require().NoError(err)

	// Wait for backlog stats to stabilize, then emit.
	s.Require().Eventually(func() bool {
		pm.fetchAndEmitLogicalBacklogMetrics(ctx)
		snap := capture.Snapshot()

		// Unversioned should still be emitted (with attributed count = 0 since current takes all).
		_, unvOk := latestLogicalBacklogCount(snap, "__unversioned__", defaultPriorityTag)
		if !unvOk {
			return false
		}

		// Versioned entry should NOT be emitted with the actual version tag.
		currentVersionTag := worker_versioning.ExternalWorkerDeploymentVersionToString(
			&deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: currentBuildID},
		)
		_, curOk := latestLogicalBacklogCount(snap, currentVersionTag, defaultPriorityTag)
		if curOk {
			return false // should not be present
		}

		// Also should not appear under the generic "__versioned__" tag, since we skip entirely.
		_, genericOk := latestLogicalBacklogCount(snap, "__versioned__", defaultPriorityTag)
		return !genericOk
	}, 2*time.Second, 50*time.Millisecond)
}

func (s *PartitionManagerTestSuite) TestAddTaskNoRules_UnassignedTask() {
	s.validateAddTask("", false, nil, worker_versioning.MakeUseAssignmentRulesDirective())
	s.validatePollTask("", false)
}

/*
TestStickyAssignmentRules tests sticky routing of session tasks after assignment rules are resolved:
1. Resolve an assignment-rules directive with no selected version to the sticky queue, for activities and workflow tasks.
2. Send a task whose assignment rules select a build ID or version set back to the normal queue.
3. Preserve validation for explicit build IDs, and rejection when a redirect requires another worker.
*/
func TestStickyAssignmentRules(t *testing.T) {
	t.Parallel()
	missingBuildID := serviceerror.NewInternal("should have a build ID directive on versioned sticky queue")
	for _, tc := range []struct {
		name           string
		taskType       enumspb.TaskQueueType
		directive      *taskqueuespb.TaskVersionDirective
		versioningData *persistencespb.VersioningData
		wantError      error
	}{
		{
			name: "activity without version directive", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		},
		{
			name: "activity without legacy data", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(),
		},
		{
			name: "activity with empty legacy data", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(), versioningData: &persistencespb.VersioningData{},
		},
		{
			// A bound workflow's workflow task before any completed, e.g. the first task after a reset, or a re-offered
			// failed first task.
			name: "workflow task of a bound workflow without a completed task", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(),
		},
		{
			name: "activity with explicit empty build ID", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeBuildIdDirective(""), wantError: missingBuildID,
		},
		{
			name: "activity with selected build ID", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(), wantError: serviceerrors.NewStickyWorkerUnavailable(),
			versioningData: &persistencespb.VersioningData{
				AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp("build")},
			},
		},
		{
			name: "activity with selected version set", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(), wantError: serviceerrors.NewStickyWorkerUnavailable(),
			versioningData: &persistencespb.VersioningData{
				VersionSets: []*persistencespb.CompatibleVersionSet{createVersionSet("build")},
			},
		},
		{
			name: "workflow task with selected build ID falls back", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(), wantError: serviceerrors.NewStickyWorkerUnavailable(),
			versioningData: &persistencespb.VersioningData{
				AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp("build")},
			},
		},
		{
			name: "workflow task with selected version set falls back", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			directive: worker_versioning.MakeUseAssignmentRulesDirective(), wantError: serviceerrors.NewStickyWorkerUnavailable(),
			versioningData: &persistencespb.VersioningData{
				VersionSets: []*persistencespb.CompatibleVersionSet{createVersionSet("build")},
			},
		},
		{
			name: "activity with explicit build ID", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeBuildIdDirective("build"),
		},
		{
			name: "activity with redirected build ID", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			directive: worker_versioning.MakeBuildIdDirective("build"), wantError: serviceerrors.NewStickyWorkerUnavailable(),
			versioningData: &persistencespb.VersioningData{
				RedirectRules: []*persistencespb.RedirectRule{{
					Rule: &taskqueuepb.CompatibleBuildIdRedirectRule{SourceBuildId: "build", TargetBuildId: "replacement"},
				}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			queue := NewMockphysicalTaskQueueManager(gomock.NewController(t))
			queueFuture := future.NewFuture[physicalTaskQueueManager]()
			queueFuture.Set(queue, nil)
			pm := &taskQueuePartitionManagerImpl{
				partition:          newTestTaskQueue(namespaceID, taskQueueName, tc.taskType).StickyPartition("sticky-worker"),
				defaultQueueFuture: queueFuture,
				userDataManager: &mockUserDataManager{data: &persistencespb.VersionedTaskQueueUserData{
					Data: &persistencespb.TaskQueueUserData{VersioningData: tc.versioningData},
				}},
			}
			spoolQueue, syncMatchQueue, _, _, _, err := pm.getPhysicalQueuesForAdd(t.Context(), tc.directive, nil, "run", "workflow", false)
			if tc.wantError != nil {
				switch tc.wantError.(type) {
				case *serviceerror.Internal:
					require.ErrorAs(t, err, new(*serviceerror.Internal))
				case *serviceerrors.StickyWorkerUnavailable:
					require.ErrorAs(t, err, new(*serviceerrors.StickyWorkerUnavailable))
				default:
					t.Fatalf("unsupported expected error type %T", tc.wantError)
				}
				require.EqualError(t, err, tc.wantError.Error())
				require.Nil(t, spoolQueue)
				require.Nil(t, syncMatchQueue)
				return
			}
			require.NoError(t, err)
			require.Same(t, queue, spoolQueue)
			require.Same(t, queue, syncMatchQueue)
		})
	}
}

func (s *PartitionManagerTestSuite) TestPollWithRedirectRules() {
	source := "bld1"
	target := "bld2"
	versioningData := &persistencespb.VersioningData{
		RedirectRules: []*persistencespb.RedirectRule{
			{
				Rule: &taskqueuepb.CompatibleBuildIdRedirectRule{
					SourceBuildId: source,
					TargetBuildId: target,
				},
			},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	s.validateAddTask("", false, versioningData, worker_versioning.MakeBuildIdDirective(source))

	s.validatePollTask(target, true)

	_, _, err := s.partitionMgr.PollTask(ctx, &pollMetadata{
		workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
			BuildId:       source,
			UseVersioning: true,
		},
	})
	s.Equal(serviceerror.NewNewerBuildExists(target), err)
}

func (s *PartitionManagerTestSuite) TestRedirectRuleLoadUpstream() {
	source := "bld1"
	target := "bld2"
	versioningData := &persistencespb.VersioningData{
		RedirectRules: []*persistencespb.RedirectRule{
			{
				Rule: &taskqueuepb.CompatibleBuildIdRedirectRule{
					SourceBuildId: source,
					TargetBuildId: target,
				},
			},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	s.validateAddTask("", false, versioningData, worker_versioning.MakeBuildIdDirective(source))

	// task is backlogged in the source queue so it is loaded by now
	sourceQ, err := s.partitionMgr.getVersionedQueue(ctx, "", source, nil, false)
	s.NoError(err)
	s.NotNil(sourceQ)

	// unload sourceQ
	s.partitionMgr.unloadPhysicalQueue(sourceQ, unloadCauseUnspecified)

	// poll from target
	s.validatePollTask(target, true)

	// polling from target should've loaded the source as well
	sourceQ, err = s.partitionMgr.getVersionedQueue(ctx, "", source, nil, false)
	s.NoError(err)
	s.NotNil(sourceQ)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRules_NoVersionDirective() {
	buildId := "bld"
	versioningData := &persistencespb.VersioningData{AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(buildId)}}
	s.validateAddTask("", false, versioningData, nil)
	s.validatePollTask("", false)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRules_AssignedTask() {
	ruleBld := "rule-bld"
	versioningData := &persistencespb.VersioningData{AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)}}
	taskBld := "task-bld"
	s.validateAddTask("", false, versioningData, worker_versioning.MakeBuildIdDirective(taskBld))
	s.validatePollTask(taskBld, true)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRules_UnassignedTask() {
	ruleBld := "rule-bld"
	versioningData := &persistencespb.VersioningData{AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)}}
	s.validateAddTask(ruleBld, false, versioningData, worker_versioning.MakeUseAssignmentRulesDirective())
	s.validatePollTask(ruleBld, true)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRules_UnassignedTask_SyncMatch() {
	ruleBld := "rule-bld"
	versioningData := &persistencespb.VersioningData{AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)}}
	s.validatePollTaskSyncMatch(ruleBld, true)
	s.validateAddTask("", true, versioningData, worker_versioning.MakeUseAssignmentRulesDirective())
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRulesAndVersionSets_NoVersionDirective() {
	ruleBld := "rule-bld"
	vs := createVersionSet("vs-bld")
	versioningData := &persistencespb.VersioningData{
		AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)},
		VersionSets:     []*persistencespb.CompatibleVersionSet{vs},
	}

	s.validateAddTask("", false, versioningData, nil)
	// make sure version set queue is not loaded
	s.Nil(s.partitionMgr.versionedQueues[PhysicalTaskQueueVersion{versionSet: vs.SetIds[0]}])
	s.validatePollTask("", false)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRulesAndVersionSets_AssignedTask() {
	ruleBld := "rule-bld"
	vs := createVersionSet("vs-bld")
	versioningData := &persistencespb.VersioningData{
		AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)},
		VersionSets:     []*persistencespb.CompatibleVersionSet{vs},
	}

	taskBld := "task-bld"
	s.validateAddTask("", false, versioningData, worker_versioning.MakeBuildIdDirective(taskBld))
	// make sure version set queue is not loaded
	s.Nil(s.partitionMgr.versionedQueues[PhysicalTaskQueueVersion{versionSet: vs.SetIds[0]}])
	s.validatePollTask(taskBld, true)

	// now use the version set build ID
	s.validateAddTask("", false, versioningData, worker_versioning.MakeBuildIdDirective(vs.BuildIds[0].Id))
	// make sure version set queue is loaded
	s.NotNil(s.partitionMgr.versionedQueues[PhysicalTaskQueueVersion{versionSet: vs.SetIds[0]}])
	s.validatePollTask(vs.BuildIds[0].Id, true)
}

func (s *PartitionManagerTestSuite) TestAddTaskWithAssignmentRulesAndVersionSets_UnassignedTask() {
	ruleBld := "rule-bld"
	vs := createVersionSet("vs-bld")
	versioningData := &persistencespb.VersioningData{
		AssignmentRules: []*persistencespb.AssignmentRule{createAssignmentRuleWithoutRamp(ruleBld)},
		VersionSets:     []*persistencespb.CompatibleVersionSet{vs},
	}
	s.validateAddTask(ruleBld, false, versioningData, worker_versioning.MakeUseAssignmentRulesDirective())
	// make sure version set queue is not loaded
	s.Nil(s.partitionMgr.versionedQueues[PhysicalTaskQueueVersion{versionSet: vs.SetIds[0]}])
	s.validatePollTask(ruleBld, true)
}

func (s *PartitionManagerTestSuite) TestGetAllPollerInfo() {
	// no pollers
	pollers := s.partitionMgr.GetAllPollerInfo()
	s.True(len(pollers) == 0)

	// one unversioned poller
	s.pollWithIdentity("uv", "", false, false)
	pollers = s.partitionMgr.GetAllPollerInfo()
	s.True(len(pollers) == 1)

	// one versioned poller
	s.pollWithIdentity("v", "bid", true, false)
	pollers = s.partitionMgr.GetAllPollerInfo()
	s.True(len(pollers) == 2)

	// one unversioned poller with deployment options
	s.pollWithIdentity("uvdo", "bid", false, true)
	pollers = s.partitionMgr.GetAllPollerInfo()
	s.True(len(pollers) == 3)

	for _, p := range pollers {
		//nolint:staticcheck // SA1019 deprecated GetWorkerVersionCapabilities
		workerVersionCapabilities := p.GetWorkerVersionCapabilities()
		switch p.GetIdentity() {
		case "uv":
			s.False(workerVersionCapabilities.GetUseVersioning())
		case "v":
			s.True(workerVersionCapabilities.GetUseVersioning())
			s.Equal("bid", workerVersionCapabilities.GetBuildId())
		case "uvdo":
			s.NotNil(p.GetDeploymentOptions())
			s.Equal("bid", p.GetDeploymentOptions().GetBuildId())
		}
	}
}

func (s *PartitionManagerTestSuite) TestHasAnyPollerAfter() {
	// no pollers
	s.False(s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-5 * time.Minute)))

	// one unversioned poller
	s.pollWithIdentity("uv", "", false, false)
	s.True(s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-10 * time.Millisecond)))
	await.RequireTrue(s.T(), func() bool {
		return !s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-10 * time.Millisecond))
	}, await.Timeout(20*time.Millisecond), await.PollFixed(time.Millisecond))

	// one versioned poller
	s.pollWithIdentity("v", "bid", true, false)
	s.True(s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-10 * time.Millisecond)))
	await.RequireTrue(s.T(), func() bool {
		return !s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-10 * time.Millisecond))
	}, await.Timeout(20*time.Millisecond), await.PollFixed(time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestHasPollerAfter_Unversioned() {
	// no pollers
	s.False(s.partitionMgr.HasPollerAfter("", time.Now().Add(-5*time.Minute)))

	// one unversioned poller
	s.pollWithIdentity("uv", "", false, false)
	s.True(s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-10 * time.Millisecond)))
	s.True(s.partitionMgr.HasPollerAfter("", time.Now().Add(-10*time.Millisecond)))
	await.RequireTrue(s.T(), func() bool {
		return !s.partitionMgr.HasPollerAfter("", time.Now().Add(-10*time.Millisecond))
	}, await.Timeout(20*time.Millisecond), await.PollFixed(time.Millisecond))

	// one versioned poller
	s.pollWithIdentity("v", "bid", true, false)
	s.False(s.partitionMgr.HasPollerAfter("", time.Now().Add(-10*time.Millisecond)))
}

func (s *PartitionManagerTestSuite) TestHasPollerAfter_Versioned() {
	// no pollers
	s.False(s.partitionMgr.HasAnyPollerAfter(time.Now().Add(-5 * time.Minute)))

	// one version-set poller
	bid := "bid"
	s.pollWithIdentity("v", bid, true, false)
	s.True(s.partitionMgr.HasPollerAfter(bid, time.Now().Add(-10*time.Millisecond)))
	await.RequireTrue(s.T(), func() bool {
		return !s.partitionMgr.HasPollerAfter(bid, time.Now().Add(-10*time.Millisecond))
	}, await.Timeout(20*time.Millisecond), await.PollFixed(time.Millisecond))

	// one unversioned poller
	s.pollWithIdentity("uv", "", false, true)
	s.False(s.partitionMgr.HasPollerAfter(bid, time.Now().Add(-10*time.Millisecond)))
}

func (s *PartitionManagerTestSuite) TestLegacyDescribeTaskQueue() {
	// not testing TaskQueueStatus, as it is invalid right now and will be changed with the new LegacyDescribeTaskQueue API
	// no pollers
	resp, err := s.partitionMgr.LegacyDescribeTaskQueue(false)
	s.NoError(err)
	s.Equal(0, len(resp.DescResponse.GetPollers()))

	// one unversioned poller
	s.pollWithIdentity("uv", "", false, false)
	resp, err = s.partitionMgr.LegacyDescribeTaskQueue(false)
	s.NoError(err)
	s.Equal(1, len(resp.DescResponse.GetPollers()))

	// one versioned poller
	s.pollWithIdentity("v", "bid", true, false)
	resp, err = s.partitionMgr.LegacyDescribeTaskQueue(false)
	s.NoError(err)
	s.Equal(2, len(resp.DescResponse.GetPollers()))

	for _, p := range resp.DescResponse.GetPollers() {
		//nolint:staticcheck // SA1019 deprecated GetWorkerVersionCapabilities
		workerVersionCapabilities := p.GetWorkerVersionCapabilities()
		switch p.GetIdentity() {
		case "uv":
			s.False(workerVersionCapabilities.GetUseVersioning())
		case "v":
			s.True(workerVersionCapabilities.GetUseVersioning())
			s.Equal("bid", workerVersionCapabilities.GetBuildId())
		}
	}
}

func (s *PartitionManagerTestSuite) validateAddTask(expectedBuildId string, expectedSyncMatch bool, versioningData *persistencespb.VersioningData, directive *taskqueuespb.TaskVersionDirective) {
	timeout := 1000000 * time.Millisecond
	if expectedSyncMatch {
		// trySyncMatch "eats" one second from the context timeout!
		timeout += time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	s.userDataMgr.updateVersioningData(versioningData)
	buildId, syncMatch, err := s.partitionMgr.AddTask(ctx, addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId:      namespaceID,
			RunId:            "run",
			WorkflowId:       "wf",
			VersionDirective: directive,
		},
	})
	s.NoError(err)
	s.Equal(expectedSyncMatch, syncMatch)
	s.Equal(expectedBuildId, buildId)
}

func (s *PartitionManagerTestSuite) validatePollTaskSyncMatch(buildId string, useVersioning bool) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		task, _, err := s.partitionMgr.PollTask(
			ctx, &pollMetadata{
				workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
					BuildId:       buildId,
					UseVersioning: useVersioning,
				},
			},
		)
		s.NoError(err)
		s.NotNil(task)
		s.NotNil(task.responseC)
		close(task.responseC)
	}()
	// give time for poller to start polling before resuming execution
	time.Sleep(10 * time.Millisecond)
}

// Poll task and assert no error and that a non-nil task is returned
func (s *PartitionManagerTestSuite) validatePollTask(buildId string, useVersioning bool) *internalTask {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	task, _, err := s.partitionMgr.PollTask(ctx, &pollMetadata{
		workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
			BuildId:       buildId,
			UseVersioning: useVersioning,
		},
	})
	s.NoError(err)
	s.NotNil(task)

	return task
}

// UpdatePollerData is a no-op if the poller context has no identity, so we need a context with identity for any tests that check poller info
func (s *PartitionManagerTestSuite) pollWithIdentity(pollerId, buildId string, useVersioning bool, passOptions bool) {
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), identityKey, pollerId), 100*time.Millisecond)
	defer cancel()

	pm := &pollMetadata{}
	if passOptions {
		pm.deploymentOptions = &deploymentpb.WorkerDeploymentOptions{
			DeploymentName:       "foo",
			BuildId:              buildId,
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED,
		}
		if useVersioning {
			pm.deploymentOptions.WorkerVersioningMode = enumspb.WORKER_VERSIONING_MODE_VERSIONED
		}
	} else {
		pm.workerVersionCapabilities = &commonpb.WorkerVersionCapabilities{
			BuildId:       buildId,
			UseVersioning: useVersioning,
		}
	}
	_, _, err := s.partitionMgr.PollTask(ctx, pm)

	if !errors.Is(err, errNoTasks) {
		s.Fail(fmt.Sprintf("expected errNoTasks but got %e", err))
	}
}

func createVersionSet(buildId string) *persistencespb.CompatibleVersionSet {
	clock := hlc.Zero(1)
	return &persistencespb.CompatibleVersionSet{
		SetIds: []string{hashBuildId(buildId)},
		BuildIds: []*persistencespb.BuildId{
			mkBuildId(buildId, clock),
		},
		BecameDefaultTimestamp: clock,
	}
}

func (s *PartitionManagerTestSuite) describeStatsEventually(
	buildIds map[string]bool,
	includeAllActive, reportPollers, internalTaskQueueStatus bool,
	check func(resp *matchingservice.DescribeTaskQueuePartitionResponse) bool,
) {
	// Backlog stats are sourced from async readers; wait until Describe reflects expected stable values.
	s.Require().Eventually(func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		resp, err := s.partitionMgr.Describe(ctx, buildIds, includeAllActive, true /* reportStats */, reportPollers, internalTaskQueueStatus, false)
		if err != nil {
			return false
		}
		return check(resp)
	}, 2*time.Second, 10*time.Millisecond)
}

// testPartitionManagerConfig holds configuration for setting up a partition manager in tests
type testPartitionManagerConfig struct {
	loadTime                   time.Duration                         // How long ago partition was loaded
	withRecentPoller           bool                                  // Whether to register a poller to simulate recent poller activity
	backlogMetricsEmitInterval time.Duration                         // Overrides the logical backlog emit interval if set
	wrapMetricsHandler         func(metrics.Handler) metrics.Handler // Wraps the capturing metrics handler if set
}

// capturingTaskMatchHook records ProcessTaskMatch calls for test assertions.
type capturingTaskMatchHook struct {
	mu            sync.Mutex
	taskQueueName string
	taskQueueType enumspb.TaskQueueType
	calls         []capturedTaskMatchDetails
}

type capturedTaskMatchDetails struct {
	TaskQueueName             string
	TaskQueueType             enumspb.TaskQueueType
	SyncMatchOutcome          hooks.SyncMatchOutcome
	DeploymentVersion         *deploymentpb.WorkerDeploymentVersion
	SingleSessionOptions      hooks.SingleSessionOptions
	LoadedSingleSessionQueues int64
}

func (h *capturingTaskMatchHook) Create(details *hooks.TaskHookFactoryCreateDetails) hooks.TaskHook {
	h.taskQueueName = details.Partition.TaskQueue().Name()
	h.taskQueueType = details.Partition.TaskQueue().TaskType()
	return h
}

func (h *capturingTaskMatchHook) Start() {
}

func (h *capturingTaskMatchHook) Stop() {
}

func (h *capturingTaskMatchHook) ProcessTaskAdd(ctx context.Context, event *hooks.TaskAddHookDetails) {
	h.mu.Lock()
	defer h.mu.Unlock()
	details := capturedTaskMatchDetails{
		TaskQueueName:             h.taskQueueName,
		TaskQueueType:             h.taskQueueType,
		SyncMatchOutcome:          event.SyncMatchOutcome,
		SingleSessionOptions:      event.SingleSessionOptions,
		LoadedSingleSessionQueues: event.LoadedSingleSessionQueues,
	}
	if event.DeploymentVersion != nil {
		details.DeploymentVersion = &deploymentpb.WorkerDeploymentVersion{
			DeploymentName: event.DeploymentVersion.DeploymentName,
			BuildId:        event.DeploymentVersion.BuildId,
		}
	}
	h.calls = append(h.calls, details)
}

func (h *capturingTaskMatchHook) getCalls() []capturedTaskMatchDetails {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]capturedTaskMatchDetails(nil), h.calls...)
}

// The matching engine drops an unstarted manager on the loser side of a concurrent
// load of the same partition. Construction must therefore not register any dynamic
// config subscriptions — otherwise the abandoned manager would stay reachable from
// the dynamic config collection forever. Subscriptions are only registered in Start.
func (s *PartitionManagerTestSuite) TestConstructionDoesNotRegisterDynamicConfigSubscriptions() {
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()
	tqConfig := newTaskQueueConfig(partition.TaskQueue(), s.partitionMgr.engine.config, s.partitionMgr.ns.Name())

	pm, err := newTaskQueuePartitionManager(s.partitionMgr.engine, s.partitionMgr.ns, partition, tqConfig, s.partitionMgr.logger, s.partitionMgr.throttledLogger, metrics.NoopMetricsHandler, &mockUserDataManager{})
	s.Require().NoError(err)
	s.Empty(pm.rateLimitManager.cancels)

	pm.rateLimitManager.Start()
	s.NotEmpty(pm.rateLimitManager.cancels)

	pm.rateLimitManager.Stop()
	s.Empty(pm.rateLimitManager.cancels)
}

// setupPartitionManagerWithTaskHookFactories creates a partition manager with the given task match hooks.
func (s *PartitionManagerTestSuite) setupPartitionManagerWithTaskHookFactories(taskHookFactories []hooks.TaskHookFactory) (*taskQueuePartitionManagerImpl, func()) {
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()
	tqConfig := newTaskQueueConfig(partition.TaskQueue(), s.partitionMgr.engine.config, s.partitionMgr.ns.Name())
	s.partitionMgr.engine.taskHookFactories = taskHookFactories

	pm, err := newTaskQueuePartitionManager(s.partitionMgr.engine, s.partitionMgr.ns, partition, tqConfig, s.partitionMgr.logger, s.partitionMgr.throttledLogger, metrics.NoopMetricsHandler, s.userDataMgr)
	s.Require().NoError(err)
	pm.Start()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err = pm.WaitUntilInitialized(ctx)
	cancel()
	s.Require().NoError(err)

	return pm, func() { pm.Stop(unloadCauseUnspecified) }
}

// setupPartitionManagerWithCapture creates a partition manager with a capturing metrics handler
// and returns the manager, capture, and a cleanup function
func (s *PartitionManagerTestSuite) setupPartitionManagerWithCapture(
	config testPartitionManagerConfig,
) (*taskQueuePartitionManagerImpl, *metricstest.Capture, func()) {
	// Create capturing metrics handler
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()

	// Create a new partition manager with the capturing metrics handler
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).RootPartition()
	tqConfig := newTaskQueueConfig(partition.TaskQueue(), s.partitionMgr.engine.config, s.partitionMgr.ns.Name())
	if config.backlogMetricsEmitInterval > 0 {
		tqConfig.BacklogMetricsEmitInterval = func() time.Duration { return config.backlogMetricsEmitInterval }
	}
	var pmMetricsHandler metrics.Handler = metricsHandler
	if config.wrapMetricsHandler != nil {
		pmMetricsHandler = config.wrapMetricsHandler(metricsHandler)
	}

	pm, err := newTaskQueuePartitionManager(s.partitionMgr.engine, s.partitionMgr.ns, partition, tqConfig, s.partitionMgr.logger, s.partitionMgr.throttledLogger, pmMetricsHandler, s.userDataMgr)
	s.Require().NoError(err)
	pm.Start()

	// Simulate partition loaded at specified time in the past
	pm.loadTime = time.Now().Add(-config.loadTime)

	// Wait until initialized
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	err = pm.WaitUntilInitialized(ctx)
	cancel()
	s.NoError(err)

	// Register a poller if requested
	if config.withRecentPoller {
		pollCtx, pollCancel := context.WithTimeout(
			context.WithValue(context.Background(), identityKey, "test-poller"),
			100*time.Millisecond,
		)
		_, _, _ = pm.PollTask(pollCtx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "",
				UseVersioning: false,
			},
		})
		pollCancel()
	}

	// Return cleanup function
	cleanup := func() {
		metricsHandler.StopCapture(capture)
		pm.Stop(unloadCauseUnspecified)
	}

	return pm, capture, cleanup
}

func (s *PartitionManagerTestSuite) TestNoRecentPollerMetric_NewlyLoadedPartitionWithNoRecentPoller() {
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:         1 * time.Minute,
		withRecentPoller: false,
	})
	defer cleanup()

	// Add a task to trigger the metric check
	_, _, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "test-run",
			WorkflowId:  "test-workflow",
		},
	})
	s.Require().NoError(err)

	// Verify metric was NOT emitted for newly loaded partition
	snapshot := capture.Snapshot()
	recordings, exists := snapshot[metrics.NoRecentPollerTasksPerTaskQueueCounter.Name()]
	s.False(exists && len(recordings) > 0, "Metric should not be emitted for newly loaded partition")
}

func (s *PartitionManagerTestSuite) TestNoRecentPollerMetric_NewlyLoadedPartitionWithRecentPollers() {
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:         1 * time.Minute,
		withRecentPoller: true,
	})
	defer cleanup()

	// Add a task to trigger the metric check
	_, _, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "test-run",
			WorkflowId:  "test-workflow",
		},
	})
	s.Require().NoError(err)

	// Verify metric was NOT emitted for newly loaded partition even with pollers
	snapshot := capture.Snapshot()
	recordings, exists := snapshot[metrics.NoRecentPollerTasksPerTaskQueueCounter.Name()]
	s.False(exists && len(recordings) > 0, "Metric should not be emitted for newly loaded partition with pollers")
}

func (s *PartitionManagerTestSuite) TestNoRecentPollerMetric_OldPartitionWithNoPollers() {
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:         3 * time.Minute,
		withRecentPoller: false,
	})
	defer cleanup()

	// Add a task to trigger the metric check
	_, _, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "test-run",
			WorkflowId:  "test-workflow",
		},
	})
	s.Require().NoError(err)

	// Verify metric WAS emitted for old partition with no pollers
	snapshot := capture.Snapshot()
	recordings, exists := snapshot[metrics.NoRecentPollerTasksPerTaskQueueCounter.Name()]
	s.True(exists && len(recordings) > 0, "Metric should be emitted for old partition with no pollers")
	s.Equal(int64(1), recordings[0].Value)
}

func (s *PartitionManagerTestSuite) TestNoRecentPollerMetric_OldPartitionWithRecentPollers() {
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{
		loadTime:         3 * time.Minute,
		withRecentPoller: true,
	})
	defer cleanup()

	// Add a task to trigger the metric check
	_, _, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "test-run",
			WorkflowId:  "test-workflow",
		},
	})
	s.Require().NoError(err)

	// Verify metric was NOT emitted because of recent pollers being present
	snapshot := capture.Snapshot()
	recordings, exists := snapshot[metrics.NoRecentPollerTasksPerTaskQueueCounter.Name()]
	s.False(exists, "No recordings should exist when there are no recent pollers")
	s.Empty(recordings, "Metric should not be emitted when there are recent pollers")
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_SingleSession() {
	for _, tc := range []struct {
		name      string
		taskType  enumspb.TaskQueueType
		syncMatch bool
		general   bool
	}{
		{name: "workflow sync match", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, syncMatch: true},
		{name: "workflow backlog", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		{name: "activity sync match", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, syncMatch: true},
		{name: "activity backlog", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		{name: "general workflow sync match", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, syncMatch: true, general: true},
		{name: "general workflow backlog", taskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, general: true},
		{name: "general activity sync match", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, syncMatch: true, general: true},
		{name: "general activity backlog", taskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, general: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := t.Context()
			tv := testvars.New(t).WithBuildIDNumber(1)
			current := tv.WithBuildIDNumber(2)
			pm := s.newEagerDispatchPartitionManager(0, nil)
			pm.partition = newTestTaskQueue(namespaceID, tv.TaskQueue().GetName(), tc.taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			pm.userDataManager = &mockUserDataManager{data: &persistencespb.VersionedTaskQueueUserData{
				Data: &persistencespb.TaskQueueUserData{
					PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
						int32(tc.taskType): {
							DeploymentData: &persistencespb.DeploymentData{
								DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
									tv.DeploymentSeries(): {RoutingConfig: &deploymentpb.RoutingConfig{
										CurrentDeploymentVersion:  current.ExternalDeploymentVersion(),
										CurrentVersionChangedTime: timestamppb.Now(),
									}},
								},
							},
						},
					},
				},
			}}
			queue := pm.defaultQueue().(*MockphysicalTaskQueueManager)
			queue.EXPECT().QueueKey().Return(UnversionedQueueKey(pm.partition)).AnyTimes()
			queue.EXPECT().HasPollerAfter(gomock.Any()).Return(true).AnyTimes()
			queue.EXPECT().ExclusiveWorkerWorkflowID().Return(tv.WorkflowID()).AnyTimes()
			outcome := syncMatchNoPoller
			hookOutcome := hooks.SyncMatchOutcomeNotMatched
			if tc.syncMatch {
				outcome = syncMatchSuccess
				hookOutcome = hooks.SyncMatchOutcomeSuccess
			} else {
				queue.EXPECT().SpoolTask(gomock.Any()).Return(nil)
			}
			queue.EXPECT().TrySyncMatch(gomock.Any(), gomock.Any()).Return(outcome, false, nil)
			queue.EXPECT().RecordTaskAdd(gomock.Any(), false, enumspb.VERSIONING_BEHAVIOR_PINNED)
			hook := &capturingTaskMatchHook{}
			pm.taskHooks = []hooks.TaskHook{hook.Create(&hooks.TaskHookFactoryCreateDetails{Namespace: pm.ns, Partition: pm.partition})}
			pm.engine.updateTaskQueue(pm.partition, pm)
			defer func() {
				pm.engine.partitionsLock.Lock()
				delete(pm.engine.partitions, pm.partition.Key())
				pm.engine.partitionsLock.Unlock()
			}()
			options := hooks.SingleSessionOptions{WorkerStableIdentity: tv.StickyTaskQueue().GetName()}
			if tc.general {
				options = hooks.SingleSessionOptions{}
			}
			sessionDirective := &taskqueuespb.TaskSessionDirective{
				IsExclusiveWorkerAssigned: !tc.general,
			}
			directive := &taskqueuespb.TaskVersionDirective{
				Behavior:          enumspb.VERSIONING_BEHAVIOR_PINNED,
				DeploymentVersion: tv.DeploymentVersion(),
			}
			var matched bool
			var err error
			if tc.taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
				_, matched, err = pm.engine.AddWorkflowTask(ctx, &matchingservice.AddWorkflowTaskRequest{
					NamespaceId: namespaceID, Execution: tv.WorkflowExecution(), TaskQueue: tv.StickyTaskQueue(),
					VersionDirective: directive, SessionDirective: sessionDirective,
				})
			} else {
				_, matched, err = pm.engine.AddActivityTask(ctx, &matchingservice.AddActivityTaskRequest{
					NamespaceId: namespaceID, Execution: tv.WorkflowExecution(), TaskQueue: tv.StickyTaskQueue(),
					VersionDirective: directive, SessionDirective: sessionDirective,
				})
			}
			require.NoError(t, err)
			require.Equal(t, tc.syncMatch, matched)
			calls := hook.getCalls()
			require.Len(t, calls, 1)
			require.Equal(t, tc.taskType, calls[0].TaskQueueType)
			require.Equal(t, hookOutcome, calls[0].SyncMatchOutcome)
			require.Equal(t, options, calls[0].SingleSessionOptions)
			if tc.general {
				require.Nil(t, calls[0].DeploymentVersion)
			} else {
				protorequire.ProtoEqual(t, tv.ExternalDeploymentVersion(), calls[0].DeploymentVersion)
			}
		})
	}
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_AddHookSyncMatch() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	type pollResult struct {
		task *internalTask
		err  error
	}
	pollDone := make(chan pollResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		task, _, err := pm.PollTask(ctx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "",
				UseVersioning: false,
			},
		})
		pollDone <- pollResult{task: task, err: err}
		if task != nil && task.responseC != nil {
			close(task.responseC)
		}
	}()
	pq := pm.defaultQueue().(*physicalTaskQueueManagerImpl)
	s.Require().Eventually(pq.matcher.HasWaitingPoller, 2*time.Second, time.Millisecond)

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
	})
	s.Require().NoError(err)
	s.Require().True(syncMatched)

	var pr pollResult
	s.Require().Eventually(func() bool {
		select {
		case pr = <-pollDone:
			return true
		default:
			return false
		}
	}, 2*time.Second, 10*time.Millisecond)
	s.Require().NoError(pr.err)
	s.Require().NotNil(pr.task)
	s.Require().NotNil(pr.task.responseC)

	s.Require().Eventually(func() bool { return len(hook.getCalls()) >= 1 }, 2*time.Second, 10*time.Millisecond)
	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(taskQueueName, calls[0].TaskQueueName)
	s.Equal(enumspb.TASK_QUEUE_TYPE_WORKFLOW, calls[0].TaskQueueType)
	s.Equal(hooks.SyncMatchOutcomeSuccess, calls[0].SyncMatchOutcome)
	s.Nil(calls[0].DeploymentVersion)
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_AddHookNoSyncMatch() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId:      namespaceID,
			RunId:            "run",
			WorkflowId:       "wf",
			VersionDirective: worker_versioning.MakeBuildIdDirective("buildXYZ"),
		},
	})
	s.Require().NoError(err)
	s.Require().False(syncMatched)

	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(taskQueueName, calls[0].TaskQueueName)
	s.Equal(enumspb.TASK_QUEUE_TYPE_WORKFLOW, calls[0].TaskQueueType)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, calls[0].SyncMatchOutcome)
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_RateLimited() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	// Set rate limit to zero RPS — this blocks all sync matches due to rate limiting.
	pm.rateLimitManager.SetAPIConfigRPSForTesting(0)
	pm.rateLimitManager.UpdateSimpleRateLimitWithBurstForTesting(0)

	// Set up a waiting poller so sync match would succeed if not rate-limited.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		task, _, _ := pm.PollTask(ctx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "",
				UseVersioning: false,
			},
		})
		if task != nil && task.responseC != nil {
			close(task.responseC)
		}
	}()
	pq := pm.defaultQueue().(*physicalTaskQueueManagerImpl)
	s.Require().Eventually(pq.matcher.HasWaitingPoller, 2*time.Second, time.Millisecond)

	// AddTask should fall through to spool because rate limiting blocked sync match.
	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
	})
	s.Require().NoError(err)
	s.Require().False(syncMatched)

	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(hooks.SyncMatchOutcomeRateLimited, calls[0].SyncMatchOutcome)
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_NotRateLimited() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	// No rate limiting configured — task should spool normally without rate limit flag.
	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId:      namespaceID,
			RunId:            "run",
			WorkflowId:       "wf",
			VersionDirective: worker_versioning.MakeBuildIdDirective("buildXYZ"),
		},
	})
	s.Require().NoError(err)
	s.Require().False(syncMatched)

	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, calls[0].SyncMatchOutcome)
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_ForwardedSyncMatch_HooksNotInvoked() {
	// When a task is forwarded from a child partition and sync-matched on the parent,
	// hooks should not fire on the parent because the child already fired them.
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	type pollResult struct {
		task *internalTask
		err  error
	}
	pollDone := make(chan pollResult, 1)

	// Start a poller in a background goroutine so there's someone to sync-match with.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		task, _, err := pm.PollTask(ctx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "",
				UseVersioning: false,
			},
		})
		pollDone <- pollResult{task: task, err: err}
		if task != nil && task.responseC != nil {
			close(task.responseC)
		}
	}()

	// Wait until the poller is actually blocked in the matcher, ready to receive a task.
	// This guarantees the subsequent AddTask will sync-match rather than spool.
	pq := pm.defaultQueue().(*physicalTaskQueueManagerImpl)
	s.Require().Eventually(pq.matcher.HasWaitingPoller, 2*time.Second, time.Millisecond)

	// Add a forwarded task (simulating a child partition forwarding to this parent).
	// With a poller waiting, this should sync-match successfully.
	// forwardInfo being set is what marks this task as forwarded from another partition.
	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
		forwardInfo: &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"},
	})
	s.Require().NoError(err)
	s.Require().True(syncMatched)

	// Drain the poller goroutine and verify it received the task.
	var pr pollResult
	select {
	case pr = <-pollDone:
	case <-time.After(5 * time.Second):
		s.Require().Fail("timed out waiting for poll result")
	}
	s.Require().NoError(pr.err)
	s.Require().NotNil(pr.task)

	// Hooks should NOT have been called on the parent — the child partition that
	// originated the forwarded task is responsible for firing hooks.
	s.Require().Empty(hook.getCalls())
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_ForwardedNoSyncMatch_HooksNotInvoked() {
	// When a forwarded task fails to sync-match (no poller available), hooks should
	// not fire on the parent. The errRemoteSyncMatchFailed return path already skips
	// hooks since it exits AddTask before reaching processTaskAddHooks.
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	// Add a forwarded task with no poller waiting — sync-match will fail.
	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
		forwardInfo: &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"},
	})
	s.Require().Equal(errRemoteSyncMatchFailed, err)
	s.Require().False(syncMatched)

	// Hooks should NOT have been called on the parent partition.
	s.Require().Empty(hook.getCalls())
}

func (s *PartitionManagerTestSuite) TestTasksAddedMetric_Backlog() {
	// With no poller, the task is spooled and tasks_added is emitted once with result backlog.
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{loadTime: time.Minute})
	defer cleanup()

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
	})
	s.Require().NoError(err)
	s.Require().False(syncMatched)

	recs := capture.Snapshot()[metrics.TasksAddedCounter.Name()]
	s.Require().Len(recs, 1)
	s.Equal(metrics.TaskAddResultBacklog, recs[0].Tags["task_add_result"])
	s.Equal("false", recs[0].Tags["forwarded"])
}

func (s *PartitionManagerTestSuite) TestTasksAddedMetric_SyncMatch() {
	// With a waiting poller, tasks_added is emitted once as sync_match.
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{loadTime: time.Minute})
	defer cleanup()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		task, _, _ := pm.PollTask(ctx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{},
		})
		if task != nil && task.responseC != nil {
			close(task.responseC)
		}
	}()

	pq := pm.defaultQueue().(*physicalTaskQueueManagerImpl)
	await.RequireTrue(s.T(), pq.matcher.HasWaitingPoller, await.Timeout(2*time.Second), await.PollFixed(time.Millisecond))

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
	})
	s.Require().NoError(err)
	s.Require().True(syncMatched)

	recs := capture.Snapshot()[metrics.TasksAddedCounter.Name()]
	s.Require().Len(recs, 1)
	s.Equal(metrics.TaskAddResultSyncMatch, recs[0].Tags["task_add_result"])
	s.Equal("false", recs[0].Tags["forwarded"])
}

func (s *PartitionManagerTestSuite) TestTasksAddedMetric_NotEmittedForForwardedSyncMatch() {
	// A forwarded task that sync-matches on the parent is counted by the child, not here.
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{loadTime: time.Minute})
	defer cleanup()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		task, _, _ := pm.PollTask(ctx, &pollMetadata{
			workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{},
		})
		if task != nil && task.responseC != nil {
			close(task.responseC)
		}
	}()

	pq := pm.defaultQueue().(*physicalTaskQueueManagerImpl)
	await.RequireTrue(s.T(), pq.matcher.HasWaitingPoller, await.Timeout(2*time.Second), await.PollFixed(time.Millisecond))

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
		forwardInfo: &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"},
	})
	s.Require().NoError(err)
	s.Require().True(syncMatched)

	s.Require().Empty(capture.Snapshot()[metrics.TasksAddedCounter.Name()])
}

func (s *PartitionManagerTestSuite) TestTasksAddedMetric_NotEmittedForForwardedNoSyncMatch() {
	// A forwarded task that fails to sync-match on the parent is counted by the child when it spools.
	pm, capture, cleanup := s.setupPartitionManagerWithCapture(testPartitionManagerConfig{loadTime: time.Minute})
	defer cleanup()

	_, syncMatched, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
		forwardInfo: &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"},
	})
	s.Require().Equal(errRemoteSyncMatchFailed, err)
	s.Require().False(syncMatched)

	s.Require().Empty(capture.Snapshot()[metrics.TasksAddedCounter.Name()])
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_MultipleHooksInvoked() {
	hook1 := &capturingTaskMatchHook{}
	hook2 := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook1, hook2})
	defer cleanup()

	_, _, err := pm.AddTask(context.Background(), addTaskParams{
		taskInfo: &persistencespb.TaskInfo{
			NamespaceId: namespaceID,
			RunId:       "run",
			WorkflowId:  "wf",
		},
	})
	s.Require().NoError(err)

	s.Len(hook1.getCalls(), 1)
	s.Len(hook2.getCalls(), 1)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, hook1.getCalls()[0].SyncMatchOutcome)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, hook2.getCalls()[0].SyncMatchOutcome)
}

func newTestQueryWorkflowRequest(forwardInfo *taskqueuespb.TaskForwardInfo) *matchingservice.QueryWorkflowRequest {
	return &matchingservice.QueryWorkflowRequest{
		NamespaceId: namespaceID,
		TaskQueue:   &taskqueuepb.TaskQueue{Name: taskQueueName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		QueryRequest: &workflowservice.QueryWorkflowRequest{
			Execution: &commonpb.WorkflowExecution{WorkflowId: "wf1", RunId: "run1"},
		},
		ForwardInfo: forwardInfo,
	}
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_QueryDispatch_FiresWhenNoPollers() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = pm.DispatchQueryTask(ctx, "task-id-1", newTestQueryWorkflowRequest(nil))
	}()

	await.RequireTrue(s.T(), func() bool { return len(hook.getCalls()) >= 1 }, await.Timeout(2*time.Second), await.PollFixed(5*time.Millisecond))
	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(taskQueueName, calls[0].TaskQueueName)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, calls[0].SyncMatchOutcome)

	cancel()
	await.RequireTrue(s.T(), func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, await.Timeout(time.Second), await.PollFixed(5*time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_QueryDispatch_UsesSelectedQueueVersion() {
	const (
		deploymentName = "deployment"
		currentBuildID = "current"
		pinnedBuildID  = "pinned"
	)
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: deploymentName,
										BuildId:        currentBuildID,
									},
									CurrentVersionChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
								},
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
									pinnedBuildID:  {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}

	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	req := newTestQueryWorkflowRequest(nil)
	req.VersionDirective = &taskqueuespb.TaskVersionDirective{
		Behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
		DeploymentVersion: &deploymentspb.WorkerDeploymentVersion{
			DeploymentName: deploymentName,
			BuildId:        pinnedBuildID,
		},
		RevisionNumber: 1,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = pm.DispatchQueryTask(ctx, "task-id-1", req)
	}()

	await.RequireTrue(s.T(), func() bool { return len(hook.getCalls()) >= 1 }, await.Timeout(2*time.Second), await.PollFixed(5*time.Millisecond))
	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.ProtoEqual(&deploymentpb.WorkerDeploymentVersion{
		DeploymentName: deploymentName,
		BuildId:        pinnedBuildID,
	}, calls[0].DeploymentVersion)

	cancel()
	await.RequireTrue(s.T(), func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, await.Timeout(time.Second), await.PollFixed(5*time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_QueryDispatch_ReportsSingleSession() {
	for _, assigned := range []bool{true, false} {
		s.Run(fmt.Sprintf("assigned=%v", assigned), func() {
			hook := &capturingTaskMatchHook{}
			pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()

			req := newTestQueryWorkflowRequest(nil)
			req.SessionDirective = &taskqueuespb.TaskSessionDirective{IsExclusiveWorkerAssigned: assigned}
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = pm.DispatchQueryTask(ctx, "task-id-1", req)
			}()

			await.RequireTrue(s.T(), func() bool { return len(hook.getCalls()) >= 1 }, await.Timeout(2*time.Second), await.PollFixed(5*time.Millisecond))
			calls := hook.getCalls()
			s.Require().Len(calls, 1)
			expected := hooks.SingleSessionOptions{}
			if assigned {
				// A single-session worker's sticky queue is named after its stable identity.
				expected.WorkerStableIdentity = pm.Partition().RpcName()
			}
			s.Equal(expected, calls[0].SingleSessionOptions)

			cancel()
			<-done
		})
	}
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_QueryDispatch_DoesNotFireWithRecentPoller() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	pm.defaultQueue().UpdatePollerInfo("poller-1", &pollMetadata{})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, _ = pm.DispatchQueryTask(ctx, "task-id-1", newTestQueryWorkflowRequest(nil))
	s.Require().Empty(hook.getCalls())
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_QueryDispatch_DoesNotFireForForwardedQuery() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	// Forwarded queries must not fire the hook — the originating partition already did.
	// Firing on every hop causes duplicate Lambda invocations since each Matching node
	// has independent per-node batching state.
	forwardInfo := &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"}
	_, _ = pm.DispatchQueryTask(ctx, "task-id-1", newTestQueryWorkflowRequest(forwardInfo))
	s.Require().Empty(hook.getCalls())
}

func newTestDispatchNexusTaskRequest(forwardInfo *taskqueuespb.TaskForwardInfo) *matchingservice.DispatchNexusTaskRequest {
	return &matchingservice.DispatchNexusTaskRequest{
		NamespaceId: namespaceID,
		TaskQueue:   &taskqueuepb.TaskQueue{Name: taskQueueName, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Request:     &nexuspb.Request{},
		ForwardInfo: forwardInfo,
	}
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_NexusDispatch_FiresWhenNoPollers() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = pm.DispatchNexusTask(ctx, "task-id-1", newTestDispatchNexusTaskRequest(nil))
	}()

	await.RequireTrue(s.T(), func() bool { return len(hook.getCalls()) >= 1 }, await.Timeout(2*time.Second), await.PollFixed(5*time.Millisecond))
	calls := hook.getCalls()
	s.Require().Len(calls, 1)
	s.Equal(taskQueueName, calls[0].TaskQueueName)
	s.Equal(hooks.SyncMatchOutcomeNotMatched, calls[0].SyncMatchOutcome)

	cancel()
	await.RequireTrue(s.T(), func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, await.Timeout(time.Second), await.PollFixed(5*time.Millisecond))
}

func (s *PartitionManagerTestSuite) TestTaskAddHooks_NexusDispatch_DoesNotFireForForwardedTask() {
	hook := &capturingTaskMatchHook{}
	pm, cleanup := s.setupPartitionManagerWithTaskHookFactories([]hooks.TaskHookFactory{hook})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	forwardInfo := &taskqueuespb.TaskForwardInfo{SourcePartition: "child-partition"}
	_, _ = pm.DispatchNexusTask(ctx, "task-id-1", newTestDispatchNexusTaskRequest(forwardInfo))
	s.Require().Empty(hook.getCalls())
}

type mockUserDataManager struct {
	sync.Mutex
	data      *persistencespb.VersionedTaskQueueUserData
	onChange  UserDataOnChangeFunc
	scaleInfo *taskqueuespb.PartitionScaleInfo
}

func (m *mockUserDataManager) Start() {
	// noop
}

func (m *mockUserDataManager) Stop() {
	// noop
}

func (m *mockUserDataManager) WaitUntilInitialized(_ context.Context) error {
	return nil
}

func (m *mockUserDataManager) GetUserData() (*persistencespb.VersionedTaskQueueUserData, chan struct{}, error) {
	m.Lock()
	defer m.Unlock()
	return m.data, nil, nil
}

func (m *mockUserDataManager) UpdateUserData(_ context.Context, _ UserDataUpdateOptions, updateFn UserDataUpdateFunc) (int64, error) {
	m.Lock()
	defer m.Unlock()
	data, _, err := updateFn(m.data.GetData())
	if err != nil {
		return 0, err
	}
	m.data = &persistencespb.VersionedTaskQueueUserData{Data: data, Version: m.data.GetVersion() + 1}
	version := m.data.Version
	if m.onChange != nil {
		go m.onChange(m.data)
	}
	return version, nil
}

func (m *mockUserDataManager) HandleGetUserDataRequest(ctx context.Context, req *matchingservice.GetTaskQueueUserDataRequest) (*matchingservice.GetTaskQueueUserDataResponse, error) {
	panic("unused")
}

func (m *mockUserDataManager) CheckTaskQueueUserDataPropagation(ctx context.Context, version int64, wfPartitions int, actPartitions int) error {
	panic("unused")
}

func (m *mockUserDataManager) LocalBacklogPriorityChanged(map[PhysicalTaskQueueVersion]int64) {
	panic("unused")
}

func (m *mockUserDataManager) SetPartitionScale(scaleInfo *taskqueuespb.PartitionScaleInfo) {
	m.Lock()
	defer m.Unlock()
	m.scaleInfo = scaleInfo
}

func (m *mockUserDataManager) PartitionScale() *taskqueuespb.PartitionScaleInfo {
	m.Lock()
	defer m.Unlock()
	return m.scaleInfo
}

func (m *mockUserDataManager) setPartitionScale(scaleInfo *taskqueuespb.PartitionScaleInfo) {
	m.Lock()
	defer m.Unlock()
	m.scaleInfo = scaleInfo
}

func (m *mockUserDataManager) updateVersioningData(data *persistencespb.VersioningData) {
	m.Lock()
	defer m.Unlock()
	m.data = &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{VersioningData: data}}
}

var _ userDataManager = (*mockUserDataManager)(nil)

// TestWorkerCommandsPollTask_VersioningFieldsIgnored verifies that PollTask on a
// WorkerCommandsPartition does not reject polls that include versioning fields.
func TestWorkerCommandsPollTask_VersioningFieldsIgnored(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		pollMetadata *pollMetadata
	}{
		{
			name: "DeploymentOptions with versioned mode",
			pollMetadata: &pollMetadata{
				deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName:       "my-deployment",
					BuildId:              "v1",
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
				},
			},
		},
		{
			name: "WorkerVersionCapabilities with UseVersioning",
			pollMetadata: &pollMetadata{
				workerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
					BuildId:       "v1",
					UseVersioning: true,
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)

			ns, registry := createMockNamespaceCache(controller, namespace.Name(namespaceName))
			config := defaultTestConfig()
			config.EnableDeploymentVersions = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

			matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
			matchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()
			engine := createTestMatchingEngine(logger, controller, config, matchingClient, registry)

			f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
			require.NoError(t, err)
			partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_NEXUS).WorkerCommandsPartition()
			tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, ns.Name())
			userDataMgr := &mockUserDataManager{}

			pm, err := newTaskQueuePartitionManager(engine, ns, partition, tqConfig, logger, logger, metrics.NoopMetricsHandler, userDataMgr)
			require.NoError(t, err)
			engine.Start()
			pm.Start()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			err = pm.WaitUntilInitialized(ctx)
			require.NoError(t, err)

			// Poll with a short timeout — we expect no task (nothing dispatched),
			// but the poll must not fail with a versioning rejection error.
			pollCtx, pollCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer pollCancel()
			_, _, err = pm.PollTask(pollCtx, tc.pollMetadata)
			// errNoTasks is expected (no tasks dispatched). Any other error indicates
			// the versioning path incorrectly rejected the poll.
			require.ErrorIs(t, err, errNoTasks, "PollTask on WorkerCommandsPartition must not reject versioning fields")
		})
	}
}

func TestCloneTaskQueueStats_PreservesAllFields(t *testing.T) {
	original := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 42,
		ApproximateBacklogAge:   durationpb.New(5 * time.Minute),
		TasksAddRate:            10.5,
		TasksDispatchRate:       8.3,
		RateLimitingActive:      true,
	}
	cloned := cloneTaskQueueStats(original)

	require.Equal(t, original.ApproximateBacklogCount, cloned.ApproximateBacklogCount)
	require.Equal(t, original.ApproximateBacklogAge.AsDuration(), cloned.ApproximateBacklogAge.AsDuration())
	require.InDelta(t, original.TasksAddRate, cloned.TasksAddRate, 1e-9)
	require.InDelta(t, original.TasksDispatchRate, cloned.TasksDispatchRate, 1e-9)
	require.True(t, cloned.RateLimitingActive)
}

func TestCloneTaskQueueStats_Nil(t *testing.T) {
	cloned := cloneTaskQueueStats(nil)
	require.NotNil(t, cloned)
	require.False(t, cloned.RateLimitingActive)
}

func TestSplitTaskQueueStatsByRampPercentage_PreservesRateLimitingActive(t *testing.T) {
	original := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 10,
		ApproximateBacklogAge:   durationpb.New(2 * time.Minute),
		TasksAddRate:            20,
		TasksDispatchRate:       15,
		RateLimitingActive:      true,
	}
	currentShare, rampShare := splitTaskQueueStatsByRampPercentage(original, 30)

	require.True(t, currentShare.RateLimitingActive, "currentShare should preserve RateLimitingActive")
	require.True(t, rampShare.RateLimitingActive, "rampShare should preserve RateLimitingActive")
}

func TestSplitTaskQueueStatsByRampPercentage_RateLimitingFalse(t *testing.T) {
	original := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 10,
		ApproximateBacklogAge:   durationpb.New(2 * time.Minute),
		TasksAddRate:            20,
		TasksDispatchRate:       15,
		RateLimitingActive:      false,
	}
	currentShare, rampShare := splitTaskQueueStatsByRampPercentage(original, 30)

	require.False(t, currentShare.RateLimitingActive)
	require.False(t, rampShare.RateLimitingActive)
}

// TestStickyQueueAdjustedStats_VersioningAttributionSkipped verifies that the versioning
// attribution logic in Describe is skipped for sticky queues. Sticky queues don't route
// by version, so their stats should not be reduced by the current/ramping version shares.
func TestStickyQueueAdjustedStats_VersioningAttributionSkipped(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)

	ns, registry := createMockNamespaceCache(ctrl, namespace.Name(namespaceName))
	config := defaultTestConfig()

	matchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	matchingClient.EXPECT().ForceLoadTaskQueuePartition(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&matchingservice.ForceLoadTaskQueuePartitionResponse{}, nil).AnyTimes()
	engine := createTestMatchingEngine(logger, ctrl, config, matchingClient, registry)

	// Use a fixed time source so rate calculations are deterministic across reads.
	ts := clock.NewEventTimeSource()
	ts.Update(time.Now())
	engine.timeSource = ts

	// Create a sticky partition (like a real worker's sticky queue)
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	require.NoError(t, err)
	stickyPartition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition("my-sticky-queue")

	tqConfig := newTaskQueueConfig(stickyPartition.TaskQueue(), engine.config, ns.Name())

	// Seed user data with a current deployment version (no ramping).
	// This simulates a sticky queue that fetches user data from its normal queue,
	// which has a current deployment configured.
	const (
		deploymentName = "my-deployment"
		currentBuildID = "build-abc"
	)
	userDataMgr := &mockUserDataManager{
		data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
						DeploymentData: &persistencespb.DeploymentData{
							DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
								deploymentName: {
									RoutingConfig: &deploymentpb.RoutingConfig{
										CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
											DeploymentName: deploymentName,
											BuildId:        currentBuildID,
										},
										CurrentVersionChangedTime: timestamppb.New(time.Now().Add(-1 * time.Hour)),
									},
									Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
										currentBuildID: {RevisionNumber: 1, UpdateTime: timestamppb.Now()},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	pm, err := newTaskQueuePartitionManager(engine, ns, stickyPartition, tqConfig, logger, logger, metrics.NoopMetricsHandler, userDataMgr)
	require.NoError(t, err)
	engine.partitions[stickyPartition.Key()] = pm
	engine.Start()
	pm.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err = pm.WaitUntilInitialized(ctx)
	require.NoError(t, err)

	dbq := pm.defaultQueue()
	require.NotNil(t, dbq)

	// Simulate a task being added and dispatched on the sticky queue.
	dbqImpl := dbq.(*physicalTaskQueueManagerImpl)
	dbqImpl.incTaskTracker(dbqImpl.tasksAdded, 3, 1)
	dbqImpl.incTaskTracker(dbqImpl.tasksDispatched, 3, 1)

	// Advance time so the task tracker has positive elapsed time for rate calculation.
	ts.Advance(time.Second)

	// Verify the raw stats have non-zero rates (precondition for the test to be meaningful).
	rawStats := dbq.GetStatsByPriority(true)
	require.Greater(t, rawStats[3].TasksAddRate, float32(0))
	require.Greater(t, rawStats[3].TasksDispatchRate, float32(0))

	// GetPhysicalQueueAdjustedStats goes through Describe which applies versioning
	// attribution. For sticky queues, attribution should be skipped, so adjusted rates
	// should exactly match the raw rates.
	adjustedStats := pm.GetPhysicalQueueAdjustedStats(context.Background(), dbq)
	require.NotNil(t, adjustedStats)
	require.InDelta(t, rawStats[3].TasksAddRate, adjustedStats.TasksAddRate, 0)
	require.InDelta(t, rawStats[3].TasksDispatchRate, adjustedStats.TasksDispatchRate, 0)
}

func (s *PartitionManagerTestSuite) newEagerDispatchPartitionManager(
	defaultBacklogPriority priorityKey,
	versionBacklogPriorities map[PhysicalTaskQueueVersion]priorityKey,
) *taskQueuePartitionManagerImpl {
	defaultQueueFuture := future.NewFuture[physicalTaskQueueManager]()
	defaultQueueFuture.Set(s.newEagerDispatchPhysicalQueue(defaultBacklogPriority), nil)

	versionedQueues := make(map[PhysicalTaskQueueVersion]physicalTaskQueueManager, len(versionBacklogPriorities))
	for version, backlogPriority := range versionBacklogPriorities {
		versionedQueues[version] = s.newEagerDispatchPhysicalQueue(backlogPriority)
	}

	return &taskQueuePartitionManagerImpl{
		engine:             s.partitionMgr.engine,
		partition:          s.partitionMgr.partition,
		ns:                 s.partitionMgr.ns,
		config:             s.partitionMgr.config,
		versionedQueues:    versionedQueues,
		userDataManager:    s.partitionMgr.userDataManager,
		logger:             s.partitionMgr.logger,
		throttledLogger:    s.partitionMgr.throttledLogger,
		metricsHandler:     s.partitionMgr.metricsHandler,
		rateLimitManager:   s.partitionMgr.rateLimitManager,
		fcManager:          s.partitionMgr.fcManager,
		defaultQueueFuture: defaultQueueFuture,
	}
}

func workerDeploymentVersion(buildID string) *deploymentspb.WorkerDeploymentVersion {
	return &deploymentspb.WorkerDeploymentVersion{
		DeploymentName: "deployment",
		BuildId:        buildID,
	}
}

func (s *PartitionManagerTestSuite) newEagerDispatchPhysicalQueue(backlogPriority priorityKey) *MockphysicalTaskQueueManager {
	queue := NewMockphysicalTaskQueueManager(s.controller)
	queue.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
	queue.EXPECT().MarkAlive().AnyTimes()
	queue.EXPECT().NonNegligibleBacklogPriority().Return(backlogPriority).AnyTimes()
	return queue
}

func (s *PartitionManagerTestSuite) newRateLimitedEagerDispatchPartitionManager() *taskQueuePartitionManagerImpl {
	partitionMgr := s.newEagerDispatchPartitionManager(0, nil)
	limiter := newRateLimitManager(partitionMgr.userDataManager, partitionMgr.config, partitionMgr.partition.TaskQueue().TaskType())
	limiter.wholeQueueLimit = simplelimiter.MakeParams(1, 0)
	partitionMgr.rateLimitManager = limiter
	partitionMgr.fcManager = s.newEagerDispatchFCManager(partitionMgr)
	return partitionMgr
}

/*
TestSingleSessionPollRouting tests delegation to the physical queue manager:
1. Submit single-session workflow and activity polls, plus an ordinary sticky poll.
2. Verify the partition manager passes the original metadata to the physical queue.
3. Return its task and preserve the caller's acquisition flag.
*/
func (s *PartitionManagerTestSuite) TestSingleSessionPollRouting() {
	for _, tc := range []struct {
		name     string
		activity bool
		ordinary bool
	}{
		{name: "single session workflow"},
		{name: "single session activity", activity: true},
		{name: "ordinary sticky poll", ordinary: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			tv := testvars.New(t)
			pm := s.newEagerDispatchPartitionManager(0, nil)
			taskType := enumspb.TASK_QUEUE_TYPE_WORKFLOW
			if tc.activity {
				taskType = enumspb.TASK_QUEUE_TYPE_ACTIVITY
			}
			pm.partition = newTestTaskQueue(namespaceID, tv.TaskQueue().GetName(), taskType).StickyPartition(tv.StickyTaskQueue().GetName())
			queue := pm.defaultQueue().(*MockphysicalTaskQueueManager)
			metadata := &pollMetadata{}
			if !tc.ordinary {
				metadata.sessionOptions = &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tv.StickyTaskQueue().GetName()},
				}}
			}
			response := &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("token")}
			expected := newInternalStartedTask(&startedTaskInfo{workflowTaskInfo: response})
			queue.EXPECT().PollTask(gomock.Any(), metadata).Return(expected, nil)
			queue.EXPECT().MakePollerScalingDecision(gomock.Any(), gomock.Any(), expected).Return(nil)
			ctx := context.WithValue(t.Context(), identityKey, tv.WorkerIdentity())
			queue.EXPECT().UpdatePollerInfo(pollerIdentity(tv.WorkerIdentity()), metadata).Times(2)
			task, _, err := pm.PollTask(ctx, metadata)
			require.NoError(t, err)
			require.Same(t, expected, task)
			require.False(t, metadata.isSingleSessionAcquisitionInProgress())
		})
	}
}

/*
TestStickyBacklogNotificationBeforeQueueInitialization tests an early backlog advertisement:
1. Deliver a remote backlog update before the sticky queue finishes initialization.
2. Verify notification handling waits rather than discarding the update.
3. Finish initialization and verify the queue receives the advertised partition and priority.
*/
func (s *PartitionManagerTestSuite) TestStickyBacklogNotificationBeforeQueueInitialization() {
	synctest.Test(s.T(), func(t *testing.T) {
		tv := testvars.New(t)
		pm := s.newEagerDispatchPartitionManager(0, nil)
		pm.partition = newTestTaskQueue(namespaceID, tv.TaskQueue().GetName(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).
			StickyPartition(tv.StickyTaskQueue().GetName())
		queue := pm.defaultQueue().(*MockphysicalTaskQueueManager)
		pm.defaultQueueFuture = future.NewFuture[physicalTaskQueueManager]()
		queue.EXPECT().UpdateRemotePriorityBacklogs(remotePriorityBacklogSet{
			{partition: 2, priority: 3}: {},
		})
		done := make(chan struct{}, 1)
		go func() {
			pm.ephemeralDataChanged(&taskqueuespb.EphemeralData{
				Partition: []*taskqueuespb.EphemeralData_ByPartition{{
					Partition: 2,
					Version: []*taskqueuespb.EphemeralData_ByVersion{{
						BacklogPriorityLevels: 1 << 3,
					}},
				}},
			})
			done <- struct{}{}
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("backlog notification must wait for queue initialization")
		default:
		}
		pm.defaultQueueFuture.Set(queue, nil)
		await.Rcv(t, done)
	})
}

func (s *PartitionManagerTestSuite) newEagerDispatchFCManager(pm *taskQueuePartitionManagerImpl) *fcManager {
	readiness := fc.NewReadiness(clock.NewEventTimeSource().Update(time.Now()), nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	s.T().Cleanup(readiness.Stop)
	return newFCManager(pm.partition, pm.userDataManager, pm.rateLimitManager, readiness, dynamicconfig.GetBoolPropertyFn(false))
}

func (s *PartitionManagerTestSuite) TestWorkerRateChangeRefreshesLimiters() {
	const rps = 20
	pm, _, queue := s.newPartitionManagerForRateChange()
	queue.EXPECT().RefreshLimiters().Do(func() {
		s.requireQueueRateLimit(pm.rateLimitManager, rps)
	}).Times(1)

	pm.rateLimitManager.InjectWorkerRPS(&pollMetadata{
		taskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: wrapperspb.Double(rps)},
	})
}

func (s *PartitionManagerTestSuite) TestAPIRateChangeNotifiesQueue() {
	const rps = 20
	pm, userData, queue := s.newPartitionManagerForRateChange()
	queue.EXPECT().UserDataChanged().Do(func() {
		s.requireQueueRateLimit(pm.rateLimitManager, rps)
	}).Times(1)

	userData.data = &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {Config: &taskqueuepb.TaskQueueConfig{
				QueueRateLimit: &taskqueuepb.RateLimitConfig{RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rps}},
			}},
		},
	}}
	pm.userDataChanged(userData.data)
}

func (s *PartitionManagerTestSuite) newPartitionManagerForRateChange() (*taskQueuePartitionManagerImpl, *mockUserDataManager, *MockphysicalTaskQueueManager) {
	fixture := s.partitionMgr
	userData := fixture.userDataManager.(*mockUserDataManager)
	pm, err := newTaskQueuePartitionManager(fixture.engine, fixture.ns, fixture.partition,
		fixture.config, fixture.logger, fixture.throttledLogger, fixture.metricsHandler, userData)
	s.Require().NoError(err)
	s.T().Cleanup(pm.initCancel)

	rate := pm.rateLimitManager
	rate.Start()
	s.T().Cleanup(rate.Stop)
	queue := NewMockphysicalTaskQueueManager(s.controller)
	pm.defaultQueueFuture.Set(queue, nil)
	return pm, userData, queue
}

func (s *PartitionManagerTestSuite) requireQueueRateLimit(rate *rateLimitManager, rps float64) {
	s.T().Helper()
	want := simplelimiter.MakeParams(rps/float64(rate.GetNumReadPartitionsForTesting()), defaultBurstDuration)
	s.Equal(want, *rate.GetWholeQueueLimit())
}
