package recordactivitytaskstarted

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payloads"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/worker_versioning"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// mockRoutingInfoCache is a simple mock implementation of RoutingInfoCache for testing
type mockRoutingInfoCache struct {
	getCalled   bool
	putCalled   bool
	cacheHit    bool
	cachedData  *worker_versioning.RoutingInfo
	lastPutData *worker_versioning.RoutingInfo
}

func newMockRoutingInfoCache() *mockRoutingInfoCache {
	return &mockRoutingInfoCache{}
}

func (m *mockRoutingInfoCache) Get(
	namespaceID string,
	taskQueue string,
	taskQueueType enumspb.TaskQueueType,
) (worker_versioning.RoutingInfo, bool) {
	m.getCalled = true
	if !m.cacheHit || m.cachedData == nil {
		return worker_versioning.RoutingInfo{}, false
	}
	return *m.cachedData, true
}

func (m *mockRoutingInfoCache) Put(
	namespaceID string,
	taskQueue string,
	taskQueueType enumspb.TaskQueueType,
	current *deploymentspb.WorkerDeploymentVersion,
	currentRevisionNumber int64,
	ramping *deploymentspb.WorkerDeploymentVersion,
	rampPercentage float32,
	rampingRevisionNumber int64,
) {
	m.putCalled = true
	m.lastPutData = &worker_versioning.RoutingInfo{
		Current:               current,
		CurrentRevisionNumber: currentRevisionNumber,
		Ramping:               ramping,
		RampPercentage:        rampPercentage,
		RampingRevisionNumber: rampingRevisionNumber,
	}
}

func TestGetDeploymentVersionForWorkflowID_CacheHit(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	defer controller.Finish()

	mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	mockCache := newMockRoutingInfoCache()

	// Setup cache to return a hit
	mockCache.cacheHit = true
	mockCache.cachedData = &worker_versioning.RoutingInfo{
		Current: &deploymentspb.WorkerDeploymentVersion{
			DeploymentName: "deployment-1",
			BuildId:        "build-1",
		},
		CurrentRevisionNumber: 100,
		Ramping: &deploymentspb.WorkerDeploymentVersion{
			DeploymentName: "deployment-2",
			BuildId:        "build-2",
		},
		RampPercentage:        0.3,
		RampingRevisionNumber: 200,
	}

	// Matching client should NOT be called when cache hits
	mockMatchingClient.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).Times(0)

	ctx := context.Background()
	namespaceID := "test-namespace"
	taskQueue := "test-queue"
	workflowID := "test-workflow-1"

	// Call the function
	targetVersion, targetRevNum, err := getDeploymentVersionAndRevisionNumberForWorkflowID(
		ctx,
		namespaceID,
		taskQueue,
		enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		mockMatchingClient,
		mockCache,
		workflowID,
	)

	// Verify cache was queried
	assert.True(t, mockCache.getCalled, "Cache Get should have been called")
	assert.False(t, mockCache.putCalled, "Cache Put should NOT have been called on cache hit")

	// Verify result is based on cached data
	require.NoError(t, err)
	assert.NotNil(t, targetVersion)

	// The result should be computed using FindTargetDeploymentVersionAndRevisionNumberForWorkflowID
	// with the cached routing info
	expectedVersion, expectedRevNum := worker_versioning.FindTargetDeploymentVersionAndRevisionNumberForWorkflowID(
		mockCache.cachedData.Current,
		mockCache.cachedData.CurrentRevisionNumber,
		mockCache.cachedData.Ramping,
		mockCache.cachedData.RampPercentage,
		mockCache.cachedData.RampingRevisionNumber,
		workflowID,
		false,
	)
	assert.Equal(t, expectedVersion, targetVersion)
	assert.Equal(t, expectedRevNum, targetRevNum)
}

func TestGetDeploymentVersionForWorkflowID_CacheMiss(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	defer controller.Finish()

	mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	mockCache := newMockRoutingInfoCache()

	// Setup cache to return a miss
	mockCache.cacheHit = false

	currentTime := timestamppb.Now()

	currentVersion := &deploymentspb.WorkerDeploymentVersion{
		DeploymentName: "current-deployment",
		BuildId:        "current-build",
	}

	// Mock matching client response with VersionedTaskQueueUserData
	mockMatchingClient.EXPECT().GetTaskQueueUserData(
		gomock.Any(),
		&matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:   "test-namespace",
			TaskQueue:     "test-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	).Return(&matchingservice.GetTaskQueueUserDataResponse{
		UserData: &persistencespb.VersionedTaskQueueUserData{
			Version: 1,
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
						DeploymentData: &persistencespb.DeploymentData{
							Versions: []*deploymentspb.DeploymentVersionData{
								{
									Version:           currentVersion,
									CurrentSinceTime:  currentTime,
									RoutingUpdateTime: currentTime,
								},
							},
						},
					},
				},
			},
		},
	}, nil)

	ctx := context.Background()
	namespaceID := "test-namespace"
	taskQueue := "test-queue"
	workflowID := "test-workflow-1"

	// Call the function
	targetVersion, _, err := getDeploymentVersionAndRevisionNumberForWorkflowID(
		ctx,
		namespaceID,
		taskQueue,
		enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		mockMatchingClient,
		mockCache,
		workflowID,
	)

	// Verify cache was queried and populated
	assert.True(t, mockCache.getCalled, "Cache Get should have been called")
	assert.True(t, mockCache.putCalled, "Cache Put should have been called on cache miss")

	// Verify the cached data was populated correctly
	require.NotNil(t, mockCache.lastPutData)
	assert.Equal(t, currentVersion, mockCache.lastPutData.Current)

	// Verify result
	require.NoError(t, err)
	assert.NotNil(t, targetVersion)
}

func TestGetDeploymentVersionForWorkflowID_UnversionedTaskQueue(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	defer controller.Finish()

	mockMatchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	mockCache := newMockRoutingInfoCache()

	// Setup cache miss
	mockCache.cacheHit = false

	// Mock matching client response with no versioning data
	mockMatchingClient.EXPECT().GetTaskQueueUserData(
		gomock.Any(),
		gomock.Any(),
	).Return(&matchingservice.GetTaskQueueUserDataResponse{
		UserData: &persistencespb.VersionedTaskQueueUserData{
			Version: 1,
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					// No entry for TASK_QUEUE_TYPE_WORKFLOW - unversioned
				},
			},
		},
	}, nil)

	ctx := context.Background()
	namespaceID := "test-namespace"
	taskQueue := "unversioned-queue"
	workflowID := "test-workflow-1"

	// Call the function
	targetVersion, targetRevNum, err := getDeploymentVersionAndRevisionNumberForWorkflowID(
		ctx,
		namespaceID,
		taskQueue,
		enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		mockMatchingClient,
		mockCache,
		workflowID,
	)

	// Verify cache was queried and populated even for unversioned task queue
	assert.True(t, mockCache.getCalled, "Cache Get should have been called")
	assert.True(t, mockCache.putCalled, "Cache Put should have been called even for unversioned task queue")

	// Verify the cached data for unversioned task queue (all nil/zero)
	require.NotNil(t, mockCache.lastPutData)
	assert.Nil(t, mockCache.lastPutData.Current, "Cached current should be nil for unversioned")
	assert.Equal(t, int64(0), mockCache.lastPutData.CurrentRevisionNumber, "Cached current rev should be 0")
	assert.Nil(t, mockCache.lastPutData.Ramping, "Cached ramping should be nil for unversioned")
	assert.InDelta(t, float32(0), mockCache.lastPutData.RampPercentage, 0.0001, "Cached ramp percentage should be 0")
	assert.Equal(t, int64(0), mockCache.lastPutData.RampingRevisionNumber, "Cached ramping rev should be 0")

	// Verify result for unversioned task queue
	require.NoError(t, err)
	assert.Nil(t, targetVersion, "Unversioned task queue should return nil version")
	assert.Equal(t, int64(0), targetRevNum, "Unversioned task queue should return 0 revision number")
}

const testClusterName = "active"

// setupMutableStateWithStartedActivity creates mock shard and mutable state with an activity
// that is already started (StartedEventId != EmptyEventID). The activity's StartedClock is set
// to the provided value. Returns the mocks and a request whose RequestId matches the activity's,
// so the call will hit the duplicate-request early-return path in recordActivityTaskStarted.
func setupMutableStateWithStartedActivity(t *testing.T, startedClock *clockspb.VectorClock) (
	*historyi.MockShardContext,
	*historyi.MockMutableState,
	*historyservice.RecordActivityTaskStartedRequest,
) {
	t.Helper()
	ctrl := gomock.NewController(t)

	mockShard := historyi.NewMockShardContext(ctrl)
	mockMS := historyi.NewMockMutableState(ctrl)

	nsID := uuid.New().String()
	scheduledEventID := int64(5)
	requestID := "test-request-id"

	// Namespace registry
	nsEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: nsID, Name: "test-namespace"},
		&persistencespb.NamespaceConfig{},
		testClusterName,
	)
	mockNSReg := namespace.NewMockRegistry(ctrl)
	mockNSReg.EXPECT().GetNamespaceByID(namespace.ID(nsID)).Return(nsEntry, nil)

	// Cluster metadata
	mockClusterMeta := cluster.NewMockMetadata(ctrl)
	mockClusterMeta.EXPECT().GetCurrentClusterName().Return(testClusterName)

	mockShard.EXPECT().GetNamespaceRegistry().Return(mockNSReg)
	mockShard.EXPECT().GetClusterMetadata().Return(mockClusterMeta)
	mockShard.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()

	ai := &persistencespb.ActivityInfo{
		ScheduledEventId: scheduledEventID,
		StartedEventId:   7, // already started
		RequestId:        requestID,
		StartedTime:      timestamppb.Now(),
		Attempt:          2,
		StartedClock:     startedClock,

		ScheduledTime:               timestamppb.Now(),
		LastHeartbeatDetails:        payloads.EncodeString("heartbeat details"),
		Version:                     3,
		StartVersion:                4,
		RetryInitialInterval:        durationpb.New(time.Second),
		RetryBackoffCoefficient:     2,
		RetryMaximumInterval:        durationpb.New(time.Minute),
		RetryMaximumAttempts:        5,
		RetryNonRetryableErrorTypes: []string{"non-retryable"},
	}

	mockMS.EXPECT().GetActivityInfo(scheduledEventID).Return(ai, true)
	mockMS.EXPECT().GetWorkflowType().Return(&commonpb.WorkflowType{Name: "test-workflow-type"}).AnyTimes()
	mockMS.EXPECT().GetActivityScheduledEvent(gomock.Any(), scheduledEventID).Return(
		&historypb.HistoryEvent{EventId: scheduledEventID}, nil,
	)
	mockMS.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{})

	request := &historyservice.RecordActivityTaskStartedRequest{
		NamespaceId: nsID,
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-wf-id",
			RunId:      "test-run-id",
		},
		ScheduledEventId: scheduledEventID,
		RequestId:        requestID,
	}

	return mockShard, mockMS, request
}

// TestRecordActivityTaskStarted_DuplicateRequest_NilStartedClock verifies that
// when a duplicate RecordActivityTaskStarted request arrives for an activity
// started before the StartedClock field was added (StartedClock is nil), the response
// still contains a non-nil Clock for the shard staleness check.
func TestRecordActivityTaskStarted_DuplicateRequest_NilStartedClock(t *testing.T) {
	mockShard, mockMS, request := setupMutableStateWithStartedActivity(t, nil /* no StartedClock */)

	// Should call NewVectorClock as fallback for nil StartedClock
	fallbackClock := &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 42}
	mockShard.EXPECT().NewVectorClock().Return(fallbackClock, nil)

	resp, code, err := recordActivityTaskStarted(
		context.Background(), mockShard, mockMS, request, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, rejectCodeAlreadyAccepted, code)
	require.NotNil(t, resp.Clock, "Clock must be non-nil even for pre-deploy activities")
	require.Equal(t, fallbackClock, resp.Clock)
}

// TestRecordActivityTaskStarted_DuplicateRequest_WithStartedClock verifies that
// when StartedClock is stored, the stored clock is returned without creating a new one.
func TestRecordActivityTaskStarted_DuplicateRequest_WithStartedClock(t *testing.T) {
	storedClock := &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 100}
	mockShard, mockMS, request := setupMutableStateWithStartedActivity(t, storedClock)

	// Should NOT call NewVectorClock since StartedClock is available
	mockShard.EXPECT().NewVectorClock().Times(0)

	resp, code, err := recordActivityTaskStarted(
		context.Background(), mockShard, mockMS, request, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, rejectCodeAlreadyAccepted, code)
	require.Equal(t, storedClock, resp.Clock, "Should return the stored StartedClock")
}

// The response to a duplicate request may be the only one that reaches a worker, so it needs everything that the
// response to the first request had.
func TestRecordActivityTaskStarted_DuplicateRequest_ReturnsCompleteResponse(t *testing.T) {
	storedClock := &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 100}
	mockShard, mockMS, request := setupMutableStateWithStartedActivity(t, storedClock)

	resp, code, err := recordActivityTaskStarted(
		context.Background(), mockShard, mockMS, request, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, rejectCodeAlreadyAccepted, code)
	require.NotNil(t, resp.GetStartedTime())
	require.NotNil(t, resp.GetCurrentAttemptScheduledTime())
	protorequire.ProtoEqual(t, &historyservice.RecordActivityTaskStartedResponse{
		ScheduledEvent:              &historypb.HistoryEvent{EventId: request.GetScheduledEventId()},
		StartedTime:                 resp.GetStartedTime(),
		Attempt:                     2,
		CurrentAttemptScheduledTime: resp.GetCurrentAttemptScheduledTime(),
		HeartbeatDetails:            payloads.EncodeString("heartbeat details"),
		WorkflowType:                &commonpb.WorkflowType{Name: "test-workflow-type"},
		WorkflowNamespace:           "test-namespace",
		Clock:                       storedClock,
		Version:                     3,
		StartVersion:                4,
		Priority:                    resp.GetPriority(),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:        durationpb.New(time.Second),
			BackoffCoefficient:     2,
			MaximumInterval:        durationpb.New(time.Minute),
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{"non-retryable"},
		},
	}, resp)
}

func setupActivityOnNotActiveCluster(t *testing.T, ai *persistencespb.ActivityInfo, requestID string, stamp int32) (
	*historyi.MockShardContext,
	*historyi.MockMutableState,
	*historyservice.RecordActivityTaskStartedRequest,
) {
	t.Helper()
	ctrl := gomock.NewController(t)

	mockShard := historyi.NewMockShardContext(ctrl)
	mockMS := historyi.NewMockMutableState(ctrl)

	nsID := uuid.New().String()
	nsEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: nsID, Name: "test-namespace"},
		&persistencespb.NamespaceConfig{},
		testClusterName,
	)
	mockNSReg := namespace.NewMockRegistry(ctrl)
	mockNSReg.EXPECT().GetNamespaceByID(namespace.ID(nsID)).Return(nsEntry, nil).AnyTimes()
	mockClusterMeta := cluster.NewMockMetadata(ctrl)
	mockClusterMeta.EXPECT().GetCurrentClusterName().Return("not-" + testClusterName).AnyTimes()

	mockShard.EXPECT().GetNamespaceRegistry().Return(mockNSReg).AnyTimes()
	mockShard.EXPECT().GetClusterMetadata().Return(mockClusterMeta).AnyTimes()
	mockShard.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()

	mockMS.EXPECT().GetActivityInfo(ai.ScheduledEventId).Return(ai, true)
	mockMS.EXPECT().GetActivityScheduledEvent(gomock.Any(), ai.ScheduledEventId).Return(
		&historypb.HistoryEvent{EventId: ai.ScheduledEventId}, nil,
	)
	mockMS.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{})

	request := &historyservice.RecordActivityTaskStartedRequest{
		NamespaceId: nsID,
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-wf-id",
			RunId:      "test-run-id",
		},
		ScheduledEventId: ai.ScheduledEventId,
		RequestId:        requestID,
		Stamp:            stamp,
	}
	return mockShard, mockMS, request
}

// After an MCN handover, a cell that is no longer active for a workflow may still hold matching tasks
// for it. Those tasks must be validated against this cell's copy of the workflow before the active
// check, so that obsolete tasks are dropped by matching instead of being redispatched forever.
func TestRecordActivityTaskStarted_NotActiveCluster(t *testing.T) {
	t.Run("Activity already started elsewhere is reported as started", func(t *testing.T) {
		ai := &persistencespb.ActivityInfo{ScheduledEventId: 5, StartedEventId: 7, RequestId: "other-request"}
		mockShard, mockMS, request := setupActivityOnNotActiveCluster(t, ai, "test-request-id", 0)

		_, _, err := recordActivityTaskStarted(context.Background(), mockShard, mockMS, request, nil, nil)
		var alreadyStartedErr *serviceerrors.TaskAlreadyStarted
		require.ErrorAs(t, err, &alreadyStartedErr)
	})

	t.Run("Stamp mismatch is reported as obsolete", func(t *testing.T) {
		ai := &persistencespb.ActivityInfo{
			ScheduledEventId: 5,
			StartedEventId:   common.EmptyEventID,
			Stamp:            2,
			ActivityType:     &commonpb.ActivityType{Name: "test-activity"},
		}
		mockShard, mockMS, request := setupActivityOnNotActiveCluster(t, ai, "test-request-id", 1)

		_, _, err := recordActivityTaskStarted(context.Background(), mockShard, mockMS, request, nil, nil)
		var obsoleteErr *serviceerrors.ObsoleteMatchingTask
		require.ErrorAs(t, err, &obsoleteErr)
	})

	t.Run("Valid activity is rejected as namespace not active", func(t *testing.T) {
		ai := &persistencespb.ActivityInfo{ScheduledEventId: 5, StartedEventId: common.EmptyEventID, Stamp: 1}
		mockShard, mockMS, request := setupActivityOnNotActiveCluster(t, ai, "test-request-id", 1)

		_, _, err := recordActivityTaskStarted(context.Background(), mockShard, mockMS, request, nil, nil)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})

	t.Run("Retry of a start recorded by the same request is rejected as namespace not active", func(t *testing.T) {
		ai := &persistencespb.ActivityInfo{ScheduledEventId: 5, StartedEventId: 7, RequestId: "test-request-id"}
		mockShard, mockMS, request := setupActivityOnNotActiveCluster(t, ai, "test-request-id", 0)

		_, _, err := recordActivityTaskStarted(context.Background(), mockShard, mockMS, request, nil, nil)
		var notActiveErr *serviceerror.NamespaceNotActive
		require.ErrorAs(t, err, &notActiveErr)
	})
}
