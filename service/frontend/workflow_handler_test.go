package frontend

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	activitypb "go.temporal.io/api/activity/v1"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	filterpb "go.temporal.io/api/filter/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	batchspb "go.temporal.io/server/api/batch/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/archiver/provider"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	dc "go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/resourcetest"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/tasktoken"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/worker/batcher"
	"go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	numHistoryShards = 10
	esIndexName      = ""

	testWorkflowID            = "test-workflow-id"
	testRunID                 = "test-run-id"
	testHistoryArchivalURI    = "testScheme://history/URI"
	testVisibilityArchivalURI = "testScheme://visibility/URI"
)

type (
	WorkflowHandlerSuite struct {
		suite.Suite
		protorequire.ProtoAssertions
		*require.Assertions

		controller                         *gomock.Controller
		mockResource                       *resourcetest.Test
		mockNamespaceCache                 *namespace.MockRegistry
		mockHistoryClient                  *historyservicemock.MockHistoryServiceClient
		mockClusterMetadata                *cluster.MockMetadata
		mockSearchAttributesProvider       *searchattribute.MockProvider
		mockSearchAttributesMapperProvider *searchattribute.MockMapperProvider
		mockMatchingClient                 *matchingservicemock.MockMatchingServiceClient

		mockProducer           *persistence.MockNamespaceReplicationQueue
		mockMetadataMgr        *persistence.MockMetadataManager
		mockExecutionManager   *persistence.MockExecutionManager
		mockVisibilityMgr      *manager.MockVisibilityManager
		mockArchivalMetadata   archiver.MetadataMock
		mockArchiverProvider   *provider.MockArchiverProvider
		mockHistoryArchiver    *archiver.MockHistoryArchiver
		mockVisibilityArchiver *archiver.MockVisibilityArchiver

		tokenSerializer *tasktoken.Serializer

		testNamespace   namespace.Name
		testNamespaceID namespace.ID
	}
)

var testNamespaceID = primitives.MustValidateUUID("deadbeef-c001-4567-890a-bcdef0123456")

func TestWorkflowHandlerSuite(t *testing.T) {
	s := new(WorkflowHandlerSuite)
	suite.Run(t, s)
}

func TestValidatePollVersioningInfo(t *testing.T) {
	testCases := []struct {
		name                   string
		capabilities           *commonpb.WorkerVersionCapabilities
		deploymentOptions      *deploymentpb.WorkerDeploymentOptions
		blockOldPollers        bool
		expectDeprecated       bool
		expectedVersion        string
		expectedAction         string
		expectPermissionDenied bool
	}{
		{
			name: "unversioned poller",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId: "build-id",
			},
		},
		{
			name: "v0.1 or v0.2 poller allowed",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "build-id",
				UseVersioning: true,
			},
			expectDeprecated: true,
			expectedVersion:  deprecatedWorkerVersioningV1OrV2,
			expectedAction:   deprecatedWorkerVersioningPollAllowed,
		},
		{
			name: "v0.3 poller allowed",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:              "build-id",
				UseVersioning:        true,
				DeploymentSeriesName: "deployment-series",
			},
			expectDeprecated: true,
			expectedVersion:  deprecatedWorkerVersioningV3,
			expectedAction:   deprecatedWorkerVersioningPollAllowed,
		},
		{
			name: "current versioned poller not classified as deprecated",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:              "legacy-build-id",
				UseVersioning:        true,
				DeploymentSeriesName: "legacy-deployment-series",
			},
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
				DeploymentName:       "deployment",
				BuildId:              "build-id",
				WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
			},
			blockOldPollers: true,
		},
		{
			name: "v0.1 or v0.2 poller blocked",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "build-id",
				UseVersioning: true,
			},
			blockOldPollers:        true,
			expectDeprecated:       true,
			expectedVersion:        deprecatedWorkerVersioningV1OrV2,
			expectedAction:         deprecatedWorkerVersioningPollBlocked,
			expectPermissionDenied: true,
		},
		{
			name: "v0.3 poller blocked",
			capabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:              "build-id",
				UseVersioning:        true,
				DeploymentSeriesName: "deployment-series",
			},
			blockOldPollers:        true,
			expectDeprecated:       true,
			expectedVersion:        deprecatedWorkerVersioningV3,
			expectedAction:         deprecatedWorkerVersioningPollBlocked,
			expectPermissionDenied: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := NewConfig(dc.NewNoopCollection(), numHistoryShards)
			config.BlockOldVersioningPollers = dc.GetBoolPropertyFnFilteredByNamespace(tc.blockOldPollers)
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			ctx := interceptor.AddTelemetryContext(context.Background(), metricsHandler)
			handler := &WorkflowHandler{
				config: config,
				logger: log.NewNoopLogger(),
			}

			err := handler.validatePollVersioningInfo(
				ctx,
				"namespace",
				tc.capabilities,
				tc.deploymentOptions,
				&taskqueuepb.TaskQueue{Name: "task-queue"},
			)
			if tc.expectPermissionDenied {
				var permissionDenied *serviceerror.PermissionDenied
				require.ErrorAs(t, err, &permissionDenied)
				require.ErrorIs(t, err, errOldWorkerVersioningPollerNotAllowed)
			} else {
				require.NoError(t, err)
			}

			recordings := capture.SnapshotMetric(metrics.DeprecatedWorkerVersioningPollCounter.Name())
			if !tc.expectDeprecated {
				require.Empty(t, recordings)
				return
			}
			require.Equal(t, []*metricstest.CapturedRecording{
				{
					Value: int64(1),
					Tags: map[string]string{
						"action_type":               tc.expectedAction,
						"worker_versioning_version": tc.expectedVersion,
					},
				},
			}, recordings)
		})
	}
}

func (s *WorkflowHandlerSuite) SetupSuite() {
}

func (s *WorkflowHandlerSuite) TearDownSuite() {
}

func (s *WorkflowHandlerSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())

	s.testNamespace = "test-namespace"
	s.testNamespaceID = "e4f90ec0-1313-45be-9877-8aa41f72a45a"

	s.controller = gomock.NewController(s.T())
	s.mockResource = resourcetest.NewTest(s.controller, primitives.FrontendService)
	s.mockNamespaceCache = s.mockResource.NamespaceCache
	s.mockHistoryClient = s.mockResource.HistoryClient
	s.mockClusterMetadata = s.mockResource.ClusterMetadata
	s.mockSearchAttributesProvider = s.mockResource.SearchAttributesProvider
	s.mockSearchAttributesMapperProvider = s.mockResource.SearchAttributesMapperProvider
	s.mockMetadataMgr = s.mockResource.MetadataMgr
	s.mockExecutionManager = s.mockResource.ExecutionMgr
	s.mockVisibilityMgr = s.mockResource.VisibilityManager
	s.mockArchivalMetadata = s.mockResource.ArchivalMetadata
	s.mockArchiverProvider = s.mockResource.ArchiverProvider
	s.mockMatchingClient = s.mockResource.MatchingClient

	s.mockProducer = persistence.NewMockNamespaceReplicationQueue(s.controller)
	s.mockHistoryArchiver = archiver.NewMockHistoryArchiver(s.controller)
	s.mockVisibilityArchiver = archiver.NewMockVisibilityArchiver(s.controller)
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	s.tokenSerializer = tasktoken.NewSerializer()

	s.mockVisibilityMgr.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName}).AnyTimes()
	s.mockExecutionManager.EXPECT().GetName().Return("mock-execution-manager").AnyTimes()
}

func (s *WorkflowHandlerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *WorkflowHandlerSuite) getWorkflowHandler(config *Config) *WorkflowHandler {
	s.mockVisibilityMgr.EXPECT().GetIndexName().Return(esIndexName).AnyTimes()
	healthInterceptor := interceptor.NewHealthInterceptor()
	healthInterceptor.SetHealthy(true)

	cbValidator, err := callbacks.NewValidator(test.NewCallbacksValidatorConfig(), s.mockNamespaceCache)
	s.NoError(err)
	linkValidator := test.NewLinksValidator(s.T(), test.NewLinksValidatorConfig())

	saValidator := searchattribute.NewValidator(
		s.mockResource.GetSearchAttributesProvider(),
		s.mockResource.GetSearchAttributesMapperProvider(),
		config.SearchAttributesNumberOfKeysLimit,
		config.SearchAttributesSizeOfValueLimit,
		config.SearchAttributesTotalSizeLimit,
		s.mockResource.GetVisibilityManager(),
		visibility.AllowListForValidation(
			s.mockResource.GetVisibilityManager().GetStoreNames(),
			config.VisibilityAllowList,
		),
		config.SuppressErrorSetSystemSearchAttribute,
		metrics.NoopMetricsHandler,
		log.NewNoopLogger(),
	)
	nsHandler := newNamespaceHandler(
		s.mockResource.GetLogger(),
		wideevents.NoopLogger(),
		s.mockResource.GetMetadataManager(),
		s.mockResource.GetNamespaceRegistry(),
		s.mockResource.GetClusterMetadata(),
		nsreplication.NewReplicator(
			s.mockProducer,
			s.mockResource.GetLogger(),
			wideevents.NoopLogger(),
			config.EmitNamespaceLifecycleEvents,
			s.mockResource.GetClusterMetadata().GetCurrentClusterName(),
		),
		s.mockResource.GetArchivalMetadata(),
		s.mockResource.GetArchiverProvider(),
		nil,
		nil,
		clock.NewRealTimeSource(),
		config,
		nil,
		metrics.NoopMetricsHandler,
		namespace.NewDefaultReplicationResolverFactory(),
	)
	return NewWorkflowHandler(
		cbValidator,
		linkValidator,
		config,
		nsHandler,
		s.mockResource.GetVisibilityManager(),
		s.mockResource.GetLogger(),
		s.mockResource.GetThrottledLogger(),
		s.mockResource.GetExecutionManager().GetName(),
		s.mockResource.GetClusterMetadataManager(),
		s.mockResource.GetHistoryClient(),
		s.mockResource.GetMatchingClient(),
		nil, // Not initializing the worker state machine client here.
		nil,
		nil, // Not initializing the scheduler client here.
		s.mockResource.GetArchiverProvider(),
		s.mockResource.GetPayloadSerializer(),
		s.mockResource.GetNamespaceRegistry(),
		s.mockResource.GetSearchAttributesMapperProvider(),
		s.mockResource.GetSearchAttributesProvider(),
		saValidator,
		s.mockResource.GetClusterMetadata(),
		s.mockResource.GetArchivalMetadata(),
		health.NewServer(),
		s.mockResource.GetMembershipMonitor(),
		healthInterceptor,
		scheduler.NewSpecBuilder(func() int { return 0 }, func() int { return 0 }),
		true,
		nil, // Not testing activity handler here
		nexusoperation.NewFrontendHandler(
			nil,
			nil,
			s.mockResource.GetLogger(),
			s.mockResource.GetThrottledLogger(),
			metrics.NoopMetricsHandler,
			s.mockResource.GetNamespaceRegistry(),
			nil,
			s.mockResource.GetSearchAttributesMapperProvider(),
			nil,
			nil,
			nil,
		),
		nil, // Not testing CHASM registry here
		quotas.NoopRequestRateLimiter,
		workflow.NewValidator(
			workflow.NewConfig(dc.NewCollection(dc.StaticClient{
				dc.WorkflowTimeSkippingEnabled.Key(): config.WorkflowTimeSkippingEnabled(s.testNamespace.String()),
			}, log.NewNoopLogger())),
			s.mockSearchAttributesMapperProvider,
			saValidator,
			linkValidator,
		),
	)
}

func (s *WorkflowHandlerSuite) TestRespondNexusTaskCompleted_PreservesTaskQueueKindFromToken() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	testCases := []struct {
		name         string
		kind         enumspb.TaskQueueKind
		expectedKind enumspb.TaskQueueKind
	}{
		{
			name:         "worker commands kind preserved",
			kind:         enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
			expectedKind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
		},
		{
			name:         "normal kind preserved",
			kind:         enumspb.TASK_QUEUE_KIND_NORMAL,
			expectedKind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		{
			name:         "unspecified defaults to normal",
			kind:         enumspb.TASK_QUEUE_KIND_UNSPECIFIED,
			expectedKind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			token, err := s.tokenSerializer.SerializeNexusTaskToken(&tokenspb.NexusTask{
				NamespaceId:   s.testNamespaceID.String(),
				TaskQueue:     "test-tq",
				TaskId:        "test-task-id",
				TaskQueueKind: tc.kind,
			})
			s.NoError(err)

			s.mockMatchingClient.EXPECT().
				RespondNexusTaskCompleted(gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, req *matchingservice.RespondNexusTaskCompletedRequest, _ ...grpc.CallOption) (*matchingservice.RespondNexusTaskCompletedResponse, error) {
					s.Require().Equal(s.testNamespaceID.String(), req.GetNamespaceId())
					s.Require().Equal("test-task-id", req.GetTaskId())
					s.Equal(tc.expectedKind, req.GetTaskQueue().GetKind())
					return &matchingservice.RespondNexusTaskCompletedResponse{}, nil
				})

			_, err = wh.RespondNexusTaskCompleted(context.Background(), &workflowservice.RespondNexusTaskCompletedRequest{
				Namespace: s.testNamespace.String(),
				TaskToken: token,
			})
			s.NoError(err)
		})
	}
}

func (s *WorkflowHandlerSuite) TestRespondNexusTaskFailed_PreservesTaskQueueKindFromToken() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	testCases := []struct {
		name         string
		kind         enumspb.TaskQueueKind
		expectedKind enumspb.TaskQueueKind
	}{
		{
			name:         "worker commands kind preserved",
			kind:         enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
			expectedKind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS,
		},
		{
			name:         "normal kind preserved",
			kind:         enumspb.TASK_QUEUE_KIND_NORMAL,
			expectedKind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		{
			name:         "unspecified defaults to normal",
			kind:         enumspb.TASK_QUEUE_KIND_UNSPECIFIED,
			expectedKind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			token, err := s.tokenSerializer.SerializeNexusTaskToken(&tokenspb.NexusTask{
				NamespaceId:   s.testNamespaceID.String(),
				TaskQueue:     "test-tq",
				TaskId:        "test-task-id",
				TaskQueueKind: tc.kind,
			})
			s.NoError(err)

			s.mockMatchingClient.EXPECT().
				RespondNexusTaskFailed(gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, req *matchingservice.RespondNexusTaskFailedRequest, _ ...grpc.CallOption) (*matchingservice.RespondNexusTaskFailedResponse, error) {
					s.Require().Equal(s.testNamespaceID.String(), req.GetNamespaceId())
					s.Require().Equal("test-task-id", req.GetTaskId())
					s.Equal(tc.expectedKind, req.GetTaskQueue().GetKind())
					return &matchingservice.RespondNexusTaskFailedResponse{}, nil
				})

			_, err = wh.RespondNexusTaskFailed(context.Background(), &workflowservice.RespondNexusTaskFailedRequest{
				Namespace: s.testNamespace.String(),
				TaskToken: token,
				Failure: &failurepb.Failure{
					Message: "test failure",
					FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{
						NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{},
					},
				},
			})
			s.NoError(err)
		})
	}
}

func (s *WorkflowHandlerSuite) TestPollNexusTaskQueue_EmptyLongPollReturnsNonNilResponse() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil).AnyTimes()

	// An empty long poll: matching returns a response whose inner Response is nil. The handler
	// must not surface that as a typed-nil pointer, which would panic downstream interceptors.
	s.mockMatchingClient.EXPECT().
		PollNexusTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&matchingservice.PollNexusTaskQueueResponse{}, nil)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	resp, err := wh.PollNexusTaskQueue(ctx, &workflowservice.PollNexusTaskQueueRequest{
		Namespace: s.testNamespace.String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: "test-tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
	})
	s.NoError(err)
	s.NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestCheckWorkerDeploymentReadRateLimitResourceExhaustedScope() {
	rateLimiter := quotas.NewMockRequestRateLimiter(s.controller)
	wh := &WorkflowHandler{
		workerDeploymentReadRateLimiter: rateLimiter,
	}
	ctx := headers.SetCallerInfo(
		context.Background(),
		headers.NewCallerInfo("test-caller", headers.CallerTypeAPI, "test-origin"),
	)
	expectedRequest := quotas.NewRequest(
		"DescribeWorkerDeployment",
		1,
		s.testNamespace.String(),
		headers.CallerTypeAPI,
		-1,
		"test-origin",
	)
	rateLimiter.EXPECT().Allow(gomock.Any(), expectedRequest).Return(false)

	err := wh.checkWorkerDeploymentReadRateLimit(ctx, s.testNamespace.String(), "DescribeWorkerDeployment")

	var resourceExhaustedErr *serviceerror.ResourceExhausted
	s.Require().ErrorAs(err, &resourceExhaustedErr)
	s.Equal(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, resourceExhaustedErr.Cause)
	s.Equal(enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE, resourceExhaustedErr.Scope)
}

func (s *WorkflowHandlerSuite) TestDisableListVisibilityByFilter() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	config := s.newConfig()
	config.DisableListVisibilityByFilter = dc.GetBoolPropertyFnFilteredByNamespace(true)

	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().GetReadStoreName(testNamespace).Return("").AnyTimes()

	// test list open by wid
	listRequest := &workflowservice.ListOpenWorkflowExecutionsRequest{
		Namespace: testNamespace.String(),
		StartTimeFilter: &filterpb.StartTimeFilter{
			EarliestTime: nil,
			LatestTime:   timestamppb.New(time.Now().UTC()),
		},
		Filters: &workflowservice.ListOpenWorkflowExecutionsRequest_ExecutionFilter{ExecutionFilter: &filterpb.WorkflowExecutionFilter{
			WorkflowId: "wid",
		}},
	}
	_, err := wh.ListOpenWorkflowExecutions(context.Background(), listRequest)
	s.Error(err)
	s.Equal(errListNotAllowed, err)

	// test list open by workflow type
	listRequest.Filters = &workflowservice.ListOpenWorkflowExecutionsRequest_TypeFilter{TypeFilter: &filterpb.WorkflowTypeFilter{
		Name: "workflow-type",
	}}
	_, err = wh.ListOpenWorkflowExecutions(context.Background(), listRequest)
	s.Error(err)
	s.Equal(errListNotAllowed, err)

	// test list close by wid
	listRequest2 := &workflowservice.ListClosedWorkflowExecutionsRequest{
		Namespace: testNamespace.String(),
		StartTimeFilter: &filterpb.StartTimeFilter{
			EarliestTime: nil,
			LatestTime:   timestamppb.New(time.Now().UTC()),
		},
		Filters: &workflowservice.ListClosedWorkflowExecutionsRequest_ExecutionFilter{ExecutionFilter: &filterpb.WorkflowExecutionFilter{
			WorkflowId: "wid",
		}},
	}
	_, err = wh.ListClosedWorkflowExecutions(context.Background(), listRequest2)
	s.Error(err)
	s.Equal(errListNotAllowed, err)

	// test list close by workflow type
	listRequest2.Filters = &workflowservice.ListClosedWorkflowExecutionsRequest_TypeFilter{TypeFilter: &filterpb.WorkflowTypeFilter{
		Name: "workflow-type",
	}}
	_, err = wh.ListClosedWorkflowExecutions(context.Background(), listRequest2)
	s.Error(err)
	s.Equal(errListNotAllowed, err)

	// test list close by workflow status
	failedStatus := enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	listRequest2.Filters = &workflowservice.ListClosedWorkflowExecutionsRequest_StatusFilter{StatusFilter: &filterpb.StatusFilter{Status: failedStatus}}
	_, err = wh.ListClosedWorkflowExecutions(context.Background(), listRequest2)
	s.Error(err)
	s.Equal(errListNotAllowed, err)
}

func (s *WorkflowHandlerSuite) TestPollForTask_Failed_ContextTimeoutTooShort() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	bgCtx := context.Background()
	_, err := wh.PollWorkflowTaskQueue(bgCtx, &workflowservice.PollWorkflowTaskQueueRequest{})
	s.Error(err)
	s.Equal(common.ErrContextTimeoutNotSet, err)

	_, err = wh.PollActivityTaskQueue(bgCtx, &workflowservice.PollActivityTaskQueueRequest{})
	s.Error(err)
	s.Equal(common.ErrContextTimeoutNotSet, err)

	shortCtx, cancel := context.WithTimeout(bgCtx, common.MinLongPollTimeout-time.Millisecond)
	defer cancel()

	_, err = wh.PollWorkflowTaskQueue(shortCtx, &workflowservice.PollWorkflowTaskQueueRequest{})
	s.Error(err)
	s.Equal(common.ErrContextTimeoutTooShort, err)

	_, err = wh.PollActivityTaskQueue(shortCtx, &workflowservice.PollActivityTaskQueueRequest{})
	s.Error(err)
	s.Equal(common.ErrContextTimeoutTooShort, err)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_StartRequestNotSet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	_, err := wh.StartWorkflowExecution(context.Background(), nil)
	s.Error(err)
	s.Equal(errRequestNotSet, err)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_NexusSerializationContextLength() {
	const maxLength = 64
	atLimit := strings.Repeat("x", maxLength)
	tooLong := strings.Repeat("x", maxLength+1)

	for _, tc := range []struct {
		name      string
		context   *nexuspb.PropagatedSerializationContext
		wantError string
	}{
		{
			name:    "at limit",
			context: &nexuspb.PropagatedSerializationContext{Endpoint: atLimit, Service: atLimit, Operation: atLimit},
		},
		{
			name:      "endpoint too long",
			context:   &nexuspb.PropagatedSerializationContext{Endpoint: tooLong},
			wantError: "Nexus serialization context endpoint field too long",
		},
		{
			name:      "service too long",
			context:   &nexuspb.PropagatedSerializationContext{Service: tooLong},
			wantError: "Nexus serialization context service field too long",
		},
		{
			name:      "operation too long",
			context:   &nexuspb.PropagatedSerializationContext{Operation: tooLong},
			wantError: "Nexus serialization context operation field too long",
		},
	} {
		s.Run(tc.name, func() {
			config := s.newConfig()
			config.MaxIDLengthLimit = dc.GetIntPropertyFn(maxLength)
			wh := s.getWorkflowHandler(config)
			if tc.wantError == "" {
				s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
				s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespace.NewID(), nil)
				s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).Return(&historyservice.StartWorkflowExecutionResponse{Started: true}, nil)
			}
			response, err := wh.StartWorkflowExecution(context.Background(), &workflowservice.StartWorkflowExecutionRequest{
				Namespace:                           "test-namespace",
				WorkflowId:                          "workflow-id",
				WorkflowType:                        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:                           &taskqueuepb.TaskQueue{Name: "task-queue"},
				RequestId:                           uuid.NewString(),
				PropagatedNexusSerializationContext: tc.context,
			})
			if tc.wantError == "" {
				s.Require().NoError(err)
				s.Require().NotNil(response)
			} else {
				var invalidArgument *serviceerror.InvalidArgument
				s.Require().ErrorAs(err, &invalidArgument)
				s.Require().ErrorContains(err, tc.wantError)
				s.Require().Nil(response)
			}
		})
	}
}

func (s *WorkflowHandlerSuite) TestValidateStartWorkflowArgsForSchedule_Failed_InvalidVersioningOverride() {
	wh := s.getWorkflowHandler(s.newConfig())
	err := wh.validateStartWorkflowArgsForSchedule(s.testNamespace, &workflowpb.NewWorkflowExecutionInfo{
		WorkflowId:               "workflow-id",
		WorkflowType:             &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "task-queue"},
		WorkflowExecutionTimeout: durationpb.New(time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Second),
		VersioningOverride: &workflowpb.VersioningOverride{
			Override: &workflowpb.VersioningOverride_AutoUpgrade{},
		},
	})

	s.ErrorContains(err, "auto-upgrade override must be true")
}

func (s *WorkflowHandlerSuite) TestValidateStartWorkflowArgsForSchedule_InvalidVersioningOverrideAllowedWhenDisabled() {
	config := s.newConfig()
	config.DisabledScheduleValidations = func(namespace string) []string {
		s.Equal(s.testNamespace.String(), namespace)
		return []string{"VERSIONING-OVERRIDE"}
	}
	wh := s.getWorkflowHandler(config)
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(s.testNamespace).Return(nil, nil)
	err := wh.validateStartWorkflowArgsForSchedule(s.testNamespace, &workflowpb.NewWorkflowExecutionInfo{
		WorkflowId:               "workflow-id",
		WorkflowType:             &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "task-queue"},
		WorkflowExecutionTimeout: durationpb.New(time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Second),
		VersioningOverride: &workflowpb.VersioningOverride{
			Override: &workflowpb.VersioningOverride_AutoUpgrade{},
		},
	})

	s.Require().NoError(err)
}

func (s *WorkflowHandlerSuite) TestValidateStartWorkflowArgsForSchedule_Failed_InvalidVersioningOverrideVersion() {
	wh := s.getWorkflowHandler(s.newConfig())
	err := wh.validateStartWorkflowArgsForSchedule(s.testNamespace, &workflowpb.NewWorkflowExecutionInfo{
		WorkflowId:               "workflow-id",
		WorkflowType:             &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "task-queue"},
		WorkflowExecutionTimeout: durationpb.New(time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Second),
		VersioningOverride: &workflowpb.VersioningOverride{
			Override: &workflowpb.VersioningOverride_Pinned{
				Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
					Version:  &deploymentpb.WorkerDeploymentVersion{BuildId: "build-id"},
				},
			},
		},
	})

	s.ErrorContains(err, "WorkerDeploymentName cannot be empty")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_NamespaceNotSet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.EmptyName).Return(namespace.EmptyID, serviceerror.NewNamespaceNotFound("missing-namespace")).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(namespace.EmptyName).Return(nil, nil)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		// Namespace: "forget to specify",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(1 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	var notFound *serviceerror.NamespaceNotFound
	s.ErrorAs(err, &notFound)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_WorkflowIdNotSet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(1 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	s.Equal(workflow.ErrWorkflowIDNotSet, err)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_WorkflowTypeNotSet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(1 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	s.Equal(errWorkflowTypeNotSet, err)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_TaskQueueNotSet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "",
		},
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	s.Equal(serviceerror.NewInvalidArgument("missing task queue name"), err)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidExecutionTimeout() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(time.Duration(-1) * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "An invalid WorkflowExecutionTimeoutSeconds is set on request")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidRunTimeout() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Duration(-1) * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "An invalid WorkflowRunTimeoutSeconds is set on request")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_EnsureNonNilRetryPolicyInitialized() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Duration(-1) * time.Second),
		RetryPolicy:              &commonpb.RetryPolicy{},
		RequestId:                uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	s.Equal(&commonpb.RetryPolicy{
		BackoffCoefficient: 2.0,
		InitialInterval:    durationpb.New(time.Second),
		MaximumInterval:    durationpb.New(100 * time.Second),
	}, startWorkflowExecutionRequest.RetryPolicy)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_EnsureNilRetryPolicyNotInitialized() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(time.Duration(-1) * time.Second),
		RequestId:                uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.Error(err)
	s.Nil(startWorkflowExecutionRequest.RetryPolicy)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidTaskTimeout() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Duration(-1) * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId: uuid.NewString(),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "An invalid WorkflowTaskTimeoutSeconds is set on request")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_CronAndStartDelaySet() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Duration(-1) * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId:          uuid.NewString(),
		CronSchedule:       "dummy-cron-schedule",
		WorkflowStartDelay: durationpb.New(10 * time.Second),
	}
	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	s.ErrorIs(err, workflow.ErrCronAndStartDelaySet)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidStartDelay() {
	config := s.newConfig()
	config.RPS = dc.GetIntPropertyFn(10)
	wh := s.getWorkflowHandler(config)

	startWorkflowExecutionRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		WorkflowExecutionTimeout: durationpb.New(1 * time.Second),
		WorkflowRunTimeout:       durationpb.New(1 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(time.Duration(-1) * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(1 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    1,
		},
		RequestId:          uuid.NewString(),
		WorkflowStartDelay: durationpb.New(-10 * time.Second),
	}

	_, err := wh.StartWorkflowExecution(context.Background(), startWorkflowExecutionRequest)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, workflow.ErrInvalidWorkflowStartDelaySeconds.Error())
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_InvalidWorkflowIdReusePolicy_TerminateIfRunning() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	req := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               testWorkflowID,
		WorkflowType:             &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}

	resp, err := wh.StartWorkflowExecution(context.Background(), req)

	s.Nil(resp)
	s.Equal(err, serviceerror.NewInvalidArgument(
		"Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy"))
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_InvalidWorkflowIdReusePolicy_RejectDuplicate() {
	req := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               testWorkflowID,
		WorkflowType:             &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
	}

	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	resp, err := wh.StartWorkflowExecution(context.Background(), req)
	s.Nil(resp)
	s.Equal(err, serviceerror.NewInvalidArgument(
		"Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING"))
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_DefaultWorkflowIdDuplicationPolicies() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespace.NewID(), nil)
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), mock.MatchedBy(
		func(request *historyservice.StartWorkflowExecutionRequest) bool {
			return request.StartRequest.WorkflowIdReusePolicy == enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE &&
				request.StartRequest.WorkflowIdConflictPolicy == enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL
		},
	)).Return(&historyservice.StartWorkflowExecutionResponse{Started: true}, nil)

	wh := s.getWorkflowHandler(s.newConfig())
	req := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:   testWorkflowID,
		WorkflowType: &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		// both policies are not specified
	}

	resp, err := wh.StartWorkflowExecution(context.Background(), req)
	s.NoError(err)
	s.True(resp.Started)
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		RequestId: uuid.NewString(),
	}

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "dont-care",
					WorkflowId: strings.Repeat("X", 4000),
					RunId:      uuid.NewString(),
				},
			},
		},
	}

	_, err := wh.StartWorkflowExecution(context.Background(), req)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "link exceeds allowed size of 4000")

	req.Links = []*commonpb.Link{}
	for range 11 {
		req.Links = append(req.Links, &commonpb.Link{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "dont-care",
					WorkflowId: "dont-care",
					RunId:      uuid.NewString(),
				},
			},
		})
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "cannot attach more than 10 links per request, got 11")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "workflow event link must not have an empty namespace field")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace: "present",
				},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "workflow event link must not have an empty workflow ID field")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "present",
					WorkflowId: "present",
				},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "workflow event link must not have an empty run ID field")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "present",
					WorkflowId: "present",
					RunId:      uuid.NewString(),
					Reference: &commonpb.Link_WorkflowEvent_EventRef{
						EventRef: &commonpb.Link_WorkflowEvent_EventReference{
							EventId: 3,
						},
					},
				},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "workflow event link ref cannot have an unspecified event type and a non-zero event ID")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_BatchJob_{
				BatchJob: &commonpb.Link_BatchJob{},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "batch job link must not have an empty job ID")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_NexusOperation_{
				NexusOperation: &commonpb.Link_NexusOperation{},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "nexus operation link must not have an empty namespace field")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_NexusOperation_{
				NexusOperation: &commonpb.Link_NexusOperation{
					Namespace: "present",
				},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "nexus operation link must not have an empty operation ID field")

	req.Links = []*commonpb.Link{
		{
			Variant: &commonpb.Link_NexusOperation_{
				NexusOperation: &commonpb.Link_NexusOperation{
					Namespace:   "present",
					OperationId: "present",
				},
			},
		},
	}

	_, err = wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "nexus operation link must not have an empty run ID field")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidCallbackLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		RequestId: uuid.NewString(),
		CompletionCallbacks: []*commonpb.Callback{
			{
				Variant: nexusCallbackVariant(),
				Links: []*commonpb.Link{
					{
						Variant: &commonpb.Link_WorkflowEvent_{
							WorkflowEvent: &commonpb.Link_WorkflowEvent{},
						},
					},
				},
			},
		},
	}

	var invalidArgument *serviceerror.InvalidArgument
	_, err := wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "workflow event link must not have an empty namespace field")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Failed_InvalidAggregatedLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	config.CallbackEndpointConfigs = dc.GetTypedPropertyFnFilteredByNamespace(callbacks.AddressMatchRules{
		Rules: []callbacks.AddressMatchRule{
			{
				Regexp:        regexp.MustCompile(`.*`),
				AllowInsecure: true,
			},
		},
	})
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		RequestId: uuid.NewString(),
		CompletionCallbacks: []*commonpb.Callback{
			{
				Variant: nexusCallbackVariant(),
				Links: []*commonpb.Link{
					{
						Variant: &commonpb.Link_WorkflowEvent_{
							WorkflowEvent: &commonpb.Link_WorkflowEvent{},
						},
					},
					{
						Variant: &commonpb.Link_WorkflowEvent_{
							WorkflowEvent: &commonpb.Link_WorkflowEvent{
								Namespace:  "dont-care",
								WorkflowId: "dont-care",
								RunId:      "run-id-0",
							},
						},
					},
				},
			},
		},
	}

	// add 10 links and one of them is duplicated in the callback
	req.Links = []*commonpb.Link{}
	for i := range 10 {
		req.Links = append(req.Links, &commonpb.Link{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "dont-care",
					WorkflowId: "dont-care",
					RunId:      fmt.Sprintf("run-id-%d", i),
				},
			},
		})
	}

	var invalidArgument *serviceerror.InvalidArgument
	_, err := wh.StartWorkflowExecution(context.Background(), req)
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "cannot attach more than 10 links per request, got 11")
}

func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_Priority() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	request := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:  s.testNamespace.String(),
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		Priority: &commonpb.Priority{PriorityKey: -1},
	}

	_, err := wh.StartWorkflowExecution(context.Background(), request)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "priority key can't be negative")
	// NOTE: only testing a single validation scenario here; the priority validation has its own unit tests
}

func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_InvalidWorkflowIdConflictPolicy() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		WorkflowId:               testWorkflowID,
		WorkflowType:             &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		SignalName:               "SIGNAL",
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}

	resp, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)

	s.Nil(resp)
	s.Equal(err, serviceerror.NewInvalidArgument(
		"Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation."))
}

func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_InvalidWorkflowIdReusePolicy_TerminateIfRunning() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		WorkflowId:               testWorkflowID,
		WorkflowType:             &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		SignalName:               "SIGNAL",
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}

	resp, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)

	s.Nil(resp)
	s.Equal(err, serviceerror.NewInvalidArgument(
		"Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy"))
}

func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_DefaultWorkflowIdDuplicationPolicies() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespace.NewID(), nil)
	s.mockHistoryClient.EXPECT().SignalWithStartWorkflowExecution(gomock.Any(), mock.MatchedBy(
		func(request *historyservice.SignalWithStartWorkflowExecutionRequest) bool {
			return request.SignalWithStartRequest.WorkflowIdReusePolicy == enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE &&
				request.SignalWithStartRequest.WorkflowIdConflictPolicy == enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
		},
	)).Return(&historyservice.SignalWithStartWorkflowExecutionResponse{Started: true}, nil)

	wh := s.getWorkflowHandler(s.newConfig())
	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		WorkflowId:   testWorkflowID,
		WorkflowType: &commonpb.WorkflowType{Name: "WORKFLOW"},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: "TASK_QUEUE", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		SignalName:   "SIGNAL",
		// both policies are not specified
	}

	resp, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)
	s.NoError(err)
	s.True(resp.Started)
}

func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_Failed_InvalidLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:  "test-namespace",
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		SignalName: "dont-care",
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		RequestId: uuid.NewString(),
		Links: []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: &commonpb.Link_WorkflowEvent{
						Namespace:  "dont-care",
						WorkflowId: strings.Repeat("X", 4000),
						RunId:      uuid.NewString(),
					},
				},
			},
		},
	}

	_, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "link exceeds allowed size of 4000")
}

func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_Priority() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	request := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:  s.testNamespace.String(),
		WorkflowId: "workflow-id",
		WorkflowType: &commonpb.WorkflowType{
			Name: "workflow-type",
		},
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "task-queue",
		},
		SignalName: "signal-name",
		Priority:   &commonpb.Priority{PriorityKey: -1},
	}

	_, err := wh.SignalWithStartWorkflowExecution(context.Background(), request)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "priority key can't be negative")
	// NOTE: only testing a single validation scenario here; the priority validation has its own unit tests
}

func (s *WorkflowHandlerSuite) TestSignalWorkflowExecution_Failed_InvalidLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
		},
		SignalName: "dont-care",
		Identity:   "test",
		Links: []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: &commonpb.Link_WorkflowEvent{
						Namespace:  "dont-care",
						WorkflowId: strings.Repeat("X", 4000),
						RunId:      uuid.NewString(),
					},
				},
			},
		},
	}

	_, err := wh.SignalWorkflowExecution(context.Background(), req)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "link exceeds allowed size of 4000")
}

func (s *WorkflowHandlerSuite) TestTerminateWorkflowExecution_Failed_InvalidLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
		},
		Reason: "dont-care",
		Links: []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: &commonpb.Link_WorkflowEvent{
						Namespace:  "dont-care",
						WorkflowId: strings.Repeat("X", 4000),
						RunId:      uuid.NewString(),
					},
				},
			},
		},
	}

	_, err := wh.TerminateWorkflowExecution(context.Background(), req)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "link exceeds allowed size of 4000")
}

func (s *WorkflowHandlerSuite) TestTerminateWorkflowExecution_Succeed_WithDefaultReasonAndIdentity() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())

	s.mockNamespaceCache.EXPECT().GetNamespaceID(testNamespace).Return(namespaceID, nil)
	s.mockHistoryClient.EXPECT().TerminateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.TerminateWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.TerminateWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal("workflow-id", request.TerminateRequest.WorkflowExecution.GetWorkflowId())
			// Verify that default values are set when reason and identity are empty
			s.Equal(defaultUserTerminateReason, request.TerminateRequest.GetReason())
			s.Equal(defaultUserTerminateIdentity, request.TerminateRequest.GetIdentity())
			return &historyservice.TerminateWorkflowExecutionResponse{}, nil
		},
	)

	req := &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
		},
	}

	_, err := wh.TerminateWorkflowExecution(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestTerminateWorkflowExecution_Succeed_WithCustomReasonAndIdentity() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())

	s.mockNamespaceCache.EXPECT().GetNamespaceID(testNamespace).Return(namespaceID, nil)
	reason := "reason"
	identity := "identity"
	s.mockHistoryClient.EXPECT().TerminateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.TerminateWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.TerminateWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal("workflow-id", request.TerminateRequest.WorkflowExecution.GetWorkflowId())
			// Verify that custom values are preserved and not overwritten by defaults
			s.Equal(reason, request.TerminateRequest.GetReason())
			s.Equal(identity, request.TerminateRequest.GetIdentity())
			return &historyservice.TerminateWorkflowExecutionResponse{}, nil
		},
	)

	req := &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
		},
		Reason:   reason,
		Identity: identity,
	}

	_, err := wh.TerminateWorkflowExecution(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestRequestCancelWorkflowExecution_Failed_InvalidLinks() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).AnyTimes().Return(nil, nil)
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.RequestCancelWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
		},
		Reason: "dont-care",
		Links: []*commonpb.Link{
			{
				Variant: &commonpb.Link_WorkflowEvent_{
					WorkflowEvent: &commonpb.Link_WorkflowEvent{
						Namespace:  "dont-care",
						WorkflowId: strings.Repeat("X", 4000),
						RunId:      uuid.NewString(),
					},
				},
			},
		},
	}

	_, err := wh.RequestCancelWorkflowExecution(context.Background(), req)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.ErrorContains(err, "link exceeds allowed size of 4000")
}

func (s *WorkflowHandlerSuite) TestRegisterNamespace_Failure_InvalidArchivalURI() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI"))
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(errors.New("invalid URI"))
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(
		enumspb.ARCHIVAL_STATE_ENABLED,
		testHistoryArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
		testVisibilityArchivalURI,
	)
	_, err := wh.RegisterNamespace(context.Background(), req)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestRegisterNamespace_Success_EnabledWithNoArchivalURI() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", testHistoryArchivalURI))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", testVisibilityArchivalURI))
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_ENABLED, "", enumspb.ARCHIVAL_STATE_ENABLED, "")
	_, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestRegisterNamespace_Success_EnabledWithArchivalURI() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "invalidURI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "invalidURI"))
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(
		enumspb.ARCHIVAL_STATE_ENABLED,
		testHistoryArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
		testVisibilityArchivalURI,
	)
	_, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestRegisterNamespace_Success_ClusterNotConfiguredForArchival() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewDisabledArchvialConfig())
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewDisabledArchvialConfig())
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(
		enumspb.ARCHIVAL_STATE_ENABLED,
		testVisibilityArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
		"invalidURI",
	)
	_, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestRegisterNamespace_Success_NotEnabled() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_UNSPECIFIED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED, "")
	_, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestDeprecateNamespace_Success() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{}, nil)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(&persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			Config: &persistencespb.NamespaceConfig{},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestCurrentClusterName,
				Clusters:          []string{cluster.TestCurrentClusterName},
			},
		},
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
			s.Equal(enumspb.NAMESPACE_STATE_DEPRECATED, request.Namespace.Info.State)
			return nil
		},
	)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_UNSPECIFIED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED, "")

	resp, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
	s.NotNil(resp)
	respDeprecate, errDeprecate := wh.UpdateNamespace(context.Background(), &workflowservice.UpdateNamespaceRequest{
		Namespace: req.Namespace,
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{
			State: enumspb.NAMESPACE_STATE_DEPRECATED,
		},
	})
	s.NoError(errDeprecate)
	s.NotNil(respDeprecate)
}

func (s *WorkflowHandlerSuite) TestDeprecateNamespace_Error() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{}, nil)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(&persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			Config: &persistencespb.NamespaceConfig{},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestCurrentClusterName,
				Clusters:          []string{cluster.TestCurrentClusterName},
			},
		},
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
			s.Equal(enumspb.NAMESPACE_STATE_DEPRECATED, request.Namespace.Info.State)
			return serviceerror.NewInternal("db is down")
		},
	)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_UNSPECIFIED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED, "")

	resp, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
	s.NotNil(resp)
	respDeprecate, errDeprecate := wh.UpdateNamespace(context.Background(), &workflowservice.UpdateNamespaceRequest{
		Namespace: req.Namespace,
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{
			State: enumspb.NAMESPACE_STATE_DEPRECATED,
		},
	})
	s.Error(errDeprecate)
	s.Nil(respDeprecate)
}

func (s *WorkflowHandlerSuite) TestDeleteNamespace_Success() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{}, nil)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(&persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			Config: &persistencespb.NamespaceConfig{},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestCurrentClusterName,
				Clusters:          []string{cluster.TestCurrentClusterName},
			},
		},
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
			s.Equal(enumspb.NAMESPACE_STATE_DELETED, request.Namespace.Info.State)
			return nil
		},
	)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_UNSPECIFIED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED, "")

	resp, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
	s.NotNil(resp)
	respDelete, errDelete := wh.UpdateNamespace(context.Background(), &workflowservice.UpdateNamespaceRequest{
		Namespace: req.Namespace,
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{
			State: enumspb.NAMESPACE_STATE_DELETED,
		},
	})
	s.NoError(errDelete)
	s.NotNil(respDelete)
}

func (s *WorkflowHandlerSuite) TestDeleteNamespace_Error() {
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(false)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI")).Times(2)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNamespaceNotFound("missing-namespace"))
	s.mockMetadataMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Return(&persistence.CreateNamespaceResponse{
		ID: testNamespaceID,
	}, nil)

	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{}, nil)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(&persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			Config: &persistencespb.NamespaceConfig{},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestCurrentClusterName,
				Clusters:          []string{cluster.TestCurrentClusterName},
			},
		},
	}, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateNamespaceRequest) error {
			s.Equal(enumspb.NAMESPACE_STATE_DELETED, request.Namespace.Info.State)
			return serviceerror.NewInternal("db is down")
		},
	)

	wh := s.getWorkflowHandler(s.newConfig())

	req := registerNamespaceRequest(enumspb.ARCHIVAL_STATE_UNSPECIFIED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED, "")

	resp, err := wh.RegisterNamespace(context.Background(), req)
	s.NoError(err)
	s.NotNil(resp)
	respDelete, errDelete := wh.UpdateNamespace(context.Background(), &workflowservice.UpdateNamespaceRequest{
		Namespace: req.Namespace,
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{
			State: enumspb.NAMESPACE_STATE_DELETED,
		},
	})
	s.Error(errDelete)
	s.Nil(respDelete)
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_Success_ArchivalDisabled() {
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := &workflowservice.DescribeNamespaceRequest{
		Namespace: "test-namespace",
	}
	result, err := wh.DescribeNamespace(context.Background(), req)

	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetHistoryArchivalState())
	s.Equal("", result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetVisibilityArchivalState())
	s.Equal("", result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_Success_ArchivalEnabled() {
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testHistoryArchivalURI},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testVisibilityArchivalURI},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	req := &workflowservice.DescribeNamespaceRequest{
		Namespace: "test-namespace",
	}
	result, err := wh.DescribeNamespace(context.Background(), req)

	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetHistoryArchivalState())
	s.Equal(testHistoryArchivalURI, result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetVisibilityArchivalState())
	s.Equal(testVisibilityArchivalURI, result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_WeakConsistency_ByName() {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: testNamespaceID, Name: "test-namespace"},
		&persistencespb.NamespaceConfig{Retention: timestamp.DurationFromDays(1)},
		cluster.TestCurrentClusterName,
	)
	s.mockNamespaceCache.EXPECT().
		GetNamespaceWithOptions(namespace.Name("test-namespace"), namespace.GetNamespaceOptions{DisableReadthrough: true}).
		Return(ns, nil)

	wh := s.getWorkflowHandler(s.newConfig())
	result, err := wh.DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{
		Namespace:       "test-namespace",
		WeakConsistency: true,
	})

	s.NoError(err)
	s.NotNil(result)
	s.Equal("test-namespace", result.NamespaceInfo.Name)
	s.Equal(testNamespaceID, result.NamespaceInfo.Id)
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_WeakConsistency_ByID() {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: testNamespaceID, Name: "test-namespace"},
		&persistencespb.NamespaceConfig{Retention: timestamp.DurationFromDays(1)},
		cluster.TestCurrentClusterName,
	)
	s.mockNamespaceCache.EXPECT().
		GetNamespaceByIDWithOptions(namespace.ID(testNamespaceID), namespace.GetNamespaceOptions{DisableReadthrough: true}).
		Return(ns, nil)

	wh := s.getWorkflowHandler(s.newConfig())
	result, err := wh.DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{
		Id:              testNamespaceID,
		WeakConsistency: true,
	})

	s.NoError(err)
	s.NotNil(result)
	s.Equal(testNamespaceID, result.NamespaceInfo.Id)
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_WeakConsistency_CacheMiss() {
	notFound := serviceerror.NewNamespaceNotFound("missing")
	s.mockNamespaceCache.EXPECT().
		GetNamespaceWithOptions(namespace.Name("missing"), namespace.GetNamespaceOptions{DisableReadthrough: true}).
		Return(nil, notFound)

	wh := s.getWorkflowHandler(s.newConfig())
	result, err := wh.DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{
		Namespace:       "missing",
		WeakConsistency: true,
	})

	s.Error(err)
	s.Nil(result)
	var nsNotFound *serviceerror.NamespaceNotFound
	s.ErrorAs(err, &nsNotFound)
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_WeakConsistency_NameAndIDNotSet() {
	wh := s.getWorkflowHandler(s.newConfig())
	result, err := wh.DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{
		WeakConsistency: true,
	})

	s.Equal(errNamespaceNotSet, err)
	s.Nil(result)
}

func (s *WorkflowHandlerSuite) TestDescribeNamespace_WeakConsistency_BothNameAndIDSet() {
	wh := s.getWorkflowHandler(s.newConfig())
	result, err := wh.DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{
		Namespace:       "test-namespace",
		Id:              testNamespaceID,
		WeakConsistency: true,
	})

	s.Error(err)
	s.Nil(result)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Failure_UpdateExistingArchivalURI() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testHistoryArchivalURI},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testVisibilityArchivalURI},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		"",
		enumspb.ARCHIVAL_STATE_UNSPECIFIED,
		"updated visibility URI",
		enumspb.ARCHIVAL_STATE_UNSPECIFIED,
	)
	_, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Failure_InvalidArchivalURI() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(errors.New("invalid URI"))
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		"testScheme://invalid/updated/history/URI",
		enumspb.ARCHIVAL_STATE_ENABLED,
		"",
		enumspb.ARCHIVAL_STATE_UNSPECIFIED,
	)
	_, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Success_ArchivalEnabledToArchivalDisabledWithoutSettingURI() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testHistoryArchivalURI},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testVisibilityArchivalURI},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Return(nil)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		"",
		enumspb.ARCHIVAL_STATE_DISABLED,
		"",
		enumspb.ARCHIVAL_STATE_DISABLED,
	)
	result, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetHistoryArchivalState())
	s.Equal(testHistoryArchivalURI, result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetVisibilityArchivalState())
	s.Equal(testVisibilityArchivalURI, result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Success_ClusterNotConfiguredForArchival() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: "some random history URI"},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: "some random visibility URI"},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewDisabledArchvialConfig())
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewDisabledArchvialConfig())

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest("", enumspb.ARCHIVAL_STATE_DISABLED, "", enumspb.ARCHIVAL_STATE_UNSPECIFIED)
	result, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetHistoryArchivalState())
	s.Equal("some random history URI", result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetVisibilityArchivalState())
	s.Equal("some random visibility URI", result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Success_ArchivalEnabledToArchivalDisabledWithSettingBucket() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testHistoryArchivalURI},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testVisibilityArchivalURI},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Return(nil)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		testHistoryArchivalURI,
		enumspb.ARCHIVAL_STATE_DISABLED,
		testVisibilityArchivalURI,
		enumspb.ARCHIVAL_STATE_DISABLED,
	)
	result, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetHistoryArchivalState())
	s.Equal(testHistoryArchivalURI, result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, result.Config.GetVisibilityArchivalState())
	s.Equal(testVisibilityArchivalURI, result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Success_ArchivalEnabledToEnabled() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testHistoryArchivalURI},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_ENABLED, URI: testVisibilityArchivalURI},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		testHistoryArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
		testVisibilityArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
	)
	result, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetHistoryArchivalState())
	s.Equal(testHistoryArchivalURI, result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetVisibilityArchivalState())
	s.Equal(testVisibilityArchivalURI, result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestUpdateNamespace_Success_ArchivalNeverEnabledToEnabled() {
	s.mockMetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{
		NotificationVersion: int64(0),
	}, nil)
	getNamespaceResp := persistenceGetNamespaceResponse(
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
		&namespace.ArchivalConfigState{State: enumspb.ARCHIVAL_STATE_DISABLED, URI: ""},
	)
	s.mockMetadataMgr.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Return(getNamespaceResp, nil)
	s.mockMetadataMgr.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).Return(nil)
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "some random URI"))
	s.mockHistoryArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockVisibilityArchiver.EXPECT().ValidateURI(gomock.Any()).Return(nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	updateReq := updateRequest(
		testHistoryArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
		testVisibilityArchivalURI,
		enumspb.ARCHIVAL_STATE_ENABLED,
	)
	result, err := wh.UpdateNamespace(context.Background(), updateReq)
	s.NoError(err)
	s.NotNil(result)
	s.NotNil(result.Config)
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetHistoryArchivalState())
	s.Equal(testHistoryArchivalURI, result.Config.GetHistoryArchivalUri())
	s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, result.Config.GetVisibilityArchivalState())
	s.Equal(testVisibilityArchivalURI, result.Config.GetVisibilityArchivalUri())
}

func (s *WorkflowHandlerSuite) TestHistoryArchived() {
	wh := s.getWorkflowHandler(s.newConfig())

	getHistoryRequest := &workflowservice.GetWorkflowExecutionHistoryRequest{}
	s.False(wh.historyArchived(context.Background(), getHistoryRequest, "test-namespace"))

	getHistoryRequest = &workflowservice.GetWorkflowExecutionHistoryRequest{
		Execution: &commonpb.WorkflowExecution{},
	}
	s.False(wh.historyArchived(context.Background(), getHistoryRequest, "test-namespace"))

	s.mockHistoryClient.EXPECT().GetMutableState(gomock.Any(), gomock.Any()).Return(nil, nil)
	getHistoryRequest = &workflowservice.GetWorkflowExecutionHistoryRequest{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
			RunId:      testRunID,
		},
	}
	s.False(wh.historyArchived(context.Background(), getHistoryRequest, "test-namespace"))

	s.mockHistoryClient.EXPECT().GetMutableState(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("got archival indication error"))
	getHistoryRequest = &workflowservice.GetWorkflowExecutionHistoryRequest{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
			RunId:      testRunID,
		},
	}
	s.True(wh.historyArchived(context.Background(), getHistoryRequest, "test-namespace"))

	s.mockHistoryClient.EXPECT().GetMutableState(gomock.Any(), gomock.Any()).Return(nil, errors.New("got non-archival indication error"))
	getHistoryRequest = &workflowservice.GetWorkflowExecutionHistoryRequest{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
			RunId:      testRunID,
		},
	}
	s.False(wh.historyArchived(context.Background(), getHistoryRequest, "test-namespace"))
}

func (s *WorkflowHandlerSuite) TestGetArchivedHistory_Failure_NamespaceCacheEntryError() {
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(nil, errors.New("error getting namespace"))

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.getArchivedHistory(context.Background(), getHistoryRequest(nil), s.testNamespaceID)
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestGetArchivedHistory_Failure_ArchivalURIEmpty() {
	namespaceEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			HistoryArchivalState:    enumspb.ARCHIVAL_STATE_DISABLED,
			HistoryArchivalUri:      "",
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_DISABLED,
			VisibilityArchivalUri:   "",
		},
		"")
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(namespaceEntry, nil).AnyTimes()

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.getArchivedHistory(context.Background(), getHistoryRequest(nil), s.testNamespaceID)
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestGetArchivedHistory_Failure_InvalidURI() {
	namespaceEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			HistoryArchivalState:    enumspb.ARCHIVAL_STATE_ENABLED,
			HistoryArchivalUri:      "uri without scheme",
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_DISABLED,
			VisibilityArchivalUri:   "",
		},
		"")
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(namespaceEntry, nil).AnyTimes()

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.getArchivedHistory(context.Background(), getHistoryRequest(nil), s.testNamespaceID)
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestGetArchivedHistory_Success_GetFirstPage() {
	namespaceEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			HistoryArchivalState:    enumspb.ARCHIVAL_STATE_ENABLED,
			HistoryArchivalUri:      testHistoryArchivalURI,
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_DISABLED,
			VisibilityArchivalUri:   "",
		},
		"")
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(namespaceEntry, nil).AnyTimes()

	nextPageToken := []byte{'1', '2', '3'}
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	historyBatch1 := &historypb.History{
		Events: []*historypb.HistoryEvent{
			{
				EventId: 1,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
						PropagatedNexusSerializationContext: serializationContext,
					},
				},
			},
			{EventId: 2},
		},
	}
	historyBatch2 := &historypb.History{
		Events: []*historypb.HistoryEvent{
			{EventId: 3},
			{EventId: 4},
			{EventId: 5},
		},
	}
	history := &historypb.History{}
	history.Events = append(history.Events, historyBatch1.Events...)
	history.Events = append(history.Events, historyBatch2.Events...)
	s.mockHistoryArchiver.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).Return(&archiver.GetHistoryResponse{
		NextPageToken:  nextPageToken,
		HistoryBatches: []*historypb.History{historyBatch1, historyBatch2},
	}, nil)
	s.mockArchiverProvider.EXPECT().GetHistoryArchiver(gomock.Any()).Return(s.mockHistoryArchiver, nil)

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.getArchivedHistory(context.Background(), getHistoryRequest(nil), s.testNamespaceID)
	s.NoError(err)
	s.NotNil(resp)
	s.NotNil(resp.History)
	s.Equal(history, resp.History)
	s.Equal(nextPageToken, resp.NextPageToken)
	s.True(resp.GetArchived())
	s.ProtoEqual(serializationContext, resp.GetPropagatedNexusSerializationContext())
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Failure_InvalidRequest() {
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewDisabledArchvialConfig())

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), &workflowservice.ListArchivedWorkflowExecutionsRequest{})
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Failure_ClusterNotConfiguredForArchival() {
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewDisabledArchvialConfig())

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), listArchivedWorkflowExecutionsTestRequest())
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Failure_NamespaceCacheEntryError() {
	s.mockNamespaceCache.EXPECT().GetNamespace(gomock.Any()).Return(nil, errors.New("error getting namespace"))
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI")).Times(2)

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), listArchivedWorkflowExecutionsTestRequest())
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Failure_NamespaceNotConfiguredForArchival() {
	s.mockNamespaceCache.EXPECT().GetNamespace(gomock.Any()).Return(namespace.NewLocalNamespaceForTest(
		nil,
		&persistencespb.NamespaceConfig{
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_DISABLED,
		},
		"",
	), nil)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI")).Times(2)

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), listArchivedWorkflowExecutionsTestRequest())
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Failure_InvalidURI() {
	s.mockNamespaceCache.EXPECT().GetNamespace(gomock.Any()).Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_DISABLED,
			VisibilityArchivalUri:   "uri without scheme",
		},
		"",
	), nil)
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI")).Times(2)

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), listArchivedWorkflowExecutionsTestRequest())
	s.Nil(resp)
	s.Error(err)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_Success() {
	s.mockNamespaceCache.EXPECT().GetNamespace(gomock.Any()).Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_ENABLED,
			VisibilityArchivalUri:   testVisibilityArchivalURI,
		},
		"",
	), nil).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI")).Times(2)
	s.mockVisibilityArchiver.EXPECT().Query(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&archiver.QueryVisibilityResponse{}, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes("", false)

	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), listArchivedWorkflowExecutionsTestRequest())
	s.NotNil(resp)
	s.NoError(err)
}

// expectArchivalPageSizeQuery sets up the mocks shared by the archived-visibility
// page-size tests (namespace enabled for archival + archiver provider) and stubs the
// visibility archiver's Query to assert the caller-supplied PageSize propagated correctly.
// It returns a function to build the handler from a config so each test can override config.
func (s *WorkflowHandlerSuite) expectArchivalPageSizeQuery(expectedPageSize int) {
	s.mockNamespaceCache.EXPECT().GetNamespace(gomock.Any()).Return(namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "test-namespace"},
		&persistencespb.NamespaceConfig{
			VisibilityArchivalState: enumspb.ARCHIVAL_STATE_ENABLED,
			VisibilityArchivalUri:   testVisibilityArchivalURI,
		},
		"",
	), nil).AnyTimes()
	s.mockArchivalMetadata.EXPECT().GetVisibilityConfig().Return(archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(true), "disabled", "random URI")).Times(2)
	s.mockVisibilityArchiver.EXPECT().Query(gomock.Any(), gomock.Any(), gomock.Cond(func(req *archiver.QueryVisibilityRequest) bool {
		return req.PageSize == expectedPageSize
	}), gomock.Any()).Return(&archiver.QueryVisibilityResponse{}, nil)
	s.mockArchiverProvider.EXPECT().GetVisibilityArchiver(gomock.Any()).Return(s.mockVisibilityArchiver, nil)
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes("", false)
}

func (s *WorkflowHandlerSuite) archivedListRequestWithPageSize(pageSize int32) *workflowservice.ListArchivedWorkflowExecutionsRequest {
	return &workflowservice.ListArchivedWorkflowExecutionsRequest{
		Namespace: "some random namespace name",
		PageSize:  pageSize,
		Query:     "some random query string",
	}
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_DefaultPageSizeWhenOmitted() {
	s.expectArchivalPageSizeQuery(1000)
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(0))
	s.Require().NoError(err)
	s.Require().NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_UsesExplicitPageSize() {
	s.expectArchivalPageSizeQuery(500)
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(500))
	s.Require().NoError(err)
	s.Require().NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_RejectsPageSizeOverMax() {
	// The page-size validation runs before the cluster-archival check, so the
	// handler returns InvalidArgument without ever consulting archival metadata.
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(100000))
	s.Require().Nil(resp)
	s.Require().Error(err)
	var invalidArgErr *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArgErr)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_PageSizeAtMaxAllowed() {
	s.expectArchivalPageSizeQuery(10000)
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(10000))
	s.Require().NoError(err)
	s.Require().NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_DefaultPageSizeDynamicConfigOverridable() {
	config := s.newConfig()
	config.VisibilityArchivalQueryDefaultPageSize = dc.GetIntPropertyFn(250)
	s.expectArchivalPageSizeQuery(250)
	wh := s.getWorkflowHandler(config)

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(0))
	s.Require().NoError(err)
	s.Require().NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestListArchivedVisibility_NegativePageSizeUsesDefault() {
	s.expectArchivalPageSizeQuery(1000)
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.ListArchivedWorkflowExecutions(context.Background(), s.archivedListRequestWithPageSize(-1))
	s.Require().NoError(err)
	s.Require().NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestGetSearchAttributes() {
	wh := s.getWorkflowHandler(s.newConfig())

	ctx := context.Background()
	s.mockResource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).Return(searchattribute.TestNameTypeMap(), nil)
	resp, err := wh.GetSearchAttributes(ctx, &workflowservice.GetSearchAttributesRequest{})
	s.NoError(err)
	s.NotNil(resp)
}

func (s *WorkflowHandlerSuite) TestDescribeWorkflowExecution_RunningStatus() {
	wh := s.getWorkflowHandler(s.newConfig())
	now := timestamppb.New(time.Now())

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(
		s.testNamespaceID,
		nil,
	).AnyTimes()
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&historyservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: testWorkflowID,
					RunId:      testRunID,
				},
				StartTime:        now,
				CloseTime:        now,
				Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				ExecutionTime:    now,
				Memo:             nil,
				SearchAttributes: nil,
			},
		},
		nil,
	)

	request := &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: s.testNamespace.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
		},
	}
	_, err := wh.DescribeWorkflowExecution(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestDescribeWorkflowExecution_CompletedStatus() {
	wh := s.getWorkflowHandler(s.newConfig())
	now := timestamppb.New(time.Now())

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(
		s.testNamespaceID,
		nil,
	).AnyTimes()
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&historyservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: testWorkflowID,
					RunId:      testRunID,
				},
				StartTime:        now,
				CloseTime:        now,
				Status:           enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				ExecutionTime:    now,
				Memo:             nil,
				SearchAttributes: nil,
			},
		},
		nil,
	)

	request := &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: s.testNamespace.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
		},
	}
	_, err := wh.DescribeWorkflowExecution(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestListWorkflowExecutions() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().GetReadStoreName(s.testNamespace).Return(esconfig.PersistenceName).AnyTimes()

	query := "WorkflowId = 'wid'"
	listRequest := &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: s.testNamespace.String(),
		PageSize:  int32(config.VisibilityMaxPageSize(s.testNamespace.String())),
		Query:     query,
	}
	ctx := context.Background()

	// page size <= 0 => max page size = 1000
	s.mockVisibilityMgr.EXPECT().ListWorkflowExecutions(
		gomock.Any(),
		&manager.ListWorkflowExecutionsRequestV2{
			NamespaceID:   s.testNamespaceID,
			Namespace:     s.testNamespace,
			PageSize:      config.VisibilityMaxPageSize(s.testNamespace.String()),
			NextPageToken: nil,
			Query:         query,
		},
	).Return(&manager.ListWorkflowExecutionsResponse{}, nil)
	_, err := wh.ListWorkflowExecutions(ctx, listRequest)
	s.NoError(err)
	s.Equal(query, listRequest.GetQuery())

	// page size > 1000 => max page size = 1000
	s.mockVisibilityMgr.EXPECT().ListWorkflowExecutions(
		gomock.Any(),
		&manager.ListWorkflowExecutionsRequestV2{
			NamespaceID:   s.testNamespaceID,
			Namespace:     s.testNamespace,
			PageSize:      config.VisibilityMaxPageSize(s.testNamespace.String()),
			NextPageToken: nil,
			Query:         query,
		},
	).Return(&manager.ListWorkflowExecutionsResponse{}, nil)
	listRequest.PageSize = int32(config.VisibilityMaxPageSize(s.testNamespace.String())) + 1
	_, err = wh.ListWorkflowExecutions(ctx, listRequest)
	s.NoError(err)
	s.Equal(query, listRequest.GetQuery())

	// page size between 0 and 1000
	s.mockVisibilityMgr.EXPECT().ListWorkflowExecutions(
		gomock.Any(),
		&manager.ListWorkflowExecutionsRequestV2{
			NamespaceID:   s.testNamespaceID,
			Namespace:     s.testNamespace,
			PageSize:      10,
			NextPageToken: nil,
			Query:         query,
		},
	).Return(&manager.ListWorkflowExecutionsResponse{}, nil)
	listRequest.PageSize = 10
	_, err = wh.ListWorkflowExecutions(ctx, listRequest)
	s.NoError(err)
	s.Equal(query, listRequest.GetQuery())
}

func (s *WorkflowHandlerSuite) TestCountWorkflowExecutions() {
	wh := s.getWorkflowHandler(s.newConfig())

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(s.testNamespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 5}, nil)

	countRequest := &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: s.testNamespace.String(),
	}
	ctx := context.Background()

	query := "WorkflowId = 'wid'"
	countRequest.Query = query
	resp, err := wh.CountWorkflowExecutions(ctx, countRequest)
	s.NoError(err)
	s.Equal(int64(5), resp.Count)
}

func (s *WorkflowHandlerSuite) TestVerifyHistoryIsComplete() {
	logger := log.NewTestLogger()
	events := make([]*historyspb.StrippedHistoryEvent, 50)
	for i := range events {
		events[i] = &historyspb.StrippedHistoryEvent{EventId: int64(i + 1)}
	}
	var eventsWithHoles []*historyspb.StrippedHistoryEvent
	eventsWithHoles = append(eventsWithHoles, events[9:12]...)
	eventsWithHoles = append(eventsWithHoles, events[20:31]...)

	testCases := []struct {
		events       []*historyspb.StrippedHistoryEvent
		firstEventID int64
		lastEventID  int64
		isFirstPage  bool
		isLastPage   bool
		pageSize     int
		isResultErr  bool
	}{
		{events[:1], 1, 1, true, true, 1000, false},
		{events[:5], 1, 5, true, true, 1000, false},
		{events[9:31], 10, 31, true, true, 1000, false},
		{events[9:29], 10, 50, true, false, 20, false},
		{events[9:30], 10, 50, true, false, 20, false},

		{events[9:29], 1, 50, false, false, 20, false},
		{events[9:29], 1, 29, false, true, 20, false},

		{eventsWithHoles, 1, 50, false, false, 22, true},
		{eventsWithHoles, 10, 50, true, false, 22, true},
		{eventsWithHoles, 1, 31, false, true, 22, true},
		{eventsWithHoles, 10, 31, true, true, 1000, true},

		{events[9:31], 9, 31, true, true, 1000, true},
		{events[9:31], 9, 50, true, false, 22, true},
		{events[9:31], 11, 31, true, true, 1000, true},
		{events[9:31], 11, 50, true, false, 22, true},

		{events[9:31], 10, 30, true, true, 1000, true},
		{events[9:31], 1, 30, false, true, 22, true},
		{events[9:31], 10, 32, true, true, 1000, true},
		{events[9:31], 1, 32, false, true, 22, true},
	}

	for i, tc := range testCases {
		err := api.VerifyHistoryIsComplete(
			logger,
			tc.events[0],
			tc.events[len(tc.events)-1],
			len(tc.events),
			tc.firstEventID,
			tc.lastEventID,
			tc.isFirstPage,
			tc.isLastPage,
			tc.pageSize,
		)
		if tc.isResultErr {
			s.Error(err, "testcase %v failed", i)
		} else {
			s.NoError(err, "testcase %v failed", i)
		}
	}
}

func (s *WorkflowHandlerSuite) TestGetSystemInfo() {
	wh := s.getWorkflowHandler(s.newConfig())

	resp, err := wh.GetSystemInfo(context.Background(), &workflowservice.GetSystemInfoRequest{})
	s.NoError(err)
	s.Equal(headers.ServerVersion, resp.ServerVersion)
	s.True(resp.Capabilities.SignalAndQueryHeader)
	s.True(resp.Capabilities.InternalErrorDifferentiation)
	s.True(resp.Capabilities.ActivityFailureIncludeHeartbeat)
	s.True(resp.Capabilities.SupportsSchedules)
	s.True(resp.Capabilities.EncodedFailureAttributes)
	s.True(resp.Capabilities.UpsertMemo)
	s.True(resp.Capabilities.Nexus)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_Terminate() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	inputString := "unit test"
	visibilityQuery := "WorkflowType='unit-test'"
	jobId := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
	params := &batchspb.BatchOperationInput{
		NamespaceId: namespaceID.String(),
		BatchType:   enumspb.BATCH_OPERATION_TYPE_TERMINATE,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace:       testNamespace.String(),
			VisibilityQuery: visibilityQuery,
			JobId:           jobId,
			Reason:          inputString,
			Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
				TerminationOperation: &batchpb.BatchOperationTermination{
					Identity: inputString,
				},
			},
		},
	}
	inputPayload, err := payloads.Encode(params)
	s.NoError(err)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(inputString, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeTerminateWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(inputString), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			s.ProtoEqual(
				sadefs.MustEncodeValue(inputString, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)
			s.ProtoEqual(inputPayload, request.StartRequest.Input)
			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobId,
		Reason:    inputString,
		Operation: &workflowservice.StartBatchOperationRequest_TerminationOperation{
			TerminationOperation: &batchpb.BatchOperationTermination{
				Identity: inputString,
			},
		},
		VisibilityQuery: visibilityQuery,
	}

	_, err = wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_Cancellation() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	inputString := "unit test"
	visibilityQuery := "WorkflowType='unit-test'"
	jobId := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
	params := &batchspb.BatchOperationInput{
		NamespaceId: namespaceID.String(),
		BatchType:   enumspb.BATCH_OPERATION_TYPE_CANCEL,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace:       testNamespace.String(),
			VisibilityQuery: visibilityQuery,
			JobId:           jobId,
			Reason:          inputString,
			Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
				CancellationOperation: &batchpb.BatchOperationCancellation{
					Identity: inputString,
				},
			},
		},
	}
	inputPayload, err := payloads.Encode(params)
	s.NoError(err)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(inputString, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeCancelWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(inputString), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			s.ProtoEqual(
				sadefs.MustEncodeValue(inputString, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)
			s.ProtoEqual(inputPayload, request.StartRequest.Input)
			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobId,
		Reason:    inputString,
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batchpb.BatchOperationCancellation{
				Identity: inputString,
			},
		},
		VisibilityQuery: visibilityQuery,
	}

	_, err = wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_Signal() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	inputString := "unit test"
	visibilityQuery := "WorkflowType='unit-test'"
	signalName := "signal name"
	jobId := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	signalPayloads := payloads.EncodeString(signalName)
	//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
	params := &batchspb.BatchOperationInput{
		NamespaceId: namespaceID.String(),
		BatchType:   enumspb.BATCH_OPERATION_TYPE_SIGNAL,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace:       testNamespace.String(),
			VisibilityQuery: visibilityQuery,
			JobId:           jobId,
			Reason:          inputString,
			Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
				SignalOperation: &batchpb.BatchOperationSignal{
					Signal:   signalName,
					Input:    signalPayloads,
					Identity: inputString,
				},
			},
		},
	}
	inputPayload, err := payloads.Encode(params)
	s.NoError(err)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(inputString, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeSignalWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(inputString), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			s.ProtoEqual(
				sadefs.MustEncodeValue(inputString, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)
			s.ProtoEqual(inputPayload, request.StartRequest.Input)
			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobId,
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{
				Signal:   signalName,
				Input:    signalPayloads,
				Identity: inputString,
			},
		},
		Reason:          inputString,
		VisibilityQuery: visibilityQuery,
	}

	_, err = wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func TestBuildUnpauseActivityVisibilityQuery(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name         string
		query        string
		activityType string
		want         string
		wantErr      bool
	}{
		{
			name:         "explicit targets",
			activityType: "ActivityFunc",
		},
		{
			name:         "scoped query",
			query:        "WorkflowType='ScopedWorkflow'",
			activityType: "ActivityFunc",
			want:         "TemporalPauseInfo = 'property:activityType=ActivityFunc' and (WorkflowType = 'ScopedWorkflow')",
		},
		{
			name:         "boolean query preserves precedence and escapes activity type",
			query:        "WorkflowType='ScopedWorkflow' OR WorkflowType='OtherWorkflow'",
			activityType: "Activity'Func",
			want:         "TemporalPauseInfo = 'property:activityType=Activity\\'Func' and (WorkflowType = 'ScopedWorkflow' or WorkflowType = 'OtherWorkflow')",
		},
		{
			name:         "order by is dropped",
			query:        "WorkflowType='ScopedWorkflow' ORDER BY StartTime DESC",
			activityType: "ActivityFunc",
			want:         "TemporalPauseInfo = 'property:activityType=ActivityFunc' and (WorkflowType = 'ScopedWorkflow')",
		},
		{
			name:         "set operation",
			query:        "WorkflowId='test' UNION SELECT * FROM other",
			activityType: "ActivityFunc",
			wantErr:      true,
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := buildUnpauseActivityVisibilityQuery(tt.query, tt.activityType)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_UnpauseActivitiesPreservesTargetScope() {
	testNamespace := namespace.Name("test-namespace")
	targetExecution := &commonpb.Execution{
		Type:       enumspb.EXECUTION_TYPE_WORKFLOW,
		BusinessId: uuid.NewString(),
		RunId:      uuid.NewString(),
	}
	testCases := []struct {
		name       string
		request    *workflowservice.StartBatchOperationRequest
		wantQuery  string
		wantTarget *commonpb.Execution
	}{
		{
			name: "visibility query",
			request: &workflowservice.StartBatchOperationRequest{
				Namespace:       testNamespace.String(),
				VisibilityQuery: "WorkflowType='ScopedWorkflow'",
				JobId:           uuid.NewString(),
				Reason:          "test",
				Operation: &workflowservice.StartBatchOperationRequest_UnpauseActivitiesOperation{
					UnpauseActivitiesOperation: &batchpb.BatchOperationUnpauseActivities{
						Activity: &batchpb.BatchOperationUnpauseActivities_Type{Type: "ActivityFunc"},
					},
				},
			},
			wantQuery: "TemporalPauseInfo = 'property:activityType=ActivityFunc' and (WorkflowType = 'ScopedWorkflow')",
		},
		{
			name: "explicit target",
			request: &workflowservice.StartBatchOperationRequest{
				Namespace:        testNamespace.String(),
				TargetExecutions: []*commonpb.Execution{targetExecution},
				JobId:            uuid.NewString(),
				Reason:           "test",
				Operation: &workflowservice.StartBatchOperationRequest_UnpauseActivitiesOperation{
					UnpauseActivitiesOperation: &batchpb.BatchOperationUnpauseActivities{
						Activity: &batchpb.BatchOperationUnpauseActivities_Type{Type: "ActivityFunc"},
					},
				},
			},
			wantTarget: targetExecution,
		},
	}

	for _, tt := range testCases {
		s.Run(tt.name, func() {
			namespaceID := namespace.ID(uuid.NewString())
			wh := s.getWorkflowHandler(s.newConfig())
			originalRequest := proto.Clone(tt.request).(*workflowservice.StartBatchOperationRequest)
			var input batchspb.BatchOperationInput

			s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
			s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
			s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(
					_ context.Context,
					request *historyservice.StartWorkflowExecutionRequest,
					_ ...grpc.CallOption,
				) (*historyservice.StartWorkflowExecutionResponse, error) {
					s.Require().NoError(payloads.Decode(request.StartRequest.Input, &input))
					return &historyservice.StartWorkflowExecutionResponse{}, nil
				},
			)

			_, err := wh.StartBatchOperation(context.Background(), tt.request)
			s.Require().NoError(err)
			s.ProtoEqual(originalRequest, tt.request)
			s.Equal(tt.wantQuery, input.Request.GetVisibilityQuery())
			if tt.wantTarget == nil {
				s.Empty(input.Request.GetTargetExecutions())
			} else {
				s.Require().Len(input.Request.GetTargetExecutions(), 1)
				s.ProtoEqual(tt.wantTarget, input.Request.GetTargetExecutions()[0])
			}
		})
	}
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_NexusOperations() {
	terminateOp := &workflowservice.StartBatchOperationRequest{
		Operation: &workflowservice.StartBatchOperationRequest_TerminateNexusOperationsOperation{
			TerminateNexusOperationsOperation: &batchpb.BatchOperationTerminateNexusOperations{Identity: "terminate-identity"},
		},
	}
	cancelOp := &workflowservice.StartBatchOperationRequest{
		Operation: &workflowservice.StartBatchOperationRequest_CancelNexusOperationsOperation{
			CancelNexusOperationsOperation: &batchpb.BatchOperationCancelNexusOperations{Identity: "cancel-identity"},
		},
	}
	deleteOp := &workflowservice.StartBatchOperationRequest{
		Operation: &workflowservice.StartBatchOperationRequest_DeleteNexusOperationsOperation{
			DeleteNexusOperationsOperation: &batchpb.BatchOperationDeleteNexusOperations{},
		},
	}
	testCases := []struct {
		name              string
		batchFlagDisabled bool
		chasmDisabled     bool
		sanoDisabled      bool
		operation         *workflowservice.StartBatchOperationRequest // only Operation is set
		wantRejected      bool
		wantBatchType     enumspb.BatchOperationType
		wantIdentity      string
	}{
		{name: "batch flag disabled", batchFlagDisabled: true, operation: terminateOp, wantRejected: true},
		{name: "chasm disabled", chasmDisabled: true, operation: terminateOp, wantRejected: true},
		{name: "standalone nexus operations disabled", sanoDisabled: true, operation: terminateOp, wantRejected: true},
		{name: "cancel with batch flag disabled", batchFlagDisabled: true, operation: cancelOp, wantRejected: true},
		{name: "delete with batch flag disabled", batchFlagDisabled: true, operation: deleteOp, wantRejected: true},
		{
			name:          "terminate",
			operation:     terminateOp,
			wantBatchType: enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION,
			wantIdentity:  "terminate-identity",
		},
		{
			name:          "cancel",
			operation:     cancelOp,
			wantBatchType: enumspb.BATCH_OPERATION_TYPE_CANCEL_NEXUS_OPERATION,
			wantIdentity:  "cancel-identity",
		},
		{
			name:          "delete",
			operation:     deleteOp,
			wantBatchType: enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION,
		},
	}

	for _, tt := range testCases {
		s.Run(tt.name, func() {
			config := s.newConfig()
			config.EnableBatchOperationsForStandaloneNexusOperations = dc.GetBoolPropertyFnFilteredByNamespace(!tt.batchFlagDisabled)
			config.EnableChasm = dc.GetBoolPropertyFnFilteredByNamespace(!tt.chasmDisabled)
			config.StandaloneNexusOperationsEnabled = dc.GetBoolPropertyFnFilteredByNamespace(!tt.sanoDisabled)
			wh := s.getWorkflowHandler(config)
			namespaceID := namespace.ID(uuid.NewString())
			request := &workflowservice.StartBatchOperationRequest{
				Namespace: "test-namespace",
				JobId:     uuid.NewString(),
				Reason:    "test",
				TargetExecutions: []*commonpb.Execution{
					{Type: enumspb.EXECUTION_TYPE_NEXUS_OPERATION, BusinessId: "operation-id", RunId: "run-id"},
				},
				Operation: tt.operation.GetOperation(),
			}

			if tt.wantRejected {
				_, err := wh.StartBatchOperation(context.Background(), request)
				var invalidArgumentErr *serviceerror.InvalidArgument
				s.ErrorAs(err, &invalidArgumentErr)
				s.ErrorContains(err, "not supported for this namespace")
				return
			}

			s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
			s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
			s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(
					_ context.Context,
					startRequest *historyservice.StartWorkflowExecutionRequest,
					_ ...grpc.CallOption,
				) (*historyservice.StartWorkflowExecutionResponse, error) {
					var input batchspb.BatchOperationInput
					s.Require().NoError(payloads.Decode(startRequest.StartRequest.Input, &input))
					s.Equal(tt.wantBatchType, input.BatchType)
					s.Equal(tt.wantIdentity, startRequest.StartRequest.Identity)
					return &historyservice.StartWorkflowExecutionResponse{}, nil
				},
			)

			_, err := wh.StartBatchOperation(context.Background(), request)
			s.NoError(err)
		})
	}
}

// The TestStartBatchOperation_WorkflowExecutions_Signal* tests verify the memo of
// a batch started with an explicit list: it always records the count, and
// records the list itself only while frontend.omitBatchOperationExecutionsInMemo
// is off and the whole list fits in the memo size limit.
func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Signal() {
	s.testStartBatchOperationWorkflowExecutionsSignal(false, 2*1024*1024, true)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Signal_ListTooLargeForMemo() {
	// Small enough that the list doesn't fit, but the rest of the memo does.
	s.testStartBatchOperationWorkflowExecutionsSignal(false, 300, false)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Signal_OmitInMemo() {
	s.testStartBatchOperationWorkflowExecutionsSignal(true, 2*1024*1024, false)
}

func (s *WorkflowHandlerSuite) testStartBatchOperationWorkflowExecutionsSignal(omitInMemo bool, memoSizeLimit int, wantListMemo bool) {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	executions := []*commonpb.WorkflowExecution{
		{
			WorkflowId: uuid.NewString(),
			RunId:      uuid.NewString(),
		},
	}
	reason := "reason"
	identity := "identity"
	signalName := "signal name"
	jobId := uuid.NewString()
	config := s.newConfig()
	config.OmitBatchOperationExecutionsInMemo = dc.GetBoolPropertyFn(omitInMemo)
	config.MemoSizeLimitError = dc.GetIntPropertyFnFilteredByNamespace(memoSizeLimit)
	wh := s.getWorkflowHandler(config)
	signalPayloads := payloads.EncodeString(signalName)
	request := &workflowservice.StartBatchOperationRequest{
		Namespace:  testNamespace.String(),
		JobId:      jobId,
		Reason:     reason,
		Executions: executions,
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{
				Signal:   signalName,
				Input:    signalPayloads,
				Identity: identity,
			},
		},
	}
	//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
	params := &batchspb.BatchOperationInput{
		NamespaceId: namespaceID.String(),
		BatchType:   enumspb.BATCH_OPERATION_TYPE_SIGNAL,
		Request:     request,
	}
	inputPayload, err := payloads.Encode(params)
	s.NoError(err)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(identity, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeSignalWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(reason), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			// Started via Executions (no VisibilityQuery), so the query memo must be
			// absent. The memo always records the execution count; the list itself
			// stays in the workflow input, and is copied to the memo only if allowed.
			s.NotContains(request.StartRequest.Memo.Fields, batcher.BatchOperationVisibilityQueryMemo)
			if wantListMemo {
				var gotExecutions []*commonpb.Execution
				s.NoError(payload.Decode(request.StartRequest.Memo.Fields[batcher.BatchOperationExecutionsMemo], &gotExecutions))
				s.Len(gotExecutions, len(executions))
				s.Equal(executions[0].GetWorkflowId(), gotExecutions[0].GetBusinessId())
				s.Equal(executions[0].GetRunId(), gotExecutions[0].GetRunId())
			} else {
				s.NotContains(request.StartRequest.Memo.Fields, batcher.BatchOperationExecutionsMemo)
			}
			s.LessOrEqual(request.StartRequest.Memo.Size(), memoSizeLimit)
			var gotCount int
			s.NoError(payload.Decode(request.StartRequest.Memo.Fields[batcher.BatchOperationExecutionCountMemo], &gotCount))
			s.Equal(len(executions), gotCount)
			s.ProtoEqual(
				sadefs.MustEncodeValue(identity, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)
			s.ProtoEqual(inputPayload, request.StartRequest.Input)
			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)

	_, err = wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

// TestStartBatchOperation_ExecutionCountLimit verifies that an explicit execution
// list longer than frontend.MaxExecutionCountBatchOperationPerNamespace is rejected
// before any batch workflow is started, counting both Executions and TargetExecutions.
func (s *WorkflowHandlerSuite) TestStartBatchOperation_ExecutionCountLimit() {
	const limit = 2
	config := s.newConfig()
	config.MaxExecutionCountBatchOperation = dc.GetIntPropertyFnFilteredByNamespace(limit)
	wh := s.getWorkflowHandler(config)

	terminate := &workflowservice.StartBatchOperationRequest_TerminationOperation{
		TerminationOperation: &batchpb.BatchOperationTermination{Identity: "identity"},
	}
	workflowExecutions := make([]*commonpb.WorkflowExecution, limit+1)
	targetExecutions := make([]*commonpb.Execution, limit+1)
	for i := range limit + 1 {
		workflowExecutions[i] = &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()}
		targetExecutions[i] = &commonpb.Execution{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: uuid.NewString()}
	}

	testCases := []struct {
		name    string
		request *workflowservice.StartBatchOperationRequest
	}{
		{
			name: "Executions",
			request: &workflowservice.StartBatchOperationRequest{
				//nolint:staticcheck // SA1019: the deprecated field must count toward the limit too
				Executions: workflowExecutions,
			},
		},
		{
			name: "TargetExecutions",
			request: &workflowservice.StartBatchOperationRequest{
				TargetExecutions: targetExecutions,
			},
		},
	}
	for _, tt := range testCases {
		s.Run(tt.name, func() {
			tt.request.Namespace = "test-namespace"
			tt.request.JobId = uuid.NewString()
			tt.request.Reason = "reason"
			tt.request.Operation = terminate

			// No CountWorkflowExecutions or StartWorkflowExecution expectations:
			// the limit must be enforced before either is called.
			_, err := wh.StartBatchOperation(context.Background(), tt.request)
			var invalidArgument *serviceerror.InvalidArgument
			s.ErrorAs(err, &invalidArgument)
			s.Contains(err.Error(), "use a visibility query")
		})
	}
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Reset() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	executions := []*commonpb.WorkflowExecution{
		{
			WorkflowId: uuid.NewString(),
			RunId:      uuid.NewString(),
		},
	}
	reason := "reason"
	identity := "identity"
	jobId := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
	params := &batchspb.BatchOperationInput{
		NamespaceId: namespaceID.String(),
		BatchType:   enumspb.BATCH_OPERATION_TYPE_RESET,
		Request: &workflowservice.StartBatchOperationRequest{
			Namespace:  testNamespace.String(),
			JobId:      jobId,
			Reason:     reason,
			Executions: executions,
			Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
				ResetOperation: &batchpb.BatchOperationReset{
					Identity:         identity,
					ResetType:        enumspb.RESET_TYPE_LAST_WORKFLOW_TASK,
					ResetReapplyType: enumspb.RESET_REAPPLY_TYPE_NONE,
				},
			},
		},
	}
	inputPayload, err := payloads.Encode(params)
	s.NoError(err)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(identity, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeResetWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(reason), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			s.ProtoEqual(
				sadefs.MustEncodeValue(identity, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)
			s.ProtoEqual(inputPayload, request.StartRequest.Input)
			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)
	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobId,
		Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
			ResetOperation: &batchpb.BatchOperationReset{
				ResetType:        enumspb.RESET_TYPE_LAST_WORKFLOW_TASK,
				ResetReapplyType: enumspb.RESET_REAPPLY_TYPE_NONE,
				Identity:         identity,
			},
		},
		Reason:     reason,
		Executions: executions,
	}

	_, err = wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Reset_WithPostResetOperations() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	executions := []*commonpb.WorkflowExecution{
		{
			WorkflowId: uuid.NewString(),
			RunId:      uuid.NewString(),
		},
	}
	reason := "reason"
	identity := "identity"
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	// Create post-reset operations to test the serialization fix
	postResetOps := []*workflowpb.PostResetOperation{
		{
			Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
				UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
					WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{},
					UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
				},
			},
		},
	}

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			s.Equal(namespaceID.String(), request.NamespaceId)
			s.Equal(batcher.BatchWFTypeProtobufName, request.StartRequest.WorkflowType.Name)
			s.Equal(primitives.PerNSWorkerTaskQueue, request.StartRequest.TaskQueue.Name)
			s.Equal(enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, request.StartRequest.WorkflowIdReusePolicy)
			s.Equal(identity, request.StartRequest.Identity)
			s.ProtoEqual(payload.EncodeString(batcher.BatchTypeResetWorkflows), request.StartRequest.Memo.Fields[batcher.BatchOperationTypeMemo])
			s.ProtoEqual(payload.EncodeString(reason), request.StartRequest.Memo.Fields[batcher.BatchReasonMemo])
			s.ProtoEqual(
				sadefs.MustEncodeValue(identity, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				request.StartRequest.SearchAttributes.IndexedFields[sadefs.BatcherUser],
			)

			// Decode the input and verify PostResetOperations are correctly set
			var batchParams batchspb.BatchOperationInput
			err := payloads.Decode(request.StartRequest.Input, &batchParams)
			s.NoError(err)

			// Verify that PostResetOperations slice has the correct length and no nil values
			s.Len(batchParams.Request.Operation.(*workflowservice.StartBatchOperationRequest_ResetOperation).ResetOperation.PostResetOperations, len(postResetOps))

			for i, encoded := range batchParams.Request.Operation.(*workflowservice.StartBatchOperationRequest_ResetOperation).ResetOperation.PostResetOperations {
				s.ProtoEqual(postResetOps[i], encoded)
			}

			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)

	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     uuid.NewString(),
		Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
			ResetOperation: &batchpb.BatchOperationReset{
				Options: &commonpb.ResetOptions{
					Target: &commonpb.ResetOptions_WorkflowTaskId{
						WorkflowTaskId: 10,
					},
				},
				PostResetOperations: postResetOps,
				Identity:            identity,
			},
		},
		Reason:     reason,
		Executions: executions,
	}

	_, err := wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_Reset_EmptyPostResetOperations() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	executions := []*commonpb.WorkflowExecution{
		{
			WorkflowId: uuid.NewString(),
			RunId:      uuid.NewString(),
		},
	}
	reason := "reason"
	identity := "identity"
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.StartWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.StartWorkflowExecutionResponse, error) {
			// Decode the input and verify PostResetOperations slice is properly initialized
			var batchParams batchspb.BatchOperationInput
			err := payloads.Decode(request.StartRequest.Input, &batchParams)
			s.NoError(err)
			s.Len(batchParams.Request.Operation.(*workflowservice.StartBatchOperationRequest_ResetOperation).ResetOperation.PostResetOperations, 0)

			return &historyservice.StartWorkflowExecutionResponse{}, nil
		},
	)
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)

	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     uuid.NewString(),
		Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
			ResetOperation: &batchpb.BatchOperationReset{
				Options: &commonpb.ResetOptions{
					Target: &commonpb.ResetOptions_WorkflowTaskId{
						WorkflowTaskId: 10,
					},
				},
				PostResetOperations: []*workflowpb.PostResetOperation{}, // Empty slice
				Identity:            identity,
			},
		},
		Reason:     reason,
		Executions: executions,
	}

	_, err := wh.StartBatchOperation(context.Background(), request)
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_WorkflowExecutions_TooMany() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	executions := []*commonpb.WorkflowExecution{
		{
			WorkflowId: uuid.NewString(),
			RunId:      uuid.NewString(),
		},
	}
	reason := "reason"
	identity := "identity"
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	// StartBatchOperation API uses CountWorkflowExecutions to know how many existing in-flight batch operations.
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 1}, nil)

	request := &workflowservice.StartBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     uuid.NewString(),
		Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{
			CancellationOperation: &batchpb.BatchOperationCancellation{
				Identity: identity,
			},
		},
		Reason:     reason,
		Executions: executions,
	}

	_, err := wh.StartBatchOperation(context.Background(), request)
	s.EqualError(err, "Max concurrent batch operations is reached")
}

func (s *WorkflowHandlerSuite) TestStartBatchOperation_InvalidRequest() {
	request := &workflowservice.StartBatchOperationRequest{
		Namespace: "",
		JobId:     uuid.NewString(),
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{
				Signal:   "signalName",
				Identity: "identity",
			},
		},
		Reason:          uuid.NewString(),
		VisibilityQuery: uuid.NewString(),
	}

	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	var invalidArgumentErr *serviceerror.InvalidArgument
	_, err := wh.StartBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.Namespace = uuid.NewString()
	request.JobId = ""
	_, err = wh.StartBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.JobId = uuid.NewString()
	request.Operation = nil
	_, err = wh.StartBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.Operation = &workflowservice.StartBatchOperationRequest_SignalOperation{
		SignalOperation: &batchpb.BatchOperationSignal{
			Signal:   "signalName",
			Identity: "identity",
		},
	}
	request.Reason = ""
	_, err = wh.StartBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.Reason = uuid.NewString()
	request.VisibilityQuery = ""
	_, err = wh.StartBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)
}

func (s *WorkflowHandlerSuite) TestStopBatchOperation() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	runID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	for _, tc := range []struct {
		name         string
		workflowType string
		division     string
		taskQueue    string
	}{
		{
			name:         "protobuf batcher workflow",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     batcher.NamespaceDivision,
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			// Batches started before the protobuf workflow type existed are still
			// running during a rolling upgrade and must remain stoppable.
			name:         "legacy batcher workflow",
			workflowType: batcher.BatchWFTypeName,
			division:     batcher.NamespaceDivision,
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			name:         "admin batcher workflow",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     batcher.AdminNamespaceDivision,
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
	} {
		s.Run(tc.name, func() {
			s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: batchJobExecutionInfo(jobID, runID, tc.workflowType, tc.division),
					ExecutionConfig:       batchJobExecutionConfig(tc.taskQueue),
				}, nil)
			s.mockHistoryClient.EXPECT().TerminateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(
					_ context.Context,
					request *historyservice.TerminateWorkflowExecutionRequest,
					_ ...grpc.CallOption,
				) (*historyservice.TerminateWorkflowExecutionResponse, error) {
					s.Equal(namespaceID.String(), request.NamespaceId)
					s.Equal(jobID, request.TerminateRequest.WorkflowExecution.GetWorkflowId())
					// Pinned to the run that was validated as a batch job.
					s.Equal(runID, request.TerminateRequest.WorkflowExecution.GetRunId())
					return &historyservice.TerminateWorkflowExecutionResponse{}, nil
				},
			)

			request := &workflowservice.StopBatchOperationRequest{
				Namespace: testNamespace.String(),
				JobId:     jobID,
				Reason:    "reason",
			}

			_, err := wh.StopBatchOperation(context.Background(), request)
			s.NoError(err)
		})
	}
}

// batchJobExecutionInfo builds the execution info DescribeWorkflowExecution
// returns for a workflow of the given type and namespace division.
// batchJobWorkflowType and batchJobSearchAttributes supply the workflow type and
// namespace division that describeBatchJob requires of a batch job, so the
// DescribeBatchOperation tests describe something the handler accepts as one.
func batchJobWorkflowType() *commonpb.WorkflowType {
	return &commonpb.WorkflowType{Name: batcher.BatchWFTypeName}
}

func batchJobSearchAttributes() *commonpb.SearchAttributes {
	return &commonpb.SearchAttributes{
		IndexedFields: map[string]*commonpb.Payload{
			sadefs.TemporalNamespaceDivision: payload.EncodeString(batcher.NamespaceDivision),
		},
	}
}

// batchJobExecutionConfig supplies the internal task queue describeBatchJob
// requires of a batch job, since only the batcher worker polls it.
func batchJobExecutionConfig(taskQueue string) *workflowpb.WorkflowExecutionConfig {
	return &workflowpb.WorkflowExecutionConfig{
		TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue},
	}
}

func batchJobExecutionInfo(jobID, runID, workflowType, division string) *workflowpb.WorkflowExecutionInfo {
	info := &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: jobID, RunId: runID},
		Type:      &commonpb.WorkflowType{Name: workflowType},
		Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	if division != "" {
		info.SearchAttributes = &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				sadefs.TemporalNamespaceDivision: payload.EncodeString(division),
			},
		}
	}
	return info
}

// TestStopBatchOperation_NotBatchJob verifies that a job ID naming a workflow
// that is not a batcher workflow is rejected without terminating anything. The
// terminate is an in-process call that skips the authorization check a
// TerminateWorkflowExecution API call goes through, so without this the batch
// API would terminate any workflow in the namespace whose ID a caller can name.
func (s *WorkflowHandlerSuite) TestStopBatchOperation_NotBatchJob() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	runID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	for _, tc := range []struct {
		name         string
		workflowType string
		division     string
		taskQueue    string
	}{
		{
			// The attack this guards against: a user workflow whose ID is passed
			// as the job ID.
			name:         "user workflow",
			workflowType: "my-user-workflow",
			division:     "",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			// A batcher workflow type alone is not enough: the type name is
			// unreserved, so a user could start a workflow using it.
			name:         "batcher workflow type without the batcher division",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     "",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			name:         "batcher workflow type in another division",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     "TemporalScheduler",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			name:         "batcher division without a batcher workflow type",
			workflowType: "my-user-workflow",
			division:     batcher.NamespaceDivision,
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			// The workflow type and namespace division are both caller-settable,
			// so a user can start a batch-shaped workflow of their own. Only the
			// internal task queue the batcher worker polls rules that out.
			name:         "batcher workflow shape on a caller's task queue",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     batcher.NamespaceDivision,
			taskQueue:    "my-user-task-queue",
		},
	} {
		s.Run(tc.name, func() {
			// No TerminateWorkflowExecution expectation: the mock controller fails
			// the test if the handler terminates anything.
			s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: batchJobExecutionInfo(jobID, runID, tc.workflowType, tc.division),
					ExecutionConfig:       batchJobExecutionConfig(tc.taskQueue),
				}, nil)

			request := &workflowservice.StopBatchOperationRequest{
				Namespace: testNamespace.String(),
				JobId:     jobID,
				Reason:    "reason",
			}

			_, err := wh.StopBatchOperation(context.Background(), request)
			var invalidArgumentErr *serviceerror.InvalidArgument
			s.ErrorAs(err, &invalidArgumentErr)
		})
	}
}

func (s *WorkflowHandlerSuite) TestStopBatchOperation_InvalidRequest() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	request := &workflowservice.StopBatchOperationRequest{
		Namespace: "",
		JobId:     uuid.NewString(),
		Reason:    "reason",
	}

	var invalidArgumentErr *serviceerror.InvalidArgument
	_, err := wh.StopBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.Namespace = uuid.NewString()
	request.JobId = ""
	_, err = wh.StopBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.JobId = uuid.NewString()
	request.Reason = ""
	_, err = wh.StopBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)
}

func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_CompletedStatus() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	now := timestamppb.New(time.Now())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()
	s.Run("StatsNotInMemo", func() {
		s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				_ context.Context,
				request *historyservice.DescribeWorkflowExecutionRequest,
				_ ...grpc.CallOption,
			) (*historyservice.DescribeWorkflowExecutionResponse, error) {
				return &historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{
							WorkflowId: jobID,
						},
						StartTime:     now,
						CloseTime:     now,
						Status:        enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
						ExecutionTime: now,
						Memo: &commonpb.Memo{
							Fields: map[string]*commonpb.Payload{
								batcher.BatchOperationTypeMemo: payload.EncodeString(batcher.BatchTypeResetWorkflows),
							},
						},
						Type:             batchJobWorkflowType(),
						SearchAttributes: batchJobSearchAttributes(),
					},
					ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
				}, nil
			},
		)
		request := &workflowservice.DescribeBatchOperationRequest{
			Namespace: testNamespace.String(),
			JobId:     jobID,
		}

		_, err := wh.DescribeBatchOperation(context.Background(), request)
		s.Require().Error(err)
		s.Contains(err.Error(), "batch operation stats are not present in the memo")
	})
	s.Run("StatsInMemo", func() {
		s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				_ context.Context,
				request *historyservice.DescribeWorkflowExecutionRequest,
				_ ...grpc.CallOption,
			) (*historyservice.DescribeWorkflowExecutionResponse, error) {

				statsPayload, err := payload.Encode(batcher.BatchOperationStats{
					NumSuccess: 2,
					NumFailure: 1,
				})
				s.Require().NoError(err)
				return &historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{
							WorkflowId: jobID,
						},
						StartTime:     now,
						CloseTime:     now,
						Status:        enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
						ExecutionTime: now,
						Memo: &commonpb.Memo{
							Fields: map[string]*commonpb.Payload{
								batcher.BatchOperationTypeMemo:  payload.EncodeString(batcher.BatchTypeTerminateWorkflows),
								batcher.BatchOperationStatsMemo: statsPayload,
							},
						},
						Type:             batchJobWorkflowType(),
						SearchAttributes: batchJobSearchAttributes(),
					},
					ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
				}, nil
			},
		)
		request := &workflowservice.DescribeBatchOperationRequest{
			Namespace: testNamespace.String(),
			JobId:     jobID,
		}

		resp, err := wh.DescribeBatchOperation(context.Background(), request)
		s.Require().NoError(err)
		s.Equal(jobID, resp.GetJobId())
		s.Equal(now, resp.GetStartTime())
		s.Equal(now, resp.GetCloseTime())
		s.Equal(enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW, resp.GetOperationType())
		s.Equal(enumspb.BATCH_OPERATION_STATE_COMPLETED, resp.GetState())
		s.Equal(int64(3), resp.GetTotalOperationCount())
		s.Equal(int64(2), resp.GetCompleteOperationCount())
		s.Equal(int64(1), resp.GetFailureOperationCount())
	})
}

func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_RunningStatus() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	now := timestamppb.New(time.Now())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.DescribeWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.DescribeWorkflowExecutionResponse, error) {
			hbdPayload, err := payloads.Encode(batcher.HeartBeatDetails{
				TotalEstimate: 5,
				SuccessCount:  3,
				ErrorCount:    1,
			})
			s.Require().NoError(err)
			return &historyservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Execution: &commonpb.WorkflowExecution{
						WorkflowId: jobID,
					},
					StartTime:     now,
					CloseTime:     now,
					Status:        enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					ExecutionTime: now,
					Memo: &commonpb.Memo{
						Fields: map[string]*commonpb.Payload{
							batcher.BatchOperationTypeMemo: payload.EncodeString(batcher.BatchTypeTerminateWorkflows),
						},
					},
					Type:             batchJobWorkflowType(),
					SearchAttributes: batchJobSearchAttributes(),
				},
				ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
				PendingActivities: []*workflowpb.PendingActivityInfo{
					{
						HeartbeatDetails: hbdPayload,
					},
				},
			}, nil
		},
	)
	request := &workflowservice.DescribeBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobID,
	}

	resp, err := wh.DescribeBatchOperation(context.Background(), request)
	s.NoError(err)
	s.Equal(jobID, resp.GetJobId())
	s.Equal(now, resp.GetStartTime())
	s.Equal(now, resp.GetCloseTime())
	s.Equal(enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW, resp.GetOperationType())
	s.Equal(enumspb.BATCH_OPERATION_STATE_RUNNING, resp.GetState())
	s.Assert().Equal(int64(5), resp.TotalOperationCount)
	s.Assert().Equal(int64(3), resp.CompleteOperationCount)
	s.Assert().Equal(int64(1), resp.FailureOperationCount)
}

func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_FailedStatus() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	now := timestamppb.New(time.Now())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()
	s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *historyservice.DescribeWorkflowExecutionRequest,
			_ ...grpc.CallOption,
		) (*historyservice.DescribeWorkflowExecutionResponse, error) {

			return &historyservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Execution: &commonpb.WorkflowExecution{
						WorkflowId: jobID,
					},
					StartTime:     now,
					CloseTime:     now,
					Status:        enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
					ExecutionTime: now,
					Memo: &commonpb.Memo{
						Fields: map[string]*commonpb.Payload{
							batcher.BatchOperationTypeMemo: payload.EncodeString(batcher.BatchTypeTerminateWorkflows),
						},
					},
					Type:             batchJobWorkflowType(),
					SearchAttributes: batchJobSearchAttributes(),
				},
				ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
			}, nil
		},
	)
	request := &workflowservice.DescribeBatchOperationRequest{
		Namespace: testNamespace.String(),
		JobId:     jobID,
	}

	resp, err := wh.DescribeBatchOperation(context.Background(), request)
	s.NoError(err)
	s.Equal(jobID, resp.GetJobId())
	s.Equal(now, resp.GetStartTime())
	s.Equal(now, resp.GetCloseTime())
	s.Equal(enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW, resp.GetOperationType())
	s.Equal(enumspb.BATCH_OPERATION_STATE_FAILED, resp.GetState())
}

func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_QueryAndExecutions() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	now := timestamppb.New(time.Now())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	// Batch operations started by older frontends carry the full list in the memo.
	s.Run("QueryAndExecutionsDecodedFromLegacyMemo", func() {
		executions := []*commonpb.Execution{
			{Type: enumspb.EXECUTION_TYPE_ACTIVITY, BusinessId: "activity-id", RunId: "run-id"},
		}
		executionsPayload, err := payload.Encode(executions)
		s.Require().NoError(err)

		s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				_ context.Context,
				request *historyservice.DescribeWorkflowExecutionRequest,
				_ ...grpc.CallOption,
			) (*historyservice.DescribeWorkflowExecutionResponse, error) {
				return &historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{
							WorkflowId: jobID,
						},
						StartTime:     now,
						CloseTime:     now,
						Status:        enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
						ExecutionTime: now,
						Memo: &commonpb.Memo{
							Fields: map[string]*commonpb.Payload{
								batcher.BatchOperationTypeMemo:            payload.EncodeString(batcher.BatchTypeTerminateActivities),
								batcher.BatchOperationVisibilityQueryMemo: payload.EncodeString("ActivityType='foo'"),
								batcher.BatchOperationExecutionsMemo:      executionsPayload,
							},
						},
						Type:             batchJobWorkflowType(),
						SearchAttributes: batchJobSearchAttributes(),
					},
					ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
				}, nil
			},
		)
		request := &workflowservice.DescribeBatchOperationRequest{
			Namespace: testNamespace.String(),
			JobId:     jobID,
		}

		resp, err := wh.DescribeBatchOperation(context.Background(), request)
		s.NoError(err)
		s.Equal(enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY, resp.GetOperationType())
		s.Equal("ActivityType='foo'", resp.GetQuery())
		s.Equal(executions, resp.GetExecutions())
	})

	// History returns event 1 in one of three places, depending on
	// history.sendRawHistoryBetweenInternalServices and frontend.sendRawWorkflowHistory.
	s.Run("ExecutionsReadFromStartedEventInput", func() {
		executions := []*commonpb.Execution{
			{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: "workflow-1", RunId: "run-1"},
			{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: "workflow-2"},
		}
		countPayload, err := payload.Encode(len(executions))
		s.Require().NoError(err)
		//nolint:staticcheck // SA1019: batch input uses the rollout-compatible legacy enum
		inputPayload, err := payloads.Encode(&batchspb.BatchOperationInput{
			NamespaceId: namespaceID.String(),
			BatchType:   enumspb.BATCH_OPERATION_TYPE_TERMINATE,
			Request: &workflowservice.StartBatchOperationRequest{
				Namespace:        testNamespace.String(),
				JobId:            jobID,
				TargetExecutions: executions,
			},
		})
		s.Require().NoError(err)
		startedEvents := []*historypb.HistoryEvent{{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					Input: inputPayload,
				},
			},
		}}
		startedBlob, err := serialization.NewSerializer().SerializeEvents(startedEvents)
		s.Require().NoError(err)

		testCases := []struct {
			name         string
			historyReply *historyservice.GetWorkflowExecutionHistoryResponse
		}{
			{
				name: "DecodedEvents",
				historyReply: &historyservice.GetWorkflowExecutionHistoryResponse{
					Response: &workflowservice.GetWorkflowExecutionHistoryResponse{
						History: &historypb.History{Events: startedEvents},
					},
				},
			},
			{
				name: "RawHistoryBetweenInternalServices",
				historyReply: &historyservice.GetWorkflowExecutionHistoryResponse{
					Response: &workflowservice.GetWorkflowExecutionHistoryResponse{},
					History:  &historypb.History{Events: startedEvents},
				},
			},
			{
				name: "RawWorkflowHistory",
				historyReply: &historyservice.GetWorkflowExecutionHistoryResponse{
					Response: &workflowservice.GetWorkflowExecutionHistoryResponse{
						History:    &historypb.History{},
						RawHistory: []*commonpb.DataBlob{startedBlob},
					},
				},
			},
		}
		for _, tc := range testCases {
			s.Run(tc.name, func() {
				runID := uuid.NewString()
				s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
					&historyservice.DescribeWorkflowExecutionResponse{
						WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
							Execution: &commonpb.WorkflowExecution{WorkflowId: jobID, RunId: runID},
							StartTime: now,
							Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
							Memo: &commonpb.Memo{
								Fields: map[string]*commonpb.Payload{
									batcher.BatchOperationTypeMemo:           payload.EncodeString(batcher.BatchTypeTerminateWorkflows),
									batcher.BatchOperationExecutionCountMemo: countPayload,
								},
							},
							Type:             batchJobWorkflowType(),
							SearchAttributes: batchJobSearchAttributes(),
						},
						ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
					}, nil,
				)
				// The executions come from event 1 of the batch job's own run.
				s.mockHistoryClient.EXPECT().GetWorkflowExecutionHistory(gomock.Any(), gomock.Any()).DoAndReturn(
					func(
						_ context.Context,
						request *historyservice.GetWorkflowExecutionHistoryRequest,
						_ ...grpc.CallOption,
					) (*historyservice.GetWorkflowExecutionHistoryResponse, error) {
						s.Equal(namespaceID.String(), request.GetNamespaceId())
						s.Equal(jobID, request.GetRequest().GetExecution().GetWorkflowId())
						s.Equal(runID, request.GetRequest().GetExecution().GetRunId())
						s.EqualValues(1, request.GetRequest().GetMaximumPageSize())
						return tc.historyReply, nil
					},
				)

				resp, err := wh.DescribeBatchOperation(context.Background(), &workflowservice.DescribeBatchOperationRequest{
					Namespace: testNamespace.String(),
					JobId:     jobID,
				})
				s.NoError(err)
				s.Empty(resp.GetQuery())
				protorequire.ProtoSliceEqual(s.T(), executions, resp.GetExecutions())
			})
		}
	})

	s.Run("MissingTypeQueryAndExecutionsMemo_DefaultToZeroValues", func() {
		s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				_ context.Context,
				request *historyservice.DescribeWorkflowExecutionRequest,
				_ ...grpc.CallOption,
			) (*historyservice.DescribeWorkflowExecutionResponse, error) {
				return &historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{
							WorkflowId: jobID,
						},
						StartTime:        now,
						CloseTime:        now,
						Status:           enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
						ExecutionTime:    now,
						Memo:             &commonpb.Memo{},
						Type:             batchJobWorkflowType(),
						SearchAttributes: batchJobSearchAttributes(),
					},
					ExecutionConfig: batchJobExecutionConfig(primitives.PerNSWorkerTaskQueue),
				}, nil
			},
		)
		request := &workflowservice.DescribeBatchOperationRequest{
			Namespace: testNamespace.String(),
			JobId:     jobID,
		}

		resp, err := wh.DescribeBatchOperation(context.Background(), request)
		s.NoError(err)
		s.Equal(enumspb.BATCH_OPERATION_TYPE_UNSPECIFIED, resp.GetOperationType())
		s.Empty(resp.GetQuery())
		s.Empty(resp.GetExecutions())
	})
}

// TestDescribeBatchOperation_NotBatchJob verifies that a job ID naming a
// workflow that is not a batcher workflow is rejected rather than described.
// The describe is an in-process call that skips the authorization check a
// DescribeWorkflowExecution API call goes through, so without this the batch
// API would report the status and lifecycle timing of any workflow in the
// namespace whose ID a caller can name.
func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_NotBatchJob() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	runID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	for _, tc := range []struct {
		name         string
		workflowType string
		division     string
		taskQueue    string
	}{
		{
			// The probe this guards against: a user workflow whose ID is passed
			// as the job ID.
			name:         "user workflow",
			workflowType: "my-user-workflow",
			division:     "",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			// A batcher workflow type alone is not enough: the type name is
			// unreserved, so a user could start a workflow using it.
			name:         "batcher workflow type without the batcher division",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     "",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			name:         "batcher workflow type in another division",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     "TemporalScheduler",
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			name:         "batcher division without a batcher workflow type",
			workflowType: "my-user-workflow",
			division:     batcher.NamespaceDivision,
			taskQueue:    primitives.PerNSWorkerTaskQueue,
		},
		{
			// The workflow type and namespace division are both caller-settable,
			// so a user can start a batch-shaped workflow of their own. Only the
			// internal task queue the batcher worker polls rules that out.
			name:         "batcher workflow shape on a caller's task queue",
			workflowType: batcher.BatchWFTypeProtobufName,
			division:     batcher.NamespaceDivision,
			taskQueue:    "my-user-task-queue",
		},
	} {
		s.Run(tc.name, func() {
			s.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: batchJobExecutionInfo(jobID, runID, tc.workflowType, tc.division),
					ExecutionConfig:       batchJobExecutionConfig(tc.taskQueue),
				}, nil)

			request := &workflowservice.DescribeBatchOperationRequest{
				Namespace: testNamespace.String(),
				JobId:     jobID,
			}

			resp, err := wh.DescribeBatchOperation(context.Background(), request)
			var invalidArgumentErr *serviceerror.InvalidArgument
			s.ErrorAs(err, &invalidArgumentErr)
			// Nothing about the workflow may leak back to the caller.
			s.Nil(resp)
		})
	}
}

func (s *WorkflowHandlerSuite) TestDescribeBatchOperation_InvalidRequest() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	request := &workflowservice.DescribeBatchOperationRequest{
		Namespace: "",
		JobId:     uuid.NewString(),
	}
	var invalidArgumentErr *serviceerror.InvalidArgument
	_, err := wh.DescribeBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)

	request.Namespace = uuid.NewString()
	request.JobId = ""
	_, err = wh.DescribeBatchOperation(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)
}

func (s *WorkflowHandlerSuite) TestListBatchOperations() {
	testNamespace := namespace.Name("test-namespace")
	namespaceID := namespace.ID(uuid.NewString())
	jobID := uuid.NewString()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	now := timestamppb.New(time.Now())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().GetReadStoreName(testNamespace).Return("").AnyTimes()
	s.mockVisibilityMgr.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *manager.ListWorkflowExecutionsRequestV2,
		) (*manager.ListWorkflowExecutionsResponse, error) {
			s.Contains(request.Query, sadefs.TemporalNamespaceDivision)
			return &manager.ListWorkflowExecutionsResponse{
				Executions: []*workflowpb.WorkflowExecutionInfo{
					{Execution: &commonpb.WorkflowExecution{
						WorkflowId: jobID,
					},
						StartTime:     now,
						CloseTime:     now,
						Status:        enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
						ExecutionTime: now,
						Memo: &commonpb.Memo{
							Fields: map[string]*commonpb.Payload{
								batcher.BatchOperationTypeMemo: payload.EncodeString(batcher.BatchTypeTerminateWorkflows),
							},
						},
					},
				},
			}, nil
		},
	)
	request := &workflowservice.ListBatchOperationsRequest{
		Namespace: testNamespace.String(),
	}

	resp, err := wh.ListBatchOperations(context.Background(), request)
	s.NoError(err)
	s.Equal(1, len(resp.OperationInfo))
	s.Equal(jobID, resp.OperationInfo[0].GetJobId())
	s.Equal(now, resp.OperationInfo[0].GetStartTime())
	s.Equal(now, resp.OperationInfo[0].GetCloseTime())
	s.Equal(enumspb.BATCH_OPERATION_STATE_FAILED, resp.OperationInfo[0].GetState())
}

func (s *WorkflowHandlerSuite) TestListBatchOperations_InvalidRerquest() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	request := &workflowservice.ListBatchOperationsRequest{
		Namespace: "",
	}
	var invalidArgumentErr *serviceerror.InvalidArgument
	_, err := wh.ListBatchOperations(context.Background(), request)
	s.ErrorAs(err, &invalidArgumentErr)
}

// This test is to make sure that GetWorkflowExecutionHistory returns the correct history when history service sends
// History events in the field response.History. This happens when history.sendRawHistoryBetweenInternalServices is enabled.
// This test verifies that HistoryEventFilterType is applied and EVENT_TYPE_WORKFLOW_EXECUTION_FAILED is converted to
// EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW for older SDKs.
func (s *WorkflowHandlerSuite) TestGetWorkflowExecutionHistory_InternalRawHistoryEnabled() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	we := commonpb.WorkflowExecution{WorkflowId: "wid1", RunId: uuid.New().String()}
	newRunID := uuid.New().String()
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}

	s.mockNamespaceCache.EXPECT().GetNamespaceID(tests.Namespace).Return(tests.NamespaceID, nil).Times(2)
	s.mockSearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), gomock.Any()).Return(searchattribute.TestNameTypeMap(), nil).Times(2)

	req := &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace:              tests.Namespace.String(),
		Execution:              &we,
		MaximumPageSize:        10,
		HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
		SkipArchival:           true,
	}
	s.mockHistoryClient.EXPECT().GetWorkflowExecutionHistory(gomock.Any(), &historyservice.GetWorkflowExecutionHistoryRequest{
		NamespaceId: tests.NamespaceID.String(),
		Request:     req,
	}).Return(&historyservice.GetWorkflowExecutionHistoryResponse{
		Response: &workflowservice.GetWorkflowExecutionHistoryResponse{
			History:                             &historypb.History{},
			PropagatedNexusSerializationContext: serializationContext,
		},
		History: &historypb.History{
			Events: []*historypb.HistoryEvent{
				{
					EventId:   int64(5),
					EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
					Attributes: &historypb.HistoryEvent_WorkflowTaskFailedEventAttributes{
						WorkflowTaskFailedEventAttributes: &historypb.WorkflowTaskFailedEventAttributes{
							Failure: &failurepb.Failure{Message: "this workflow task failed"},
						},
					},
				},
				{
					EventId:   int64(5),
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{
						WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{
							Failure:                      &failurepb.Failure{Message: "this workflow failed"},
							RetryState:                   enumspb.RETRY_STATE_IN_PROGRESS,
							WorkflowTaskCompletedEventId: 4,
							NewExecutionRunId:            newRunID,
						},
					},
				},
			},
		},
	}, nil).Times(2)

	oldGoSDKVersion := "1.9.1"
	newGoSDKVersion := "1.10.1"

	// new sdk: should see failed event
	ctx := headers.SetVersionsForTests(context.Background(), newGoSDKVersion, headers.ClientNameGoSDK, headers.SupportedServerVersions, headers.AllFeatures)
	resp, err := wh.GetWorkflowExecutionHistory(ctx, req)
	s.NoError(err)
	s.False(resp.Archived)
	s.ProtoEqual(serializationContext, resp.GetPropagatedNexusSerializationContext())
	event := resp.History.Events[0]
	s.Equal(int64(5), event.EventId)
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, event.EventType)
	attrs := event.GetWorkflowExecutionFailedEventAttributes()
	s.Equal("this workflow failed", attrs.Failure.Message)
	s.Equal(newRunID, attrs.NewExecutionRunId)
	s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, attrs.RetryState)

	// old sdk: should see continued-as-new event
	// TODO: We can remove this once we no longer support SDK versions prior to around September 2021.
	// See comment in workflowHandler.go:GetWorkflowExecutionHistory
	ctx = headers.SetVersionsForTests(context.Background(), oldGoSDKVersion, headers.ClientNameGoSDK, headers.SupportedServerVersions, "")
	resp, err = wh.GetWorkflowExecutionHistory(ctx, req)
	s.NoError(err)
	s.False(resp.Archived)
	event = resp.History.Events[0]
	s.Equal(int64(5), event.EventId)
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW, event.EventType)
	attrs2 := event.GetWorkflowExecutionContinuedAsNewEventAttributes()
	s.Equal(newRunID, attrs2.NewExecutionRunId)
	s.Equal("this workflow failed", attrs2.Failure.Message)
}

func (s *WorkflowHandlerSuite) TestValidateScheduleTimeSkippingConfig() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	config.CHASMSchedulerTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	err := wh.validateAndPopulateScheduleTimeSkippingConfig(
		&schedulepb.SchedulePatch{TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true}},
		s.testNamespace,
		true,
	)
	s.Require().ErrorIs(err, errScheduleTimeSkippingNotEnabled)
	var permissionDenied *serviceerror.PermissionDenied
	s.Require().ErrorAs(err, &permissionDenied)

	config.CHASMSchedulerTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh = s.getWorkflowHandler(config)

	testCases := []struct {
		name            string
		config          *commonpb.TimeSkippingConfig
		wantErrContains string
	}{
		{name: "unset"},
		{name: "disabled", config: &commonpb.TimeSkippingConfig{Enabled: false}},
		{name: "enabled without fast forward", config: &commonpb.TimeSkippingConfig{Enabled: true}, wantErrContains: "fast_forward_config is required when enabled"},
		{name: "enabled with fast forward", config: &commonpb.TimeSkippingConfig{Enabled: true, FastForwardConfig: &commonpb.FastForwardConfig{
			Id: "fast-forward", Duration: durationpb.New(time.Hour),
		}}},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			err := wh.validateAndPopulateScheduleTimeSkippingConfig(
				&schedulepb.SchedulePatch{TimeSkippingConfig: tc.config},
				s.testNamespace,
				true,
			)
			if tc.wantErrContains != "" {
				var invalidArgumentErr *serviceerror.InvalidArgument
				s.Require().ErrorAs(err, &invalidArgumentErr)
				s.Require().ErrorContains(err, tc.wantErrContains)
			} else {
				s.Require().NoError(err)
			}
		})
	}
	patchWithConfig := &schedulepb.SchedulePatch{TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true}}
	s.Require().NoError(wh.validateAndPopulateScheduleTimeSkippingConfig(nil, s.testNamespace, false))
	s.Require().ErrorIs(
		wh.validateAndPopulateScheduleTimeSkippingConfig(patchWithConfig, s.testNamespace, false),
		errScheduleTimeSkippingNotEnabled,
	)
}

func (s *WorkflowHandlerSuite) TestCreatePatchSchedule_TimeSkippingRoutingValidation() {
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	invoke := func(useV2 bool, patchSchedule bool, timeSkippingConfig *commonpb.TimeSkippingConfig) error {
		config := s.newConfig()
		config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
		config.EnableCHASMSchedulerCreation = dc.GetBoolPropertyFnFilteredByNamespace(useV2)
		config.CHASMSchedulerCreationRolloutPercent = dc.GetIntPropertyFnFilteredByNamespace(100)
		config.EnableCHASMSchedulerRouting = dc.GetBoolPropertyFnFilteredByNamespace(useV2)
		config.CHASMSchedulerTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(true)
		wh := s.getWorkflowHandler(config)

		patch := &schedulepb.SchedulePatch{TimeSkippingConfig: timeSkippingConfig}
		if patchSchedule {
			_, err := wh.PatchSchedule(context.Background(), &workflowservice.PatchScheduleRequest{
				Namespace:  s.testNamespace.String(),
				ScheduleId: "schedule-id",
				RequestId:  uuid.NewString(),
				Patch:      patch,
			})
			return err
		}
		schedule := &schedulepb.Schedule{
			Action: &schedulepb.ScheduleAction{
				Action: &schedulepb.ScheduleAction_StartWorkflow{
					StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
						WorkflowId:   "workflow-id",
						WorkflowType: &commonpb.WorkflowType{Name: "workflow-type"},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
					},
				},
			},
		}
		_, err := wh.CreateSchedule(context.Background(), &workflowservice.CreateScheduleRequest{
			Namespace:    s.testNamespace.String(),
			ScheduleId:   "schedule-id",
			RequestId:    uuid.NewString(),
			Schedule:     schedule,
			InitialPatch: patch,
		})
		return err
	}

	for _, patchSchedule := range []bool{false, true} {
		operation := "create"
		if patchSchedule {
			operation = "patch"
		}
		s.Run(operation+" validates V2 time-skipping config", func() {
			err := invoke(true, patchSchedule, &commonpb.TimeSkippingConfig{Enabled: true})
			var invalidArgumentErr *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgumentErr)
			s.Require().ErrorContains(err, "fast_forward_config is required when enabled")
		})
		s.Run(operation+" rejects time-skipping config for V1", func() {
			err := invoke(false, patchSchedule, &commonpb.TimeSkippingConfig{
				Enabled: true,
				FastForwardConfig: &commonpb.FastForwardConfig{
					Id:       "fast-forward-id",
					Duration: durationpb.New(time.Hour),
				},
			})
			s.Require().ErrorIs(err, errScheduleTimeSkippingNotEnabled)
		})
	}
}

func (s *WorkflowHandlerSuite) TestPollWorkflowExecutionTimeSkipping() {
	validExecution := &commonpb.WorkflowExecution{WorkflowId: "wf-id"}
	newReq := func(fastForwardID string) *workflowservice.PollWorkflowExecutionTimeSkippingRequest {
		return &workflowservice.PollWorkflowExecutionTimeSkippingRequest{
			Namespace:         s.testNamespace.String(),
			WorkflowExecution: validExecution,
			FastForwardId:     fastForwardID,
		}
	}
	handler := func(timeSkippingEnabled bool) *WorkflowHandler {
		config := s.newConfig()
		config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(timeSkippingEnabled)
		return s.getWorkflowHandler(config)
	}

	s.Run("nil request is rejected", func() {
		_, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(), nil)
		s.ErrorIs(err, errRequestNotSet)
	})

	s.Run("invalid execution is rejected before namespace lookup", func() {
		_, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(),
			&workflowservice.PollWorkflowExecutionTimeSkippingRequest{
				Namespace:         s.testNamespace.String(),
				WorkflowExecution: &commonpb.WorkflowExecution{}, // no workflow id
				FastForwardId:     "ff-id",
			})
		s.ErrorIs(err, errWorkflowIDNotSet)
	})

	for _, tc := range []struct {
		name  string
		runID string
	}{
		{name: "valid run id", runID: "deadbeef-c001-4567-890a-bcdef0123456"},
		{name: "malformed run id", runID: "invalid-run-id"},
	} {
		s.Run(tc.name+" is rejected as unsupported", func() {
			req := newReq("ff-id")
			req.WorkflowExecution = &commonpb.WorkflowExecution{
				WorkflowId: "wf-id",
				RunId:      tc.runID,
			}
			resp, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(), req)
			s.Require().Nil(resp)
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
			s.Require().ErrorContains(err, "polling workflow execution time skipping for a specific run ID is not supported")
		})
	}

	s.Run("disabled dynamic config is rejected", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil)
		_, err := handler(false).PollWorkflowExecutionTimeSkipping(context.Background(), newReq("ff-id"))
		s.ErrorIs(err, errWorkflowTimeSkippingNotEnabled)
	})

	s.Run("blank fast_forward_id is rejected", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil)
		_, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(), newReq("   "))
		s.ErrorIs(err, errTimeSkippingFastForwardIDNotSet)
	})

	s.Run("valid request forwards to history and returns its response", func() {
		req := newReq("ff-id")
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil)

		want := &workflowservice.PollWorkflowExecutionTimeSkippingResponse{
			FastForwardPollingResult: enumspb.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
			FastForwardInfo: &commonpb.TimeSkippingFastForwardInfo{
				FastForwardId: "ff-id",
				HasCompleted:  true,
			},
		}
		s.mockHistoryClient.EXPECT().
			PollWorkflowExecutionTimeSkipping(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, histReq *historyservice.PollWorkflowExecutionTimeSkippingRequest, _ ...grpc.CallOption) (*historyservice.PollWorkflowExecutionTimeSkippingResponse, error) {
				// The frontend stamps the resolved namespace id and forwards the request verbatim.
				s.Equal(s.testNamespaceID.String(), histReq.GetNamespaceId())
				s.Same(req, histReq.GetRequest())
				return &historyservice.PollWorkflowExecutionTimeSkippingResponse{Response: want}, nil
			})

		resp, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(), req)
		s.NoError(err)
		s.Same(want, resp)
	})

	s.Run("history error is propagated", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil)
		s.mockHistoryClient.EXPECT().
			PollWorkflowExecutionTimeSkipping(gomock.Any(), gomock.Any()).
			Return(nil, serviceerror.NewUnavailable("history unavailable"))
		_, err := handler(true).PollWorkflowExecutionTimeSkipping(context.Background(), newReq("ff-id"))
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(err, &unavailable)
	})
}

// TestExecuteMultiOperation_TimeSkipping_DCDisabled verifies that when the DC gate is off,
// a Start-with-time-skipping inside ExecuteMultiOperation is rejected. The error is wrapped
// as a MultiOperationExecution error with the per-operation InvalidArgument at index 0.
func (s *WorkflowHandlerSuite) TestExecuteMultiOperation_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	// Namespace lookup happens before operation validation.
	s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(s.testNamespace.String())).Return(s.testNamespaceID, nil)
	// The SA mapper is called inside prepareStartWorkflowRequest before validateTimeSkippingConfig.
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)

	_, err := wh.ExecuteMultiOperation(context.Background(), &workflowservice.ExecuteMultiOperationRequest{
		Namespace: s.testNamespace.String(),
		Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
			{
				Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{
					StartWorkflow: &workflowservice.StartWorkflowExecutionRequest{
						Namespace:          s.testNamespace.String(),
						WorkflowId:         "WORKFLOW_ID",
						WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
						TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
						TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
					},
				},
			},
			{
				Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{
					UpdateWorkflow: &workflowservice.UpdateWorkflowExecutionRequest{
						Namespace:         s.testNamespace.String(),
						WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "WORKFLOW_ID"},
						Request: &updatepb.Request{
							Meta:  &updatepb.Meta{UpdateId: "UPDATE_ID"},
							Input: &updatepb.Input{Name: "NAME"},
						},
					},
				},
			},
		},
	})
	s.Equal("Update-with-Start could not be executed.", err.Error())
	var multiOpErr *serviceerror.MultiOperationExecution
	s.ErrorAs(err, &multiOpErr)
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(multiOpErr.OperationErrors()[0], &permissionDenied)
	s.ErrorContains(multiOpErr.OperationErrors()[0], errWorkflowTimeSkippingNotEnabled.Error())
}

// TestExecuteMultiOperation_TimeSkipping_DCEnabled verifies that when the DC gate is on,
// a Start-with-time-skipping inside ExecuteMultiOperation is accepted and the config is
// forwarded to the history client inside the StartWorkflow request.
func (s *WorkflowHandlerSuite) TestExecuteMultiOperation_TimeSkipping_DCEnabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(s.testNamespace.String())).Return(s.testNamespaceID, nil)
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
	s.mockHistoryClient.EXPECT().ExecuteMultiOperation(gomock.Any(), mock.MatchedBy(func(req *historyservice.ExecuteMultiOperationRequest) bool {
		startOp := req.GetOperations()[0].GetStartWorkflow()
		return startOp.GetStartRequest().GetTimeSkippingConfig().GetEnabled()
	})).Return(&historyservice.ExecuteMultiOperationResponse{
		Responses: []*historyservice.ExecuteMultiOperationResponse_Response{
			{
				Response: &historyservice.ExecuteMultiOperationResponse_Response_StartWorkflow{
					StartWorkflow: &historyservice.StartWorkflowExecutionResponse{},
				},
			},
			{
				Response: &historyservice.ExecuteMultiOperationResponse_Response_UpdateWorkflow{
					UpdateWorkflow: &historyservice.UpdateWorkflowExecutionResponse{},
				},
			},
		},
	}, nil)

	_, err := wh.ExecuteMultiOperation(context.Background(), &workflowservice.ExecuteMultiOperationRequest{
		Namespace: s.testNamespace.String(),
		Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
			{
				Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{
					StartWorkflow: &workflowservice.StartWorkflowExecutionRequest{
						Namespace:          s.testNamespace.String(),
						WorkflowId:         "WORKFLOW_ID",
						WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
						TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
						TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
					},
				},
			},
			{
				Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{
					UpdateWorkflow: &workflowservice.UpdateWorkflowExecutionRequest{
						Namespace:         s.testNamespace.String(),
						WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "WORKFLOW_ID"},
						Request: &updatepb.Request{
							Meta:  &updatepb.Meta{UpdateId: "UPDATE_ID"},
							Input: &updatepb.Input{Name: "NAME"},
						},
					},
				},
			},
		},
	})
	s.NoError(err)
}

// TestStartWorkflowExecution_TimeSkipping_DCDisabled verifies that when the DC gate is off,
// a StartWorkflowExecution with a TimeSkippingConfig is rejected.
func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)

	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:          s.testNamespace.String(),
		WorkflowId:         "WORKFLOW_ID",
		WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
		TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
	}

	_, err := wh.StartWorkflowExecution(context.Background(), req)
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

// TestStartWorkflowExecution_TimeSkipping_DCEnabled verifies that when the DC gate is on,
// a StartWorkflowExecution with a TimeSkippingConfig is accepted and the config is
// forwarded to the history client inside the StartWorkflow request.
func (s *WorkflowHandlerSuite) TestStartWorkflowExecution_TimeSkipping_DCEnabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(s.testNamespace.String())).Return(s.testNamespaceID, nil)
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), mock.MatchedBy(func(req *historyservice.StartWorkflowExecutionRequest) bool {
		return req.StartRequest.GetTimeSkippingConfig().GetEnabled()
	})).Return(&historyservice.StartWorkflowExecutionResponse{Started: true}, nil)

	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:          s.testNamespace.String(),
		WorkflowId:         "WORKFLOW_ID",
		WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
		TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
	}

	resp, err := wh.StartWorkflowExecution(context.Background(), req)
	s.NoError(err)
	s.True(resp.Started)
}

// TestSignalWithStartWorkflowExecution_TimeSkipping_DCDisabled verifies that when the DC gate is off,
// a SignalWithStartWorkflowExecution with a TimeSkippingConfig is rejected.
func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)

	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:          s.testNamespace.String(),
		WorkflowId:         "WORKFLOW_ID",
		WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
		SignalName:         "signal-name",
		TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
	}

	_, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

// TestSignalWithStartWorkflowExecution_TimeSkipping_DCEnabled verifies that when the DC gate is on,
// a SignalWithStartWorkflowExecution with a TimeSkippingConfig is accepted and the config is
// forwarded to the history client inside the request.
func (s *WorkflowHandlerSuite) TestSignalWithStartWorkflowExecution_TimeSkipping_DCEnabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(gomock.Any()).Return(nil, nil)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(s.testNamespace.String())).Return(s.testNamespaceID, nil)
	s.mockHistoryClient.EXPECT().SignalWithStartWorkflowExecution(gomock.Any(), mock.MatchedBy(func(req *historyservice.SignalWithStartWorkflowExecutionRequest) bool {
		timeSkippingConfig := req.SignalWithStartRequest.GetTimeSkippingConfig()
		return timeSkippingConfig.GetEnabled() && timeSkippingConfig.GetMaxSessionSkipCount() == int32(config.TimeSkippingMaxSkipPerSession(s.testNamespace.String()))
	})).Return(&historyservice.SignalWithStartWorkflowExecutionResponse{Started: true}, nil)

	req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:          s.testNamespace.String(),
		WorkflowId:         "WORKFLOW_ID",
		WorkflowType:       &commonpb.WorkflowType{Name: "workflow-type"},
		TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
		SignalName:         "signal-name",
		TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
	}

	resp, err := wh.SignalWithStartWorkflowExecution(context.Background(), req)
	s.NoError(err)
	s.True(resp.Started)
}

// TestResetWorkflowExecution_TimeSkipping_DCDisabled verifies that when the DC gate is off,
// a ResetWorkflowExecution request with a TimeSkippingConfig inside PostResetOperations is rejected.
func (s *WorkflowHandlerSuite) TestResetWorkflowExecution_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)

	_, err := wh.ResetWorkflowExecution(context.Background(), &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: s.testNamespace.String(),
		RequestId: uuid.NewString(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      uuid.NewString(),
		},
		PostResetOperations: []*workflowpb.PostResetOperation{
			{
				Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
					UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
						WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
							TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
						},
						UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
					},
				},
			},
		},
	})
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

// TestStartBatchOperation_ResetOperation_TimeSkipping_DCDisabled verifies that when the DC gate
// is off, a batch reset with a TimeSkippingConfig inside PostResetOperations is rejected.
func (s *WorkflowHandlerSuite) TestStartBatchOperation_ResetOperation_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	namespaceID := namespace.ID(uuid.NewString())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)

	_, err := wh.StartBatchOperation(context.Background(), &workflowservice.StartBatchOperationRequest{
		Namespace:       s.testNamespace.String(),
		JobId:           uuid.NewString(),
		Reason:          "test",
		VisibilityQuery: "WorkflowId='test'",
		Operation: &workflowservice.StartBatchOperationRequest_ResetOperation{
			ResetOperation: &batchpb.BatchOperationReset{
				Options: &commonpb.ResetOptions{
					Target: &commonpb.ResetOptions_WorkflowTaskId{WorkflowTaskId: 1},
				},
				PostResetOperations: []*workflowpb.PostResetOperation{
					{
						Variant: &workflowpb.PostResetOperation_UpdateWorkflowOptions_{
							UpdateWorkflowOptions: &workflowpb.PostResetOperation_UpdateWorkflowOptions{
								WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
									TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
								},
								UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
							},
						},
					},
				},
			},
		},
	})
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

// TestStartBatchOperation_UpdateWorkflowOptionsOperation_TimeSkipping_DCDisabled verifies that
// when the DC gate is off, a batch UpdateWorkflowOptions with a TimeSkippingConfig is rejected.
func (s *WorkflowHandlerSuite) TestStartBatchOperation_UpdateWorkflowOptionsOperation_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	namespaceID := namespace.ID(uuid.NewString())
	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Any()).Return(namespaceID, nil).AnyTimes()
	s.mockVisibilityMgr.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 0}, nil)

	_, err := wh.StartBatchOperation(context.Background(), &workflowservice.StartBatchOperationRequest{
		Namespace:       s.testNamespace.String(),
		JobId:           uuid.NewString(),
		Reason:          "test",
		VisibilityQuery: "WorkflowId='test'",
		Operation: &workflowservice.StartBatchOperationRequest_UpdateWorkflowOptionsOperation{
			UpdateWorkflowOptionsOperation: &batchpb.BatchOperationUpdateWorkflowExecutionOptions{
				WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
					TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
				},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
			},
		},
	})
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

func (s *WorkflowHandlerSuite) newConfig() *Config {
	return NewConfig(dc.NewNoopCollection(), numHistoryShards)
}

func updateRequest(
	historyArchivalURI string,
	historyArchivalState enumspb.ArchivalState,
	visibilityArchivalURI string,
	visibilityArchivalState enumspb.ArchivalState,
) *workflowservice.UpdateNamespaceRequest {
	return &workflowservice.UpdateNamespaceRequest{
		Namespace: "test-name",
		Config: &namespacepb.NamespaceConfig{
			HistoryArchivalState:    historyArchivalState,
			HistoryArchivalUri:      historyArchivalURI,
			VisibilityArchivalState: visibilityArchivalState,
			VisibilityArchivalUri:   visibilityArchivalURI,
		},
	}
}

func persistenceGetNamespaceResponse(historyArchivalState, visibilityArchivalState *namespace.ArchivalConfigState) *persistence.GetNamespaceResponse {
	return &persistence.GetNamespaceResponse{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          testNamespaceID,
				Name:        "test-name",
				State:       0,
				Description: "test-description",
				Owner:       "test-owner-email",
				Data:        make(map[string]string),
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:               timestamp.DurationFromDays(1),
				HistoryArchivalState:    historyArchivalState.State,
				HistoryArchivalUri:      historyArchivalState.URI,
				VisibilityArchivalState: visibilityArchivalState.State,
				VisibilityArchivalUri:   visibilityArchivalState.URI,
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: cluster.TestCurrentClusterName,
				Clusters: []string{
					cluster.TestCurrentClusterName,
				},
			},
			ConfigVersion:               0,
			FailoverVersion:             0,
			FailoverNotificationVersion: 0,
		},
		IsGlobalNamespace:   false,
		NotificationVersion: 0,
	}
}

func registerNamespaceRequest(
	historyArchivalState enumspb.ArchivalState,
	historyArchivalURI string,
	visibilityArchivalState enumspb.ArchivalState,
	visibilityArchivalURI string,
) *workflowservice.RegisterNamespaceRequest {
	return &workflowservice.RegisterNamespaceRequest{
		Namespace:                        "test-namespace",
		Description:                      "test-description",
		OwnerEmail:                       "test-owner-email",
		WorkflowExecutionRetentionPeriod: durationpb.New(10 * time.Hour * 24),
		Clusters: []*replicationpb.ClusterReplicationConfig{
			{
				ClusterName: cluster.TestCurrentClusterName,
			},
		},
		ActiveClusterName:       cluster.TestCurrentClusterName,
		Data:                    make(map[string]string),
		HistoryArchivalState:    historyArchivalState,
		HistoryArchivalUri:      historyArchivalURI,
		VisibilityArchivalState: visibilityArchivalState,
		VisibilityArchivalUri:   visibilityArchivalURI,
		IsGlobalNamespace:       false,
	}
}

func getHistoryRequest(nextPageToken []byte) *workflowservice.GetWorkflowExecutionHistoryRequest {
	return &workflowservice.GetWorkflowExecutionHistoryRequest{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: testWorkflowID,
			RunId:      testRunID,
		},
		NextPageToken: nextPageToken,
	}
}

func listArchivedWorkflowExecutionsTestRequest() *workflowservice.ListArchivedWorkflowExecutionsRequest {
	return &workflowservice.ListArchivedWorkflowExecutionsRequest{
		Namespace: "some random namespace name",
		PageSize:  10,
		Query:     "some random query string",
	}
}

func TestContextNearDeadline(t *testing.T) {
	assert.False(t, contextNearDeadline(context.Background(), longPollTailRoom))

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*500)
	defer cancel()
	assert.True(t, contextNearDeadline(ctx, longPollTailRoom))
	assert.False(t, contextNearDeadline(ctx, time.Millisecond))
}

func TestValidateRequestId(t *testing.T) {
	req := workflowservice.StartWorkflowExecutionRequest{RequestId: ""}
	err := validateRequestId(&req.RequestId, 100)
	assert.Nil(t, err)
	assert.Len(t, req.RequestId, 36) // new UUID length
}

// TestBatchOperationTypeMemoRoundTrip verifies that the batch operation type the
// frontend assigns in StartBatchOperation survives the memo round-trip
// (snakeCaseBatchType -> stored string -> batchOperationTypeFromString) used by
// Describe/ListBatchOperations to report the operation type.
func TestBatchOperationTypeMemoRoundTrip(t *testing.T) {
	cases := []struct {
		name     string
		input    enumspb.BatchOperationType
		memo     string
		expected enumspb.BatchOperationType
	}{
		// Activity batch operations round-trip to their own enum values.
		{"terminate activities", enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY, batcher.BatchTypeTerminateActivities, enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY},
		{"cancel activities", enumspb.BATCH_OPERATION_TYPE_CANCEL_ACTIVITY, batcher.BatchTypeCancelActivities, enumspb.BATCH_OPERATION_TYPE_CANCEL_ACTIVITY},
		{"delete activities", enumspb.BATCH_OPERATION_TYPE_DELETE_ACTIVITY, batcher.BatchTypeDeleteActivities, enumspb.BATCH_OPERATION_TYPE_DELETE_ACTIVITY},
		{"reset activities", enumspb.BATCH_OPERATION_TYPE_RESET_ACTIVITY, batcher.BatchTypeResetActivities, enumspb.BATCH_OPERATION_TYPE_RESET_ACTIVITY},
		{"unpause activities", enumspb.BATCH_OPERATION_TYPE_UNPAUSE_ACTIVITY, batcher.BatchTypeUnpauseActivities, enumspb.BATCH_OPERATION_TYPE_UNPAUSE_ACTIVITY},
		{"update activity options", enumspb.BATCH_OPERATION_TYPE_UPDATE_ACTIVITY_OPTIONS, batcher.BatchTypeUpdateActivitiesOptions, enumspb.BATCH_OPERATION_TYPE_UPDATE_ACTIVITY_OPTIONS},
		// Nexus operation batch operations round-trip to their own enum values.
		{"terminate nexus operations", enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION, batcher.BatchTypeTerminateNexusOperations, enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION},
		{"cancel nexus operations", enumspb.BATCH_OPERATION_TYPE_CANCEL_NEXUS_OPERATION, batcher.BatchTypeCancelNexusOperations, enumspb.BATCH_OPERATION_TYPE_CANCEL_NEXUS_OPERATION},
		{"delete nexus operations", enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION, batcher.BatchTypeDeleteNexusOperations, enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION},
		// The disambiguated _WORKFLOW enum variants retain the legacy persisted
		// memo strings during rollout and read back as the non-deprecated type.
		{"terminate workflows", enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW, batcher.BatchTypeTerminateWorkflows, enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW},
		{"cancel workflows", enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW, batcher.BatchTypeCancelWorkflows, enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW},
		{"signal workflows", enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW, batcher.BatchTypeSignalWorkflows, enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW},
		{"delete workflows", enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW, batcher.BatchTypeDeleteWorkflows, enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW},
		{"reset workflows", enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW, batcher.BatchTypeResetWorkflows, enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW},
		{"update workflow options", enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS, batcher.BatchTypeUpdateWorkflowOptions, enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS},
		// The legacy (non-suffixed) enum values are deprecated but still accepted as
		// input to snakeCaseBatchType: a caller on an older SDK/CLI that hasn't picked
		// up the new *_WORKFLOW enum values yet may still populate BatchOperationInput
		// with the legacy value. They map to the same memo string as their *_WORKFLOW
		// counterpart, and round-trip to the non-deprecated *_WORKFLOW operation type.
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"terminate (legacy enum)", enumspb.BATCH_OPERATION_TYPE_TERMINATE, batcher.BatchTypeTerminateWorkflows, enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW},
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"cancel (legacy enum)", enumspb.BATCH_OPERATION_TYPE_CANCEL, batcher.BatchTypeCancelWorkflows, enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW},
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"signal (legacy enum)", enumspb.BATCH_OPERATION_TYPE_SIGNAL, batcher.BatchTypeSignalWorkflows, enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW},
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"delete (legacy enum)", enumspb.BATCH_OPERATION_TYPE_DELETE, batcher.BatchTypeDeleteWorkflows, enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW},
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"reset (legacy enum)", enumspb.BATCH_OPERATION_TYPE_RESET, batcher.BatchTypeResetWorkflows, enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW},
		//nolint:staticcheck // SA1019: intentionally exercising legacy enum values as input
		{"update options (legacy enum)", enumspb.BATCH_OPERATION_TYPE_UPDATE_EXECUTION_OPTIONS, batcher.BatchTypeUpdateWorkflowOptions, enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			memo := snakeCaseBatchType(tc.input)
			require.Equal(t, tc.memo, memo, "memo string")
			require.Equal(t, tc.expected, batchOperationTypeFromString(memo), "round-tripped operation type")
		})
	}

	// Legacy memo strings (written before the workflow/activity suffix split) must
	// still resolve for backwards compatibility with in-flight/old batch operations,
	// reported as the non-deprecated *_WORKFLOW operation type.
	legacy := map[string]enumspb.BatchOperationType{
		"terminate":      enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
		"cancel":         enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW,
		"signal":         enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW,
		"delete":         enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW,
		"reset":          enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW,
		"update_options": enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS,
	}
	for memo, expected := range legacy {
		t.Run("legacy "+memo, func(t *testing.T) {
			require.Equal(t, expected, batchOperationTypeFromString(memo))
		})
	}

	suffixed := map[string]enumspb.BatchOperationType{
		"terminate_workflows":     enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
		"cancel_workflows":        enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW,
		"signal_workflows":        enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW,
		"delete_workflows":        enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW,
		"reset_workflows":         enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW,
		"update_workflow_options": enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS,
	}
	for memo, expected := range suffixed {
		t.Run("suffixed "+memo, func(t *testing.T) {
			require.Equal(t, expected, batchOperationTypeFromString(memo))
		})
	}
}

func TestWorkflowBatchOperationMemoRollingUpgradeCompatibility(t *testing.T) {
	cases := []struct {
		name       string
		batchType  enumspb.BatchOperationType
		legacyMemo string
	}{
		{"terminate", enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW, "terminate"},
		{"cancel", enumspb.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW, "cancel"},
		{"signal", enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW, "signal"},
		{"delete", enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW, "delete"},
		{"reset", enumspb.BATCH_OPERATION_TYPE_RESET_WORKFLOW, "reset"},
		{"update options", enumspb.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS, "update_options"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.legacyMemo, snakeCaseBatchType(tt.batchType),
				"workflow batch memos written during a rolling upgrade must remain readable by pre-upgrade frontends")
		})
	}
}

func TestDedupLinksFromCallbacks(t *testing.T) {
	links := []*commonpb.Link{
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "test-ns",
					WorkflowId: "test-workflow-id",
					RunId:      "test-run-id",
					Reference: &commonpb.Link_WorkflowEvent_EventRef{
						EventRef: &commonpb.Link_WorkflowEvent_EventReference{
							EventId:   3,
							EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
						},
					},
				},
			},
		},
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "test-ns",
					WorkflowId: "test-workflow-id",
					RunId:      "test-run-id",
					Reference: &commonpb.Link_WorkflowEvent_EventRef{
						EventRef: &commonpb.Link_WorkflowEvent_EventReference{
							EventId:   5,
							EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
						},
					},
				},
			},
		},
		{
			Variant: &commonpb.Link_WorkflowEvent_{
				WorkflowEvent: &commonpb.Link_WorkflowEvent{
					Namespace:  "test-ns",
					WorkflowId: "test-workflow-id",
					RunId:      "test-run-id",
					Reference: &commonpb.Link_WorkflowEvent_RequestIdRef{
						RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
							RequestId: "test-request-id",
							EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
						},
					},
				},
			},
		},
	}

	// Returns a new pair of callbacks to be mutated in tests.
	getCallbacks := func() []*commonpb.Callback {
		return []*commonpb.Callback{
			{
				Variant: nexusCallbackVariant(),
				Links: []*commonpb.Link{
					common.CloneProto(links[0]),
					common.CloneProto(links[1]),
				},
			},
			{
				Variant: &commonpb.Callback_Internal_{
					Internal: &commonpb.Callback_Internal{},
				},
				Links: []*commonpb.Link{
					common.CloneProto(links[2]),
				},
			},
		}
	}

	// Because the second Callback is the Internal-variant, the link
	// it carries will not be considered for deduping.
	t.Run("IgnoreNonNexusCallbackLinks", func(t *testing.T) {
		callbacks := getCallbacks()
		dedupedLinks := dedupLinksFromCallbacks(links, callbacks)
		require.Len(t, dedupedLinks, 1)
		protorequire.ProtoEqual(t, links[2], dedupedLinks[0])
	})

	// Remove links[1] from callbacks[0].Links. links[1] should then not
	// be deduped, and be in the resulting slice.
	t.Run("UniqueNexusLink", func(t *testing.T) {
		callbacks := getCallbacks()
		callbacks[0].Links = callbacks[0].Links[:1]

		dedupedLinks := dedupLinksFromCallbacks(links, callbacks)
		require.Len(t, dedupedLinks, 2)
		protorequire.ProtoEqual(t, links[1], dedupedLinks[0])
		protorequire.ProtoEqual(t, links[2], dedupedLinks[1]) // Same as before.
	})

	// Change the type of the second callback to be a Nexus-variant.
	// Now all callback links will be considered for deduping, filtering
	// everything out.
	t.Run("AllDupes", func(t *testing.T) {
		callbacks := getCallbacks()
		callbacks[1].Variant = nexusCallbackVariant()

		dedupedLinks := dedupLinksFromCallbacks(links, callbacks)
		require.Empty(t, dedupedLinks)
	})
}

func (s *WorkflowHandlerSuite) Test_DeleteWorkflowExecution() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	type test struct {
		Name     string
		Request  *workflowservice.DeleteWorkflowExecutionRequest
		Expected error
	}
	// request validation tests
	testCases1 := []test{
		{
			Name:     "nil request",
			Request:  nil,
			Expected: &serviceerror.InvalidArgument{Message: "Request is nil."},
		},
		{
			Name:     "empty request",
			Request:  &workflowservice.DeleteWorkflowExecutionRequest{},
			Expected: &serviceerror.InvalidArgument{Message: "Execution is not set on request."},
		},
		{
			Name: "empty namespace",
			Request: &workflowservice.DeleteWorkflowExecutionRequest{
				WorkflowExecution: &commonpb.WorkflowExecution{
					WorkflowId: "test-workflow-id",
					RunId:      "wrong-run-id",
				},
			},
			Expected: &serviceerror.InvalidArgument{Message: "Invalid RunId."},
		},
	}
	for _, testCase := range testCases1 {
		s.T().Run(testCase.Name, func(t *testing.T) {
			resp, err := wh.DeleteWorkflowExecution(ctx, testCase.Request)
			s.Equal(testCase.Expected, err)
			s.Nil(resp)
		})
	}

	// History call failed.
	s.mockResource.HistoryClient.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, errors.New("random error"))
	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name("test-namespace")).
		Return(s.localNamespaceEntry("test-namespace", "test-namespace-id"), nil)
	resp, err := wh.DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-workflow-id",
			RunId:      "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b",
		},
	})
	s.Error(err)
	s.Equal("random error", err.Error())
	s.Nil(resp)

	// Success case.
	s.mockResource.HistoryClient.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).Return(&historyservice.DeleteWorkflowExecutionResponse{}, nil)
	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name("test-namespace")).
		Return(s.localNamespaceEntry("test-namespace", "test-namespace-id"), nil)
	resp, err = wh.DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-workflow-id",
			// RunId is not required.
		},
	})
	s.NoError(err)
	s.NotNil(resp)
}

// A deletion is only replicated when it happens on the active cluster, so a request that lands on a
// passive cluster (XDC redirection disabled) must be rejected instead of deleting the local copy only.
func (s *WorkflowHandlerSuite) Test_DeleteWorkflowExecution_PassiveCluster() {
	wh := s.getWorkflowHandler(s.newConfig())

	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name("test-namespace")).
		Return(s.globalNamespaceEntry("test-namespace", "test-namespace-id", cluster.TestAlternativeClusterName), nil)
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	// No DeleteWorkflowExecution call is expected on the history client.

	resp, err := wh.DeleteWorkflowExecution(context.Background(), &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-workflow-id",
		},
	})
	s.Nil(resp)
	var notActiveErr *serviceerror.NamespaceNotActive
	s.ErrorAs(err, &notActiveErr)
}

func (s *WorkflowHandlerSuite) Test_DeleteWorkflowExecution_ActiveCluster() {
	wh := s.getWorkflowHandler(s.newConfig())

	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name("test-namespace")).
		Return(s.globalNamespaceEntry("test-namespace", "test-namespace-id", cluster.TestCurrentClusterName), nil)
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockResource.HistoryClient.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&historyservice.DeleteWorkflowExecutionResponse{}, nil)

	resp, err := wh.DeleteWorkflowExecution(context.Background(), &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: "test-namespace",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "test-workflow-id",
		},
	})
	s.NoError(err)
	s.NotNil(resp)
}

func (s *WorkflowHandlerSuite) localNamespaceEntry(nsName string, nsID string) *namespace.Namespace {
	return namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: nsID, Name: nsName},
		nil,
		cluster.TestCurrentClusterName,
	)
}

func (s *WorkflowHandlerSuite) globalNamespaceEntry(nsName string, nsID string, activeCluster string) *namespace.Namespace {
	return namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: nsID, Name: nsName},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: activeCluster,
			Clusters: []string{
				cluster.TestCurrentClusterName,
				cluster.TestAlternativeClusterName,
			},
		},
		cluster.TestCurrentClusterInitialFailoverVersion,
	)
}

func (s *WorkflowHandlerSuite) TestExecuteMultiOperation() {
	ctx := context.Background()
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.mockResource.NamespaceCache.EXPECT().
		GetNamespaceID(namespace.Name(s.testNamespace.String())).Return(s.testNamespaceID, nil).AnyTimes()
	s.mockSearchAttributesMapperProvider.EXPECT().
		GetMapper(gomock.Any()).Return(nil, nil).AnyTimes()

	newStartOp := func(op *workflowservice.StartWorkflowExecutionRequest) *workflowservice.ExecuteMultiOperationRequest_Operation {
		return &workflowservice.ExecuteMultiOperationRequest_Operation{
			Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{
				StartWorkflow: op,
			},
		}
	}
	validStartReq := func() *workflowservice.StartWorkflowExecutionRequest {
		return &workflowservice.StartWorkflowExecutionRequest{
			Namespace:    s.testNamespace.String(),
			WorkflowId:   "WORKFLOW_ID",
			WorkflowType: &commonpb.WorkflowType{Name: "workflow-type"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
		}
	}
	newUpdateOp := func(op *workflowservice.UpdateWorkflowExecutionRequest) *workflowservice.ExecuteMultiOperationRequest_Operation {
		return &workflowservice.ExecuteMultiOperationRequest_Operation{
			Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{
				UpdateWorkflow: op,
			},
		}
	}
	validUpdateReq := func() *workflowservice.UpdateWorkflowExecutionRequest {
		return &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         s.testNamespace.String(),
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "WORKFLOW_ID"},
			Request: &updatepb.Request{
				Meta:  &updatepb.Meta{UpdateId: "UPDATE_ID"},
				Input: &updatepb.Input{Name: "NAME"},
			},
		}
	}

	// NOTE: functional tests are testing the happy case

	s.Run("operations list that is not [Start, Update] is invalid", func() {
		// empty list
		resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)

		// 1 item
		resp, err = wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace:  s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{newStartOp(nil)},
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)

		// 3 items
		resp, err = wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				newStartOp(nil), newStartOp(nil), newStartOp(nil),
			},
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)

		// 2 undefined operations
		resp, err = wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				{},
				{},
			},
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)

		// 2 Starts
		resp, err = wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				newStartOp(validStartReq()), newStartOp(validStartReq()),
			},
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)

		// 2 Updates
		resp, err = wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				newUpdateOp(validUpdateReq()), newUpdateOp(validUpdateReq()),
			},
		})

		s.Nil(resp)
		s.Equal(errMultiOpNotStartAndUpdate, err)
	})

	assertMultiOpsErr := func(expectedErrs []error, actual error) {
		s.Equal("Update-with-Start could not be executed.", actual.Error())
		s.EqualValues(expectedErrs, actual.(*serviceerror.MultiOperationExecution).OperationErrors())
	}

	s.Run("operation with different workflow ID as previous operation is invalid", func() {
		updateReq := validUpdateReq()
		updateReq.WorkflowExecution.WorkflowId = "foo"

		resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
			Namespace: s.testNamespace.String(),
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
				newStartOp(validStartReq()),
				newUpdateOp(updateReq),
			},
		})

		s.Nil(resp)
		assertMultiOpsErr([]error{errMultiOpAborted, errMultiOpWorkflowIdInconsistent}, err)
	})

	s.Run("Start operation is validated", func() {
		// expecting the same validation as for standalone Start operation; only testing one here:
		s.Run("requires workflow id", func() {
			startReq := validStartReq()
			startReq.WorkflowId = ""

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(startReq),
					newUpdateOp(validUpdateReq()),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr([]error{workflow.ErrWorkflowIDNotSet, errMultiOpAborted}, err)
		})

		// unique to MultiOperation:
		s.Run("`cron_schedule` is invalid", func() {
			startReq := validStartReq()
			startReq.CronSchedule = "0 */12 * * *"

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(startReq),
					newUpdateOp(validUpdateReq()),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr([]error{errMultiOpStartCronSchedule, errMultiOpAborted}, err)
		})

		// unique to MultiOperation:
		s.Run("`request_eager_execution` is invalid", func() {
			startReq := validStartReq()
			startReq.RequestEagerExecution = true

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(startReq),
					newUpdateOp(validUpdateReq()),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr([]error{errMultiOpEagerWorkflow, errMultiOpAborted}, err)
		})

		// unique to MultiOperation:
		s.Run("`workflow_start_delay` is invalid", func() {
			startReq := validStartReq()
			startReq.WorkflowStartDelay = durationpb.New(1 * time.Second)

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(startReq),
					newUpdateOp(validUpdateReq()),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr([]error{errMultiOpStartDelay, errMultiOpAborted}, err)
		})

		// unique to MultiOperation:
		s.Run("namespace mismatch", func() {
			startReq := validStartReq()
			startReq.Namespace = "other-namespace"

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(startReq),
					newUpdateOp(validUpdateReq()),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr(
				[]error{
					errMultiOpNamespaceMismatch,
					errMultiOpAborted,
				},
				err,
			)
		})
	})

	s.Run("Update operation is validated", func() {
		// expecting the same validation as for standalone Update operation; only testing a few of the validations here
		s.Run("requires workflow id", func() {
			updateReq := validUpdateReq()
			updateReq.Request.Input = nil

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(validStartReq()),
					newUpdateOp(updateReq),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr([]error{errMultiOpAborted, errUpdateInputNotSet}, err)
		})

		// unique to MultiOperation:
		s.Run("namespace mismatch", func() {
			updateReq := validUpdateReq()
			updateReq.Namespace = "other-namespace"

			resp, err := wh.ExecuteMultiOperation(ctx, &workflowservice.ExecuteMultiOperationRequest{
				Namespace: s.testNamespace.String(),
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					newStartOp(validStartReq()),
					newUpdateOp(updateReq),
				},
			})

			s.Nil(resp)
			assertMultiOpsErr(
				[]error{
					errMultiOpAborted,
					errMultiOpNamespaceMismatch,
				},
				err,
			)
		})
	})
}

func (s *WorkflowHandlerSuite) TestShutdownWorker() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"

	expectedMatchingRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()
	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedMatchingRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:       s.testNamespace.String(),
		StickyTaskQueue: stickyTaskQueue,
		Identity:        "worker",
		Reason:          "graceful shutdown",
	})
	if err != nil {
		s.Fail("ShutdownWorker failed:", err)
	}
}

func (s *WorkflowHandlerSuite) TestShutdownWorkerWithEagerPollCancellation() {
	config := s.newConfig()
	config.EnableCancelWorkerPollsOnShutdown = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableMatchingFanOutForPollCancellation = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.NumTaskQueueReadPartitions = dc.GetIntPropertyFnFilteredByTaskQueue(2) // 2 partitions
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"
	taskQueue := "my-task-queue"
	workerInstanceKey := "worker-instance-123"

	// Expect cancellation for 2 task types (workflow, activity); matching fans out to partitions internally.
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *matchingservice.CancelOutstandingWorkerPollsRequest, _ ...any) (*matchingservice.CancelOutstandingWorkerPollsResponse, error) {
			s.Equal(s.testNamespaceID.String(), req.GetNamespaceId())
			partition, err := tqid.PartitionFromProto(req.GetTaskQueue(), req.GetNamespaceId(), req.GetTaskQueueType())
			s.NoError(err)
			s.True(partition.IsRoot(), "should send root partition only")
			s.Equal(workerInstanceKey, req.GetWorkerInstanceKey())
			s.Equal("worker", req.GetWorkerIdentity())
			return &matchingservice.CancelOutstandingWorkerPollsResponse{CancelledCount: 1}, nil
		}).
		Times(2)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	expectedForceUnloadRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}

	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedForceUnloadRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:         s.testNamespace.String(),
		StickyTaskQueue:   stickyTaskQueue,
		Identity:          "worker",
		Reason:            "graceful shutdown",
		WorkerInstanceKey: workerInstanceKey,
		TaskQueue:         taskQueue,
	})
	if err != nil {
		s.Fail("ShutdownWorker with eager poll cancellation failed:", err)
	}
}

func (s *WorkflowHandlerSuite) TestShutdownWorkerDeduplicatesByHost() {
	// When multiple partitions route to the same matching host, only one RPC should be sent per host.
	config := s.newConfig()
	config.EnableCancelWorkerPollsOnShutdown = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableMatchingFanOutForPollCancellation = dc.GetBoolPropertyFnFilteredByNamespace(false)
	config.NumTaskQueueReadPartitions = dc.GetIntPropertyFnFilteredByTaskQueue(4) // 4 partitions
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"
	taskQueue := "my-task-queue"
	workerInstanceKey := "worker-instance-123"

	// Wrap the mock matching client with a Route() that maps partitions to 2 hosts:
	// root (partition 0) and partition 1 -> host-a, partitions 2 and 3 -> host-b.
	routingClient := &routingMatchingClient{
		MockMatchingServiceClient: s.mockMatchingClient,
		routeFn: func(p tqid.Partition) (string, error) {
			if strings.Contains(p.RpcName(), "/2") || strings.Contains(p.RpcName(), "/3") {
				return "host-b", nil
			}
			return "host-a", nil
		},
	}
	wh.matchingClient = routingClient

	// 4 partitions across 2 hosts x 2 task types = 4 RPCs (not 8).
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		Return(&matchingservice.CancelOutstandingWorkerPollsResponse{CancelledCount: 1}, nil).
		Times(4)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	expectedForceUnloadRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}
	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedForceUnloadRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:         s.testNamespace.String(),
		StickyTaskQueue:   stickyTaskQueue,
		Identity:          "worker",
		Reason:            "graceful shutdown",
		WorkerInstanceKey: workerInstanceKey,
		TaskQueue:         taskQueue,
	})
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestShutdownWorkerWithEagerPollCancellationFrontendFanOut() {
	config := s.newConfig()
	config.EnableCancelWorkerPollsOnShutdown = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableMatchingFanOutForPollCancellation = dc.GetBoolPropertyFnFilteredByNamespace(false)
	config.NumTaskQueueReadPartitions = dc.GetIntPropertyFnFilteredByTaskQueue(2) // 2 partitions
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"
	taskQueue := "my-task-queue"
	workerInstanceKey := "worker-instance-123"

	// Frontend fans out: 2 partitions x 2 task types = 4 calls
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		Return(&matchingservice.CancelOutstandingWorkerPollsResponse{CancelledCount: 1}, nil).
		Times(4)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	expectedForceUnloadRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}

	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedForceUnloadRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:         s.testNamespace.String(),
		StickyTaskQueue:   stickyTaskQueue,
		Identity:          "worker",
		Reason:            "graceful shutdown",
		WorkerInstanceKey: workerInstanceKey,
		TaskQueue:         taskQueue,
	})
	s.NoError(err)
}

func (s *WorkflowHandlerSuite) TestShutdownWorkerWithCancellationError() {
	// Verifies graceful degradation: ShutdownWorker succeeds even when poll cancellation fails.
	// This ensures backward compatibility during rolling upgrades.
	config := s.newConfig()
	config.EnableCancelWorkerPollsOnShutdown = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableMatchingFanOutForPollCancellation = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.NumTaskQueueReadPartitions = dc.GetIntPropertyFnFilteredByTaskQueue(1)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"
	taskQueue := "my-task-queue"
	workerInstanceKey := "worker-instance-123"

	// CancelOutstandingWorkerPolls returns an error (simulates old matching node)
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewUnimplemented("method not implemented")).
		Times(2) // 2 task types (workflow, activity)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	expectedForceUnloadRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}

	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedForceUnloadRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	// ShutdownWorker should succeed despite cancellation errors
	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:         s.testNamespace.String(),
		StickyTaskQueue:   stickyTaskQueue,
		Identity:          "worker",
		Reason:            "graceful shutdown",
		WorkerInstanceKey: workerInstanceKey,
		TaskQueue:         taskQueue,
	})
	s.NoError(err, "ShutdownWorker should succeed even when poll cancellation fails")
}

func (s *WorkflowHandlerSuite) TestShutdownWorkerWithPartialCancellationFailure() {
	// Verifies ShutdownWorker succeeds when some cancellation calls succeed and others fail.
	config := s.newConfig()
	config.EnableCancelWorkerPollsOnShutdown = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableMatchingFanOutForPollCancellation = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.NumTaskQueueReadPartitions = dc.GetIntPropertyFnFilteredByTaskQueue(2) // 2 partitions
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	stickyTaskQueue := "sticky-task-queue"
	taskQueue := "my-task-queue"
	workerInstanceKey := "worker-instance-123"

	// Mixed results: some succeed, some fail (2 task types = 2 calls)
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		Return(&matchingservice.CancelOutstandingWorkerPollsResponse{CancelledCount: 1}, nil).
		Times(1)
	s.mockMatchingClient.EXPECT().CancelOutstandingWorkerPolls(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewUnavailable("temporary error")).
		Times(1)

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	expectedForceUnloadRequest := &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: s.testNamespaceID.String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     stickyTaskQueue,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	}

	s.mockMatchingClient.EXPECT().ForceUnloadTaskQueuePartition(gomock.Any(), gomock.Eq(expectedForceUnloadRequest)).Return(&matchingservice.ForceUnloadTaskQueuePartitionResponse{}, nil)

	// ShutdownWorker should succeed despite partial failures
	_, err := wh.ShutdownWorker(ctx, &workflowservice.ShutdownWorkerRequest{
		Namespace:         s.testNamespace.String(),
		StickyTaskQueue:   stickyTaskQueue,
		Identity:          "worker",
		Reason:            "graceful shutdown",
		WorkerInstanceKey: workerInstanceKey,
		TaskQueue:         taskQueue,
	})
	s.NoError(err, "ShutdownWorker should succeed even with partial cancellation failures")
}

func (s *WorkflowHandlerSuite) TestPatchSchedule_TriggerImmediatelyScheduledTime() {
	config := s.newConfig()
	config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
	config.EnableCHASMSchedulerCreation = dc.GetBoolPropertyFnFilteredByNamespace(false)
	config.EnableCHASMSchedulerRouting = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	scheduleID := "test-schedule-id"
	requestID := "test-request-id"

	s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).AnyTimes()

	testCases := []struct {
		name                    string
		setupTrigger            func() *schedulepb.TriggerImmediatelyRequest
		expectScheduledTimeSet  bool
		expectHistoryClientCall bool
	}{
		{
			name: "trigger with nil ScheduledTime should get timestamp set",
			setupTrigger: func() *schedulepb.TriggerImmediatelyRequest {
				return &schedulepb.TriggerImmediatelyRequest{
					OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
					ScheduledTime: nil,
				}
			},
			expectScheduledTimeSet:  true,
			expectHistoryClientCall: true,
		},
		{
			name: "trigger with existing ScheduledTime should not be modified",
			setupTrigger: func() *schedulepb.TriggerImmediatelyRequest {
				existingTime := timestamppb.New(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC))
				return &schedulepb.TriggerImmediatelyRequest{
					OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
					ScheduledTime: existingTime,
				}
			},
			expectScheduledTimeSet:  false, // Should not modify existing time
			expectHistoryClientCall: true,
		},
		{
			name: "no trigger should not call history client",
			setupTrigger: func() *schedulepb.TriggerImmediatelyRequest {
				return nil
			},
			expectScheduledTimeSet:  false,
			expectHistoryClientCall: true, // Will still call but without trigger
		},
	}

	for _, tt := range testCases {
		s.Run(tt.name, func() {
			trigger := tt.setupTrigger()

			patch := &schedulepb.SchedulePatch{}
			if trigger != nil {
				patch.TriggerImmediately = trigger
			}

			request := &workflowservice.PatchScheduleRequest{
				Namespace:  s.testNamespace.String(),
				ScheduleId: scheduleID,
				RequestId:  requestID,
				Patch:      patch,
				Identity:   "test-identity",
			}

			// Capture the original ScheduledTime if it exists
			var originalScheduledTime *timestamppb.Timestamp
			if trigger != nil {
				originalScheduledTime = trigger.ScheduledTime
			}

			if tt.expectHistoryClientCall {
				s.mockHistoryClient.EXPECT().SignalWorkflowExecution(
					gomock.Any(),
					gomock.Any(),
				).Return(&historyservice.SignalWorkflowExecutionResponse{}, nil).Times(1)
			}

			beforeCall := time.Now()
			resp, err := wh.PatchSchedule(ctx, request)
			afterCall := time.Now()

			s.NoError(err)
			s.NotNil(resp)

			if trigger != nil {
				if tt.expectScheduledTimeSet {
					// Verify that ScheduledTime was set and is recent
					s.NotNil(trigger.ScheduledTime, "ScheduledTime should have been set")
					s.Nil(originalScheduledTime, "Original ScheduledTime should have been nil")

					scheduledTime := trigger.ScheduledTime.AsTime()
					s.True(scheduledTime.After(beforeCall) || scheduledTime.Equal(beforeCall),
						"ScheduledTime should be at or after the call start time")
					s.True(scheduledTime.Before(afterCall) || scheduledTime.Equal(afterCall),
						"ScheduledTime should be at or before the call end time")
				} else {
					// Verify that existing ScheduledTime was not modified
					if originalScheduledTime != nil {
						s.Equal(originalScheduledTime.AsTime(), trigger.ScheduledTime.AsTime(),
							"Existing ScheduledTime should not have been modified")
					}
				}
			}
		})
	}
}

func (s *WorkflowHandlerSuite) TestPatchSchedule_ValidationAndErrors() {
	config := s.newConfig()
	config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	s.Run("nil request should return error", func() {
		resp, err := wh.PatchSchedule(ctx, nil)
		s.Nil(resp)
		s.Equal(errRequestNotSet, err)
	})

	s.Run("nil patch should return error", func() {
		request := &workflowservice.PatchScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			Patch:      nil,
		}

		resp, err := wh.PatchSchedule(ctx, request)
		s.Nil(resp)
		var invalidArgErr *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgErr)
	})

	s.Run("schedules disabled should return error", func() {
		disabledConfig := s.newConfig()
		disabledConfig.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(false)
		disabledWh := s.getWorkflowHandler(disabledConfig)

		request := &workflowservice.PatchScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			Patch:      &schedulepb.SchedulePatch{},
		}

		resp, err := disabledWh.PatchSchedule(ctx, request)
		s.Nil(resp)
		s.Equal(errSchedulesNotAllowed, err)
	})

	s.Run("request ID too long should return error", func() {
		longRequestID := strings.Repeat("a", common.ScheduleNotesSizeLimit+1)
		request := &workflowservice.PatchScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			RequestId:  longRequestID,
			Patch:      &schedulepb.SchedulePatch{},
		}

		resp, err := wh.PatchSchedule(ctx, request)
		s.Nil(resp)
		s.Equal(errRequestIDTooLong, err)
	})

	s.Run("invalid namespace should return error", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(namespace.Name("invalid-namespace"))).Return(namespace.ID(""), errors.New("namespace not found")).Times(1)

		request := &workflowservice.PatchScheduleRequest{
			Namespace:  "invalid-namespace",
			ScheduleId: "test-schedule",
			Patch:      &schedulepb.SchedulePatch{},
		}

		resp, err := wh.PatchSchedule(ctx, request)
		s.Nil(resp)
		s.Error(err)
	})
}

// maxProtoDurationSeconds is the largest seconds value a google.protobuf.Duration may
// carry (10000 years). Anything beyond it fails durationpb's CheckValid.
const maxProtoDurationSeconds = int64(315576000000)

func TestValidateActivityFailureNextRetryDelays(t *testing.T) {
	applicationFailure := func(delay *durationpb.Duration, cause *failurepb.Failure) *failurepb.Failure {
		return &failurepb.Failure{
			Cause: cause,
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NextRetryDelay: delay},
			},
		}
	}

	testCases := []struct {
		name    string
		failure *failurepb.Failure
		wantErr bool
	}{
		{name: "nil failure"},
		{name: "nil retry delay", failure: applicationFailure(nil, nil)},
		{name: "zero retry delay", failure: applicationFailure(durationpb.New(0), nil)},
		{name: "negative retry delay", failure: applicationFailure(durationpb.New(-time.Second), nil)},
		{
			name:    "maximum duration",
			failure: applicationFailure(&durationpb.Duration{Seconds: maxProtoDurationSeconds}, nil),
		},
		{
			name:    "minimum duration",
			failure: applicationFailure(&durationpb.Duration{Seconds: -maxProtoDurationSeconds}, nil),
		},
		{
			name:    "mismatched positive seconds",
			failure: applicationFailure(&durationpb.Duration{Seconds: 1, Nanos: -1}, nil),
			wantErr: true,
		},
		{
			name:    "mismatched negative seconds",
			failure: applicationFailure(&durationpb.Duration{Seconds: -1, Nanos: 1}, nil),
			wantErr: true,
		},
		{
			name:    "nanos above range",
			failure: applicationFailure(&durationpb.Duration{Nanos: 1000000000}, nil),
			wantErr: true,
		},
		{
			name:    "nanos below range",
			failure: applicationFailure(&durationpb.Duration{Nanos: -1000000000}, nil),
			wantErr: true,
		},
		{
			name:    "seconds above range",
			failure: applicationFailure(&durationpb.Duration{Seconds: maxProtoDurationSeconds + 1}, nil),
			wantErr: true,
		},
		{
			name:    "seconds below range",
			failure: applicationFailure(&durationpb.Duration{Seconds: -maxProtoDurationSeconds - 1}, nil),
			wantErr: true,
		},
		{
			name: "invalid nested retry delay",
			failure: applicationFailure(nil, &failurepb.Failure{
				FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
					TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{},
				},
				Cause: applicationFailure(&durationpb.Duration{Seconds: 1, Nanos: -1}, nil),
			}),
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateActivityFailureNextRetryDelays(tc.failure)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}

			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, "NextRetryDelay is not a valid duration")
		})
	}
}

// newScheduleSpecHandler builds the minimum WorkflowHandler that canonicalizeScheduleSpec
// needs: a config, a spec builder, and a logger for the non-enforcing path. configure is
// nil to exercise the shipped dynamic config defaults.
func TestCanonicalizeScheduleSpec_ExcludeCalendarValidation(t *testing.T) {
	testCases := []struct {
		name        string
		cal         *schedulepb.StructuredCalendarSpec
		errContains string
	}{
		{name: "valid", cal: &schedulepb.StructuredCalendarSpec{
			Hour:  []*schedulepb.Range{{Start: 9, End: 17}},
			Year:  []*schedulepb.Range{{Start: 2030, End: 2040, Step: 2}},
			Month: []*schedulepb.Range{{Start: 1, End: 12}},
		}},
		{name: "year boundaries", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: 2000, End: 2100}}}},
		{name: "year end too large", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: 2000, End: math.MaxInt32}}}, errContains: "Year End"},
		{name: "year start too small", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: math.MinInt32}}}, errContains: "Year Start"},
		{name: "year negative step", cal: &schedulepb.StructuredCalendarSpec{Year: []*schedulepb.Range{{Start: 2000, End: 2001, Step: -1}}}, errContains: "Year has invalid Step"},
		{name: "second negative", cal: &schedulepb.StructuredCalendarSpec{Second: []*schedulepb.Range{{Start: -1}}}, errContains: "Second Start"},
		{name: "second negative step", cal: &schedulepb.StructuredCalendarSpec{Second: []*schedulepb.Range{{End: 10, Step: -1}}}, errContains: "Second has invalid Step"},
		{name: "minute huge range", cal: &schedulepb.StructuredCalendarSpec{Minute: []*schedulepb.Range{{End: math.MaxInt32}}}, errContains: "Minute End"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schedule := &schedulepb.Schedule{Spec: &schedulepb.ScheduleSpec{
				Interval:                  []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
				ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{tc.cal},
			}}
			err := newScheduleSpecHandler(nil).canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			if tc.errContains == "" {
				require.NoError(t, err)
				return
			}
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, "exclude calendar 0")
			require.ErrorContains(t, err, tc.errContains)
		})
	}
}

func newScheduleSpecHandler(configure func(*Config)) *WorkflowHandler {
	config := NewConfig(dc.NewNoopCollection(), numHistoryShards)
	if configure != nil {
		configure(config)
	}
	return &WorkflowHandler{
		config:              config,
		throttledLogger:     log.NewNoopLogger(),
		scheduleSpecBuilder: scheduler.NewSpecBuilder(func() int { return 0 }, func() int { return 0 }),
	}
}

// Regression test for SCH-057. Malformed interval/phase duration protobufs (mismatched
// seconds/nanos signs, nanos outside the protobuf range, seconds outside the protobuf
// range) normalize to Go durations that satisfy the semantic interval checks, so schedule
// intake used to accept them and persist the invalid wire form verbatim.
func TestCanonicalizeScheduleSpec_IntervalDurationValidation(t *testing.T) {
	testCases := []struct {
		name        string
		interval    *durationpb.Duration
		phase       *durationpb.Duration
		errContains string
	}{
		// Valid boundary values: these must keep working, and must not be capped or
		// otherwise rewritten by the validation.
		{
			name:     "minimum valid interval",
			interval: &durationpb.Duration{Seconds: 1},
		},
		{
			name:     "maximum valid nanos",
			interval: &durationpb.Duration{Seconds: 1, Nanos: 999999999},
		},
		{
			name:     "valid interval and phase",
			interval: durationpb.New(time.Hour),
			phase:    durationpb.New(30 * time.Minute),
		},
		{
			name:     "maximum protobuf seconds",
			interval: &durationpb.Duration{Seconds: maxProtoDurationSeconds},
		},
		{
			name:     "zero phase is valid",
			interval: durationpb.New(time.Hour),
			phase:    &durationpb.Duration{},
		},

		// Malformed protobuf wire values.
		{
			name:        "interval with mismatched signs",
			interval:    &durationpb.Duration{Seconds: 2, Nanos: -1},
			errContains: "interval is not a valid duration",
		},
		{
			name:        "interval with nanos at 1e9",
			interval:    &durationpb.Duration{Nanos: 1000000000},
			errContains: "interval is not a valid duration",
		},
		{
			name:        "interval with seconds above the protobuf range",
			interval:    &durationpb.Duration{Seconds: maxProtoDurationSeconds + 1},
			errContains: "interval is not a valid duration",
		},
		{
			name:        "interval with seconds below the protobuf range",
			interval:    &durationpb.Duration{Seconds: -maxProtoDurationSeconds - 1},
			errContains: "interval is not a valid duration",
		},
		{
			name:        "phase with nanos at 1e9",
			interval:    &durationpb.Duration{Seconds: 2},
			phase:       &durationpb.Duration{Nanos: 1000000000},
			errContains: "phase is not a valid duration",
		},
		{
			name:        "phase with mismatched signs",
			interval:    durationpb.New(10 * time.Second),
			phase:       &durationpb.Duration{Seconds: 1, Nanos: -1},
			errContains: "phase is not a valid duration",
		},
		{
			name:        "phase with nanos at -1e9",
			interval:    durationpb.New(10 * time.Second),
			phase:       &durationpb.Duration{Nanos: -1000000000},
			errContains: "phase is not a valid duration",
		},

		// Controls: well-formed protobufs that violate the pre-existing semantic checks
		// must still be rejected with the pre-existing messages.
		{
			name:        "normalized interval below the minimum",
			interval:    &durationpb.Duration{Nanos: 500000000},
			errContains: "interval is too small",
		},
		{
			name:        "negative phase",
			interval:    durationpb.New(10 * time.Second),
			phase:       &durationpb.Duration{Seconds: -1},
			errContains: "phase is negative",
		},
		{
			name:        "phase not less than interval",
			interval:    durationpb.New(10 * time.Second),
			phase:       durationpb.New(10 * time.Second),
			errContains: "phase cannot be greater than Interval",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wh := newScheduleSpecHandler(nil)
			schedule := &schedulepb.Schedule{
				Spec: &schedulepb.ScheduleSpec{
					Interval: []*schedulepb.IntervalSpec{{
						Interval: tc.interval,
						Phase:    tc.phase,
					}},
				},
			}

			err := wh.canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			if tc.errContains == "" {
				require.NoError(t, err)
				return
			}
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.Contains(t, err.Error(), tc.errContains)
		})
	}
}

// The duration validation is enforced by default, but operators can disable it for a
// namespace with frontend.disabledScheduleValidations. When disabled, a malformed duration
// is logged and allowed through, and the spec still compiles on its normalized value.
func TestCanonicalizeScheduleSpec_DurationValidationKillSwitch(t *testing.T) {
	testCases := []struct {
		name string
		// configure is nil when the case exercises the shipped default.
		configure   func(*Config)
		errContains string
	}{
		{
			name:        "enforced by default",
			errContains: "interval is not a valid duration",
		},
		{
			name: "unrelated validation disabled",
			configure: func(c *Config) {
				c.DisabledScheduleValidations = dc.GetTypedPropertyFnFilteredByNamespace(
					[]string{scheduleValidationVersioningOverride},
				)
			},
			errContains: "interval is not a valid duration",
		},
		{
			name: "duration validation disabled",
			configure: func(c *Config) {
				c.DisabledScheduleValidations = func(namespace string) []string {
					require.Equal(t, "test-namespace", namespace)
					return []string{"Scheduler-Duration"}
				}
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wh := newScheduleSpecHandler(tc.configure)

			schedule := &schedulepb.Schedule{
				Spec: &schedulepb.ScheduleSpec{
					Interval: []*schedulepb.IntervalSpec{{
						Interval: &durationpb.Duration{Seconds: 2, Nanos: -1},
					}},
				},
			}

			err := wh.canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			if tc.errContains != "" {
				var invalidArgument *serviceerror.InvalidArgument
				require.ErrorAs(t, err, &invalidArgument)
				require.Contains(t, err.Error(), tc.errContains)
				return
			}
			require.NoError(t, err)
			// Canonicalization still ran, on the malformed duration's normalized value.
			require.Equal(t, 2*time.Second-time.Nanosecond,
				schedule.GetSpec().GetInterval()[0].GetInterval().AsDuration())
		})
	}
}

func TestValidateScheduleTimestamps(t *testing.T) {
	for _, tc := range []struct {
		name      string
		spec      *schedulepb.ScheduleSpec
		errString string
	}{
		{
			name: "start time",
			spec: &schedulepb.ScheduleSpec{
				StartTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
			},
			errString: "start time is not a valid timestamp",
		},
		{
			name: "end time",
			spec: &schedulepb.ScheduleSpec{
				EndTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
			},
			errString: "end time is not a valid timestamp",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, validateScheduleTimestamps(tc.spec), tc.errString)
		})
	}
}

func TestValidateScheduleMatchingTimesTimestamps(t *testing.T) {
	for _, tc := range []struct {
		name      string
		request   *workflowservice.ListScheduleMatchingTimesRequest
		errString string
	}{
		{
			name: "invalid start time",
			request: &workflowservice.ListScheduleMatchingTimesRequest{
				StartTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
				EndTime:   timestamppb.Now(),
			},
			errString: "start time is not a valid timestamp",
		},
		{
			name: "invalid end time",
			request: &workflowservice.ListScheduleMatchingTimesRequest{
				StartTime: timestamppb.Now(),
				EndTime:   &timestamppb.Timestamp{Nanos: 1_000_000_000},
			},
			errString: "end time is not a valid timestamp",
		},
		{
			name:    "missing range",
			request: &workflowservice.ListScheduleMatchingTimesRequest{},
		},
		{
			name: "epoch range",
			request: &workflowservice.ListScheduleMatchingTimesRequest{
				StartTime: &timestamppb.Timestamp{},
				EndTime:   &timestamppb.Timestamp{},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wh := newScheduleSpecHandler(nil)
			err := wh.validateScheduleMatchingTimesTimestamps(tc.request)
			if tc.errString == "" {
				require.NoError(t, err)
				return
			}

			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, tc.errString)
		})
	}
}

func TestScheduleValidationKillSwitches(t *testing.T) {
	testCases := []struct {
		name       string
		validation string
		errString  string
		schedule   func() *schedulepb.Schedule
		validate   func(*WorkflowHandler, *schedulepb.Schedule) error
		assertOK   func(*testing.T, *schedulepb.Schedule)
	}{
		{
			name:       "timestamp",
			validation: scheduleValidationTimestamp,
			errString:  "start time is not a valid timestamp",
			schedule: func() *schedulepb.Schedule {
				return &schedulepb.Schedule{Spec: &schedulepb.ScheduleSpec{
					StartTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
					EndTime:   &timestamppb.Timestamp{Seconds: 3600, Nanos: 1_000_000_000},
				}}
			},
			validate: func(wh *WorkflowHandler, schedule *schedulepb.Schedule) error {
				return wh.canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			},
			assertOK: func(t *testing.T, schedule *schedulepb.Schedule) {
				require.Equal(t, time.Unix(1, 0).UTC(), schedule.GetSpec().GetStartTime().AsTime())
				require.Equal(t, time.Unix(3601, 0).UTC(), schedule.GetSpec().GetEndTime().AsTime())
			},
		},
		{
			name:       "remaining actions",
			validation: scheduleValidationRemainingActions,
			errString:  "remaining actions cannot be negative",
			schedule: func() *schedulepb.Schedule {
				return &schedulepb.Schedule{State: &schedulepb.ScheduleState{RemainingActions: -1}}
			},
			validate: func(wh *WorkflowHandler, schedule *schedulepb.Schedule) error {
				return wh.canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			},
		},
		{
			name:       "overlap policy",
			validation: scheduleValidationOverlapPolicy,
			errString:  "unsupported overlap policy",
			schedule: func() *schedulepb.Schedule {
				return &schedulepb.Schedule{Policies: &schedulepb.SchedulePolicies{
					OverlapPolicy: enumspb.ScheduleOverlapPolicy(99),
				}}
			},
			validate: func(wh *WorkflowHandler, schedule *schedulepb.Schedule) error {
				return wh.validateScheduleOverlapPolicies(schedule, nil, "test-namespace")
			},
		},
		{
			// Out of range but cheap to compile, so it's safe when the validation is disabled.
			name:       "exclude calendar",
			validation: scheduleValidationExcludeCalendar,
			errString:  "exclude calendar 0",
			schedule: func() *schedulepb.Schedule {
				return &schedulepb.Schedule{Spec: &schedulepb.ScheduleSpec{
					ExcludeStructuredCalendar: []*schedulepb.StructuredCalendarSpec{{Year: []*schedulepb.Range{{Start: 1999}}}},
				}}
			},
			validate: func(wh *WorkflowHandler, schedule *schedulepb.Schedule) error {
				return wh.canonicalizeScheduleSpec(schedule, "test-namespace", "test-schedule")
			},
		},
	}

	for _, validation := range testCases {
		for _, toggle := range []struct {
			name      string
			disabled  []string
			wantError bool
		}{
			{name: "enforced by default", wantError: true},
			{name: "unrelated validation disabled", disabled: []string{scheduleValidationScheduleDuration}, wantError: true},
			{name: "validation disabled", disabled: []string{validation.validation}},
		} {
			t.Run(validation.name+"/"+toggle.name, func(t *testing.T) {
				wh := newScheduleSpecHandler(func(c *Config) {
					if toggle.disabled != nil {
						c.DisabledScheduleValidations = dc.GetTypedPropertyFnFilteredByNamespace(toggle.disabled)
					}
				})
				schedule := validation.schedule()
				err := validation.validate(wh, schedule)
				if toggle.wantError {
					var invalidArgument *serviceerror.InvalidArgument
					require.ErrorAs(t, err, &invalidArgument)
					require.ErrorContains(t, err, validation.errString)
					return
				}
				require.NoError(t, err)
				if validation.assertOK != nil {
					validation.assertOK(t, schedule)
				}
			})
		}
	}
}

// Regression test for SCH-057: CreateSchedule and UpdateSchedule must reject malformed
// interval duration protobufs with InvalidArgument before either the V1 or the CHASM
// backend is invoked.
func (s *WorkflowHandlerSuite) TestCreateUpdateSchedule_RejectsMalformedIntervalDuration() {
	config := s.newConfig()
	config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	// Mismatched seconds/nanos signs normalize to ~2s, and nanos=1e9 normalizes to 1s,
	// so both satisfy the semantic interval/phase checks while being invalid on the wire.
	malformedSchedule := func() *schedulepb.Schedule {
		return &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: &durationpb.Duration{Seconds: 2, Nanos: -1},
					Phase:    &durationpb.Duration{Nanos: 1000000000},
				}},
			},
		}
	}

	// No backend call is expected: the scheduler (CHASM) client is nil in this suite and
	// the history client mock has no expectations registered, so reaching either backend
	// fails the test.
	s.Run("CreateSchedule", func() {
		resp, err := wh.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			Schedule:   malformedSchedule(),
			RequestId:  uuid.NewString(),
			Identity:   "test-identity",
		})
		s.Nil(resp)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.Contains(err.Error(), "not a valid duration")
	})

	s.Run("UpdateSchedule", func() {
		resp, err := wh.UpdateSchedule(ctx, &workflowservice.UpdateScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			Schedule:   malformedSchedule(),
			RequestId:  uuid.NewString(),
			Identity:   "test-identity",
		})
		s.Nil(resp)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.Contains(err.Error(), "not a valid duration")
	})
}

func (s *WorkflowHandlerSuite) TestScheduleValidation() {
	config := s.newConfig()
	config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()
	create := func(schedule *schedulepb.Schedule, initialPatch *schedulepb.SchedulePatch) error {
		_, err := wh.CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
			Namespace:    s.testNamespace.String(),
			ScheduleId:   "test-schedule",
			RequestId:    uuid.NewString(),
			Schedule:     schedule,
			InitialPatch: initialPatch,
		})
		return err
	}
	update := func(schedule *schedulepb.Schedule) error {
		_, err := wh.UpdateSchedule(ctx, &workflowservice.UpdateScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
			RequestId:  uuid.NewString(),
			Schedule:   schedule,
		})
		return err
	}
	assertInvalidArgument := func(err error, want string) {
		s.T().Helper()
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, want)
	}

	invalidPolicy := enumspb.ScheduleOverlapPolicy(99)
	malformedTimestamp := func() *schedulepb.Schedule {
		return &schedulepb.Schedule{Spec: &schedulepb.ScheduleSpec{
			StartTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
			EndTime:   &timestamppb.Timestamp{Seconds: 3600, Nanos: 1_000_000_000},
		}}
	}
	negativeRemainingActions := func() *schedulepb.Schedule {
		return &schedulepb.Schedule{State: &schedulepb.ScheduleState{RemainingActions: -1}}
	}
	invalidSchedulePolicy := func() *schedulepb.Schedule {
		return &schedulepb.Schedule{Policies: &schedulepb.SchedulePolicies{OverlapPolicy: invalidPolicy}}
	}
	invalidBackfillPolicy := func() *schedulepb.SchedulePatch {
		return &schedulepb.SchedulePatch{BackfillRequest: []*schedulepb.BackfillRequest{{
			OverlapPolicy: invalidPolicy,
		}}}
	}
	invalidBackfillTimestamp := func() *schedulepb.SchedulePatch {
		return &schedulepb.SchedulePatch{BackfillRequest: []*schedulepb.BackfillRequest{{
			StartTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
		}}}
	}
	invalidTriggerTimestamp := func() *schedulepb.SchedulePatch {
		return &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{
			ScheduledTime: &timestamppb.Timestamp{Nanos: 1_000_000_000},
		}}
	}

	// No backend call is expected: every case is rejected before either schedule backend is selected.
	for _, tc := range []struct {
		name      string
		errString string
		invoke    func() error
	}{
		{
			name:      "CreateSchedule timestamp",
			errString: "start time is not a valid timestamp",
			invoke:    func() error { return create(malformedTimestamp(), nil) },
		},
		{
			name:      "UpdateSchedule timestamp",
			errString: "start time is not a valid timestamp",
			invoke:    func() error { return update(malformedTimestamp()) },
		},
		{
			name:      "CreateSchedule remaining actions",
			errString: "remaining actions cannot be negative",
			invoke:    func() error { return create(negativeRemainingActions(), nil) },
		},
		{
			name:      "UpdateSchedule remaining actions",
			errString: "remaining actions cannot be negative",
			invoke:    func() error { return update(negativeRemainingActions()) },
		},
		{
			name:      "CreateSchedule schedule policy",
			errString: "unsupported overlap policy",
			invoke:    func() error { return create(invalidSchedulePolicy(), nil) },
		},
		{
			name:      "CreateSchedule initial patch",
			errString: "unsupported overlap policy",
			invoke:    func() error { return create(&schedulepb.Schedule{}, invalidBackfillPolicy()) },
		},
		{
			name:      "CreateSchedule initial patch timestamp",
			errString: "backfill request 0 start time is not a valid timestamp",
			invoke:    func() error { return create(&schedulepb.Schedule{}, invalidBackfillTimestamp()) },
		},
		{
			name:      "UpdateSchedule policy",
			errString: "unsupported overlap policy",
			invoke:    func() error { return update(invalidSchedulePolicy()) },
		},
		{
			name:      "PatchSchedule trigger",
			errString: "unsupported overlap policy",
			invoke: func() error {
				_, err := wh.PatchSchedule(ctx, &workflowservice.PatchScheduleRequest{
					Namespace:  s.testNamespace.String(),
					ScheduleId: "test-schedule",
					Patch: &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{
						OverlapPolicy: invalidPolicy,
					}},
				})
				return err
			},
		},
		{
			name:      "PatchSchedule trigger timestamp",
			errString: "trigger immediately request scheduled time is not a valid timestamp",
			invoke: func() error {
				_, err := wh.PatchSchedule(ctx, &workflowservice.PatchScheduleRequest{
					Namespace:  s.testNamespace.String(),
					ScheduleId: "test-schedule",
					Patch:      invalidTriggerTimestamp(),
				})
				return err
			},
		},
		{
			name:      "PatchSchedule backfill",
			errString: "unsupported overlap policy",
			invoke: func() error {
				_, err := wh.PatchSchedule(ctx, &workflowservice.PatchScheduleRequest{
					Namespace:  s.testNamespace.String(),
					ScheduleId: "test-schedule",
					Patch:      invalidBackfillPolicy(),
				})
				return err
			},
		},
		{
			name:      "PatchSchedule backfill timestamp",
			errString: "backfill request 0 start time is not a valid timestamp",
			invoke: func() error {
				_, err := wh.PatchSchedule(ctx, &workflowservice.PatchScheduleRequest{
					Namespace:  s.testNamespace.String(),
					ScheduleId: "test-schedule",
					Patch:      invalidBackfillTimestamp(),
				})
				return err
			},
		},
	} {
		s.Run(tc.name, func() {
			assertInvalidArgument(tc.invoke(), tc.errString)
		})
	}
}

func (s *WorkflowHandlerSuite) TestUpdateSchedule_ValidationAndErrors() {
	config := s.newConfig()
	config.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	ctx := context.Background()

	// Note: a nil request is only reachable from direct in-process callers. Standard
	// gRPC transport always decodes into a non-nil (possibly empty) request message.
	s.Run("nil request should return error", func() {
		resp, err := wh.UpdateSchedule(ctx, nil)
		s.Nil(resp)
		s.Equal(errRequestNotSet, err)
	})

	s.Run("schedules disabled should return error", func() {
		disabledConfig := s.newConfig()
		disabledConfig.EnableSchedules = dc.GetBoolPropertyFnFilteredByNamespace(false)
		disabledWh := s.getWorkflowHandler(disabledConfig)

		request := &workflowservice.UpdateScheduleRequest{
			Namespace:  s.testNamespace.String(),
			ScheduleId: "test-schedule",
		}

		resp, err := disabledWh.UpdateSchedule(ctx, request)
		s.Nil(resp)
		s.Equal(errSchedulesNotAllowed, err)
	})
}

func (s *WorkflowHandlerSuite) TestUpdateTaskQueueConfig_Validation() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	s.Run("rate limit on workflow task queue should return error", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).Times(1)

		request := &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace:     s.testNamespace.String(),
			TaskQueue:     "test-task-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{},
			},
		}

		resp, err := wh.UpdateTaskQueueConfig(s.T().Context(), request)
		s.Nil(resp)
		s.EqualError(err, "Setting rate limit on workflow task queues is not allowed.")
	})

	s.Run("fairness key rate limit on workflow task queue should return error", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).Times(1)

		request := &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace:     s.testNamespace.String(),
			TaskQueue:     "test-task-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			UpdateFairnessKeyRateLimitDefault: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{},
			},
		}

		resp, err := wh.UpdateTaskQueueConfig(s.T().Context(), request)
		s.Nil(resp)
		s.EqualError(err, "Setting fairness key rate limit on workflow task queues is not allowed.")
	})

	s.Run("fairness weight override on workflow task queue should return success", func() {
		s.mockNamespaceCache.EXPECT().GetNamespaceID(gomock.Eq(s.testNamespace)).Return(s.testNamespaceID, nil).Times(1)
		s.mockMatchingClient.EXPECT().UpdateTaskQueueConfig(gomock.Any(), gomock.Any()).Return(
			&matchingservice.UpdateTaskQueueConfigResponse{
				UpdatedTaskqueueConfig: &taskqueuepb.TaskQueueConfig{},
			}, nil).Times(1)

		request := &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace:     s.testNamespace.String(),
			TaskQueue:     "test-task-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			SetFairnessWeightOverrides: map[string]float32{
				"key1": 1.5,
				"key2": 2.0,
			},
		}

		resp, err := wh.UpdateTaskQueueConfig(s.T().Context(), request)
		s.NoError(err)
		s.NotNil(resp)
	})
}

func (s *WorkflowHandlerSuite) TestUpdateWorkflowExecutionOptions_Priority() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	request := &workflowservice.UpdateWorkflowExecutionOptionsRequest{
		Namespace: s.testNamespace.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      "run-id",
		},
		WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
			Priority: &commonpb.Priority{PriorityKey: -1},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	}

	_, err := wh.UpdateWorkflowExecutionOptions(context.Background(), request)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "priority key can't be negative")
	// NOTE: only testing a single validation scenario here; the priority validation has its own unit tests
}

// TestUpdateWorkflowExecutionOptions_TimeSkipping_DCDisabled verifies that when the DC gate is
// off, UpdateWorkflowExecutionOptions rejects a request containing a TimeSkippingConfig.
func (s *WorkflowHandlerSuite) TestUpdateWorkflowExecutionOptions_TimeSkipping_DCDisabled() {
	config := s.newConfig()
	config.WorkflowTimeSkippingEnabled = dc.GetBoolPropertyFnFilteredByNamespace(false)
	wh := s.getWorkflowHandler(config)

	_, err := wh.UpdateWorkflowExecutionOptions(context.Background(), &workflowservice.UpdateWorkflowExecutionOptionsRequest{
		Namespace: s.testNamespace.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      "run-id",
		},
		WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
			TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
	})
	var permissionDenied *serviceerror.PermissionDenied
	s.ErrorAs(err, &permissionDenied)
	s.ErrorContains(err, errWorkflowTimeSkippingNotEnabled.Error())
}

func (s *WorkflowHandlerSuite) TestPrepareUpdateWorkflowRequest_ValidatesCompletionCallbacks() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)
	linkCfg := test.NewLinksValidatorConfig()
	linkCfg.MaxLinksPerRequest = dc.GetIntPropertyFnFilteredByNamespace(1)
	wh.linkValidator = test.NewLinksValidator(s.T(), linkCfg)
	newRequest := func(callbacks []*commonpb.Callback) *workflowservice.UpdateWorkflowExecutionRequest {
		return &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         s.testNamespace.String(),
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: testWorkflowID},
			Request: &updatepb.Request{
				Meta:                &updatepb.Meta{UpdateId: "update-id"},
				Input:               &updatepb.Input{Name: "update-name"},
				RequestId:           "request-id",
				CompletionCallbacks: callbacks,
			},
		}
	}

	s.Run("invalid callback", func() {
		err := wh.prepareUpdateWorkflowRequest(
			context.Background(),
			s.testNamespace,
			newRequest([]*commonpb.Callback{{}}),
		)

		var unimplemented *serviceerror.Unimplemented
		s.ErrorAs(err, &unimplemented)
		s.ErrorContains(err, "unknown callback variant")
	})

	s.Run("normalizes callback headers", func() {
		request := newRequest([]*commonpb.Callback{{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{
					Url:    "http://localhost/callback",
					Header: map[string]string{"X-Request-ID": "value"},
				},
			},
		}})

		err := wh.prepareUpdateWorkflowRequest(context.Background(), s.testNamespace, request)

		s.NoError(err)
		s.Equal(map[string]string{"x-request-id": "value"}, request.GetRequest().GetCompletionCallbacks()[0].GetNexus().GetHeader())
	})

	s.Run("deduplicates links from Nexus callbacks", func() {
		callbackLink := &commonpb.Link{
			Variant: &commonpb.Link_BatchJob_{
				BatchJob: &commonpb.Link_BatchJob{JobId: "job-id"},
			},
		}
		request := newRequest([]*commonpb.Callback{{
			Variant: nexusCallbackVariant(),
			Links:   []*commonpb.Link{callbackLink},
		}})
		request.Request.Links = []*commonpb.Link{common.CloneProto(callbackLink)}

		err := wh.prepareUpdateWorkflowRequest(context.Background(), s.testNamespace, request)

		s.NoError(err)
		s.Empty(request.GetRequest().GetLinks())
	})

	s.Run("rejects invalid callback links", func() {
		err := wh.prepareUpdateWorkflowRequest(
			context.Background(),
			s.testNamespace,
			newRequest([]*commonpb.Callback{{
				Variant: nexusCallbackVariant(),
				Links: []*commonpb.Link{{
					Variant: &commonpb.Link_BatchJob_{
						BatchJob: &commonpb.Link_BatchJob{},
					},
				}},
			}}),
		)

		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "batch job link must not have an empty job ID")
	})

	s.Run("rejects too many combined links", func() {
		request := newRequest([]*commonpb.Callback{{
			Variant: nexusCallbackVariant(),
			Links: []*commonpb.Link{{
				Variant: &commonpb.Link_BatchJob_{
					BatchJob: &commonpb.Link_BatchJob{JobId: "callback-job"},
				},
			}},
		}})
		request.Request.Links = []*commonpb.Link{{
			Variant: &commonpb.Link_BatchJob_{
				BatchJob: &commonpb.Link_BatchJob{JobId: "request-job"},
			},
		}}

		err := wh.prepareUpdateWorkflowRequest(context.Background(), s.testNamespace, request)

		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "cannot attach more than 1 links per request, got 2")
	})
}

func (s *WorkflowHandlerSuite) TestPrepareUpdateWorkflowRequest_NexusSerializationContextLength() {
	const maxLength = 64
	atLimit := strings.Repeat("x", maxLength)
	tooLong := strings.Repeat("x", maxLength+1)

	for _, tc := range []struct {
		name      string
		context   *nexuspb.PropagatedSerializationContext
		wantError string
	}{
		{
			name:    "at limit",
			context: &nexuspb.PropagatedSerializationContext{Endpoint: atLimit, Service: atLimit, Operation: atLimit},
		},
		{
			name:      "endpoint too long",
			context:   &nexuspb.PropagatedSerializationContext{Endpoint: tooLong},
			wantError: "Nexus serialization context endpoint field too long",
		},
		{
			name:      "service too long",
			context:   &nexuspb.PropagatedSerializationContext{Service: tooLong},
			wantError: "Nexus serialization context service field too long",
		},
		{
			name:      "operation too long",
			context:   &nexuspb.PropagatedSerializationContext{Operation: tooLong},
			wantError: "Nexus serialization context operation field too long",
		},
	} {
		s.Run(tc.name, func() {
			config := s.newConfig()
			config.MaxIDLengthLimit = dc.GetIntPropertyFn(maxLength)
			wh := s.getWorkflowHandler(config)
			err := wh.prepareUpdateWorkflowRequest(context.Background(), s.testNamespace, &workflowservice.UpdateWorkflowExecutionRequest{
				Namespace:         s.testNamespace.String(),
				WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: testWorkflowID},
				Request: &updatepb.Request{
					Meta:                                &updatepb.Meta{UpdateId: "update-id"},
					Input:                               &updatepb.Input{Name: "update-name"},
					PropagatedNexusSerializationContext: tc.context,
				},
			})
			if tc.wantError == "" {
				s.Require().NoError(err)
			} else {
				var invalidArgument *serviceerror.InvalidArgument
				s.Require().ErrorAs(err, &invalidArgument)
				s.Require().ErrorContains(err, tc.wantError)
			}
		})
	}
}

func (s *WorkflowHandlerSuite) TestUpdateActivityOptions_Priority() {
	config := s.newConfig()
	wh := s.getWorkflowHandler(config)

	request := &workflowservice.UpdateActivityOptionsRequest{
		Namespace: s.testNamespace.String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      "run-id",
		},
		Activity: &workflowservice.UpdateActivityOptionsRequest_Id{
			Id: "activity-id",
		},
		ActivityOptions: &activitypb.ActivityOptions{
			Priority: &commonpb.Priority{PriorityKey: -1},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	}

	_, err := wh.UpdateActivityOptions(context.Background(), request)
	var invalidArg *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArg)
	s.ErrorContains(err, "priority key can't be negative")
	// NOTE: only testing a single validation scenario here; the priority validation has its own unit tests
}

// routingMatchingClient wraps a mock MatchingServiceClient to also implement matching.RoutingClient,
// allowing tests to verify host-based deduplication in cancelOutstandingWorkerPolls.
type routingMatchingClient struct {
	*matchingservicemock.MockMatchingServiceClient
	routeFn func(p tqid.Partition) (string, error)
}

func (r *routingMatchingClient) Route(p tqid.Partition) (string, error) {
	return r.routeFn(p)
}

func nexusCallbackVariant() *commonpb.Callback_Nexus_ {
	return &commonpb.Callback_Nexus_{
		Nexus: &commonpb.Callback_Nexus{
			Url: "https://localhost/nexus-callback",
		},
	}
}

func (s *WorkflowHandlerSuite) TestStickyActivityPollForwardedToMatching() {
	config := s.newConfig()
	config.EnableMultiSessionWorkers = dc.GetBoolPropertyFnFilteredByNamespace(true)
	wh := s.getWorkflowHandler(config)
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil)
	request := &workflowservice.PollActivityTaskQueueRequest{
		Namespace: s.testNamespace.String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: "sticky-worker", Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: "normal-queue"},
		SessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
			MultiSession: &sessionpb.MultiSessionOptions{},
		}},
		WorkerInstanceKey: "sticky-worker",
	}
	s.mockMatchingClient.EXPECT().PollActivityTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *matchingservice.PollActivityTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollActivityTaskQueueResponse, error) {
			s.Require().Same(request, req.PollRequest)
			s.Require().Equal(s.testNamespaceID.String(), req.NamespaceId)
			return &matchingservice.PollActivityTaskQueueResponse{}, nil
		})
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	_, err := wh.PollActivityTaskQueue(ctx, request)
	s.Require().NoError(err)
}

/*
TestWorkerSessionPolls tests the namespace gates for workflow and activity polls:
1. Ordinary polls continue while both session worker modes are disabled.
2. Single-session and multi-session polls are each rejected before Matching when their namespace flag is off.
3. Enabling a flag admits that mode's polls and leaves the original requests unchanged.
*/
func (s *WorkflowHandlerSuite) TestWorkerSessionPolls() {
	singleSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
		SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "sticky-worker"},
	}}
	multiSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
		MultiSession: &sessionpb.MultiSessionOptions{},
	}}
	for _, taskType := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		s.Run(taskType.String(), func() {
			for _, tc := range []struct {
				name      string
				namespace string
				kind      enumspb.TaskQueueKind
				options   *sessionpb.WorkerSessionOptions
				disabled  string // the error a rejected poll returns
			}{
				{name: "ordinary normal poll", namespace: "disabled-namespace", kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				{name: "ordinary sticky poll", namespace: "disabled-namespace", kind: enumspb.TASK_QUEUE_KIND_STICKY},
				{name: "multi session disabled by default", namespace: "disabled-namespace", kind: enumspb.TASK_QUEUE_KIND_STICKY, options: multiSession, disabled: "Multi-session workers are disabled for this namespace"},
				{name: "multi session enabled for namespace", namespace: "enabled-namespace", kind: enumspb.TASK_QUEUE_KIND_STICKY, options: multiSession},
				{name: "single session disabled by default", namespace: "disabled-namespace", kind: enumspb.TASK_QUEUE_KIND_STICKY, options: singleSession, disabled: "Single-session workers are disabled for this namespace"},
				{name: "single session enabled for namespace", namespace: "enabled-namespace", kind: enumspb.TASK_QUEUE_KIND_STICKY, options: singleSession},
			} {
				s.Run(tc.name, func() {
					client := dc.NewMemoryClient()
					client.OverrideSetting(dc.EnableSingleSessionWorkers, []dc.ConstrainedValue{{
						Constraints: dc.Constraints{Namespace: "enabled-namespace"}, Value: true,
					}})
					client.OverrideSetting(dc.EnableMultiSessionWorkers, []dc.ConstrainedValue{{
						Constraints: dc.Constraints{Namespace: "enabled-namespace"}, Value: true,
					}})
					config := NewConfig(dc.NewCollection(client, log.NewNoopLogger()), numHistoryShards)
					wh := s.getWorkflowHandler(config)
					ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
					defer cancel()
					taskQueue := &taskqueuepb.TaskQueue{Name: "sticky-worker", Kind: tc.kind}
					if tc.kind == enumspb.TASK_QUEUE_KIND_STICKY {
						taskQueue.NormalName = "normal-queue"
					}
					var err error
					if taskType == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
						request := &workflowservice.PollWorkflowTaskQueueRequest{
							Namespace: tc.namespace, TaskQueue: taskQueue, SessionOptions: common.CloneProto(tc.options), WorkerInstanceKey: "sticky-worker",
						}
						original := common.CloneProto(request)
						if tc.disabled == "" {
							ns := namespace.NewLocalNamespaceForTest(
								&persistencespb.NamespaceInfo{Id: s.testNamespaceID.String(), Name: tc.namespace},
								&persistencespb.NamespaceConfig{}, cluster.TestCurrentClusterName,
							)
							s.mockNamespaceCache.EXPECT().GetNamespace(namespace.Name(tc.namespace)).Return(ns, nil)
							s.mockMatchingClient.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
								func(_ context.Context, requestToMatching *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
									s.Require().Same(request, requestToMatching.GetPollRequest())
									return &matchingservice.PollWorkflowTaskQueueResponse{}, nil
								})
						}
						_, err = wh.PollWorkflowTaskQueue(ctx, request)
						s.ProtoEqual(original, request)
					} else {
						request := &workflowservice.PollActivityTaskQueueRequest{
							Namespace: tc.namespace, TaskQueue: taskQueue, SessionOptions: common.CloneProto(tc.options), WorkerInstanceKey: "sticky-worker",
						}
						original := common.CloneProto(request)
						if tc.disabled == "" {
							s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(tc.namespace)).Return(s.testNamespaceID, nil)
							s.mockMatchingClient.EXPECT().PollActivityTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
								func(_ context.Context, requestToMatching *matchingservice.PollActivityTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollActivityTaskQueueResponse, error) {
									s.Require().Same(request, requestToMatching.GetPollRequest())
									return &matchingservice.PollActivityTaskQueueResponse{}, nil
								})
						}
						_, err = wh.PollActivityTaskQueue(ctx, request)
						s.ProtoEqual(original, request)
					}
					if tc.disabled != "" {
						var disabled *serviceerror.FailedPrecondition
						s.Require().ErrorAs(err, &disabled)
						s.Require().ErrorContains(err, tc.disabled)
					} else {
						s.Require().NoError(err)
					}
				})
			}
		})
	}
}

func (s *WorkflowHandlerSuite) TestOnNamespaceStateChange_CancelsPollsOfSoftDeletedNamespace() {
	wh := s.getWorkflowHandler(s.newConfig())
	info := func(state enumspb.NamespaceState) *persistencespb.NamespaceInfo {
		return &persistencespb.NamespaceInfo{Id: s.testNamespaceID.String(), Name: s.testNamespace.String(), State: state}
	}
	activeHere := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: cluster.TestCurrentClusterName,
		Clusters:          []string{cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName},
	}

	testCases := []struct {
		name       string
		ns         *namespace.Namespace
		wantCancel bool
	}{
		{
			name:       "local soft-deleted",
			ns:         namespace.NewLocalNamespaceForTest(info(enumspb.NAMESPACE_STATE_SOFT_DELETED), nil, cluster.TestCurrentClusterName),
			wantCancel: true,
		},
		{
			name:       "global soft-deleted, active here",
			ns:         namespace.NewGlobalNamespaceForTest(info(enumspb.NAMESPACE_STATE_SOFT_DELETED), nil, activeHere, 1),
			wantCancel: true,
		},
		{
			name:       "registered",
			ns:         namespace.NewLocalNamespaceForTest(info(enumspb.NAMESPACE_STATE_REGISTERED), nil, cluster.TestCurrentClusterName),
			wantCancel: false,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			pollCtx := wh.registerOutstandingPollContext(context.Background(), "poller", s.testNamespaceID.String())
			otherPollCtx := wh.registerOutstandingPollContext(context.Background(), "poller", "other-namespace-id")
			defer wh.unregisterOutstandingPollContext("poller", s.testNamespaceID.String())
			defer wh.unregisterOutstandingPollContext("poller", "other-namespace-id")

			wh.onNamespaceStateChange(tc.ns, false)

			if tc.wantCancel {
				s.ErrorIs(pollCtx.Err(), context.Canceled)
			} else {
				s.NoError(pollCtx.Err())
			}
			s.NoError(otherPollCtx.Err())
		})
	}
}
